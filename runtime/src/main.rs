// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Loads connector plugins and coordinates delivery between Iggy and external systems.

#![expect(
    clippy::too_many_arguments,
    reason = "WrapperApi generates the fixed seven-argument consume symbol with a receiver"
)]

use crate::api::config::HttpConfig;
use crate::configs::connectors::{
    ConnectorKey, ConnectorsConfig, ConnectorsConfigProvider, SinkConfig, SourceConfig,
    create_connectors_config_provider,
    local_provider::{BaseConnectorConfig, connector_env_prefix},
};
use crate::metrics::ConnectorType;
use ::configs::{
    CONNECTORS_CONFIG_PATH_ENV, CONNECTORS_ENV_PATH_ENV, CONNECTORS_RUNTIME_ENV_VARS,
    ConfigEnvMappings, ConfigProvider, PLUGIN_CONFIG_ENV_SEGMENT, print_env_var_names,
};
use clap::Parser;
use configs::connectors::ConfigFormat;
use configs::runtime::ConnectorsRuntimeConfig;
use dlopen2::wrapper::{Container, WrapperApi};
use dotenvy::dotenv;
use error::RuntimeError;
use futures::future::join_all;
use iggy::prelude::{Client, IggyClient, IggyConsumer, IggyProducer};
use iggy_connector_sdk::{
    PLUGIN_INTERFACE_VERSION, StreamDecoder, StreamEncoder,
    sink::ConsumeCallback,
    source::{
        BatchResultCallback, HandleCallback, SendCallback, SourcePollErrorCallback,
        SourceStoppedCallback,
    },
    transforms::Transform,
};
use mimalloc::MiMalloc;
use shutdown::ShutdownSignal;
use source::{RegisterPollErrorCallback, RegisterStopCallback};
use state::StateStorage;
use std::{
    collections::HashMap,
    env,
    sync::{Arc, atomic::AtomicU32},
};
use system_stats::capture_allowed_cpus;
use tokio::runtime::Builder;
use tracing::{error, info, warn};

mod api;
mod benchmark;
pub(crate) mod configs;
pub(crate) mod context;
pub(crate) mod error;
mod exactly_once;
mod log;
mod manager;
pub(crate) mod metrics;
mod plugin_instance;
mod shutdown;
mod sink;
mod sink_delivery;
mod source;
mod state;
pub(crate) mod stats;
mod stream;
mod transform;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const STARTUP_BANNER: &str = concat!(
    " ___                     ____                            _                 \n",
    "|_ _|__ _  __ _ _   _   / ___|___  _ __  _ __   ___  ___| |_ ___  _ __ ___ \n",
    " | |/ _` |/ _` | | | | | |   / _ \\| '_ \\| '_ \\ / _ \\/ __| __/ _ \\| '__/ __|\n",
    " | | (_| | (_| | |_| | | |__| (_) | | | | | | |  __/ (__| || (_) | |  \\__ \\\n",
    "|___\\__, |\\__, |\\__, |  \\____\\___/|_| |_|_| |_|\\___|\\___|\\__\\___/|_|  |___/\n",
    "    |___/ |___/ |___/                                                      \n",
);

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser, Debug)]
#[command(author = "Apache Iggy", version)]
struct Args {
    #[arg(
        long,
        help = "Print supported configuration environment variables and exit",
        long_help = r#"Print supported configuration environment variables and exit.

Lists all supported IGGY_* environment variable names and templates,
sorted and deduplicated. Template syntax:
- <N> represents vector indices (0-255 for stream fields)
- <KEY> represents connector keys (uppercased from config).
  Overrides via <KEY> require the local connectors provider.
- <FIELD> represents plugin configuration field names, excluding
  FORMAT (handled separately as a strongly-typed field). It sets one
  lowercased top-level plugin_config key: A_B becomes a_b, not nested a.b.
  Nested plugin configuration keys cannot be set via environment variables.

Exits immediately before any startup."#
    )]
    list_config_env_vars: bool,
}

static PLUGIN_ID: AtomicU32 = AtomicU32::new(1);
const ALLOWED_PLUGIN_EXTENSIONS: [&str; 3] = ["so", "dylib", "dll"];
const DEFAULT_CONFIG_PATH: &str = "runtime/config.toml";

#[expect(
    clippy::struct_field_names,
    reason = "Field names must match the dynamic library exports"
)]
#[derive(WrapperApi, Debug)]
pub(crate) struct SourceApi {
    iggy_source_open: extern "C" fn(
        id: u32,
        config_ptr: *const u8,
        config_len: usize,
        state_ptr: *const u8,
        state_len: usize,
        log_callback: iggy_connector_sdk::LogCallback,
    ) -> i32,
    iggy_source_handle_v2: extern "C" fn(id: u32, callback: SendCallback) -> i32,
    iggy_source_register_stop_callback:
        Option<extern "C" fn(id: u32, callback: SourceStoppedCallback) -> i32>,
    // Optional, so that plugins built before it still load.
    iggy_source_register_poll_error_callback:
        Option<extern "C" fn(id: u32, callback: SourcePollErrorCallback) -> i32>,
    iggy_source_batch_result: extern "C" fn(plugin_id: u32, batch_id: u64, result: u8) -> i32,
    iggy_source_close: extern "C" fn(id: u32) -> i32,
    iggy_source_version: extern "C" fn() -> *const std::ffi::c_char,
    // Optional, so that plugins built before the plugin interface version still load.
    iggy_source_interface_version: Option<extern "C" fn() -> u32>,
}

#[expect(
    clippy::struct_field_names,
    reason = "Field names must match the dynamic library exports"
)]
#[derive(WrapperApi, Debug)]
pub(crate) struct SinkApi {
    iggy_sink_open: extern "C" fn(
        id: u32,
        config_ptr: *const u8,
        config_len: usize,
        log_callback: iggy_connector_sdk::LogCallback,
    ) -> i32,
    iggy_sink_open_at_least_once: Option<
        extern "C" fn(
            id: u32,
            config_ptr: *const u8,
            config_len: usize,
            log_callback: iggy_connector_sdk::LogCallback,
        ) -> i32,
    >,
    iggy_sink_consume: extern "C" fn(
        id: u32,
        topic_meta_ptr: *const u8,
        topic_meta_len: usize,
        messages_meta_ptr: *const u8,
        messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> i32,
    iggy_sink_close: extern "C" fn(id: u32) -> i32,
    iggy_sink_version: extern "C" fn() -> *const std::ffi::c_char,
    // Optional, so that plugins built before the plugin interface version still load.
    iggy_sink_interface_version: Option<extern "C" fn() -> u32>,
    // Optional, so that plugins built before the delivery contract still load.
    iggy_sink_enable_at_least_once: Option<extern "C" fn(id: u32, version: u32) -> i32>,
    iggy_sink_flush: Option<
        extern "C" fn(
            id: u32,
            topic_meta_ptr: *const u8,
            topic_meta_len: usize,
            partitions_ptr: *const u8,
            partitions_len: usize,
        ) -> i32,
    >,
}

fn main() -> Result<(), RuntimeError> {
    let args = Args::parse();
    if args.list_config_env_vars {
        print_config_env_vars().map_err(RuntimeError::ListConfigEnvVars)?;
        return Ok(());
    }
    capture_allowed_cpus();
    Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(RuntimeError::RuntimeCreation)?
        .block_on(run())
}

fn print_config_env_vars() -> std::io::Result<()> {
    let sink_source_templates = [
        (
            BaseConnectorConfig::Sink {
                key: "<KEY>".to_owned(),
            },
            SinkConfig::env_templates(),
        ),
        (
            BaseConnectorConfig::Source {
                key: "<KEY>".to_owned(),
            },
            SourceConfig::env_templates(),
        ),
    ]
    .into_iter()
    .flat_map(|(connector, templates)| {
        // "<KEY>" stands in for the real, per-connector key `local_provider`
        // uppercases at runtime - same prefix rule, so the listing can't
        // drift from the names the runtime actually reads.
        let connector_type = connector.connector_type().to_uppercase();
        let key = connector.key().to_uppercase();
        let prefix = connector_env_prefix(&connector_type, &key);
        let plugin_config = format!("{prefix}{PLUGIN_CONFIG_ENV_SEGMENT}<FIELD>");
        templates
            .iter()
            .map(move |template| format!("{prefix}{}", template.env_name))
            .chain(std::iter::once(plugin_config))
    });

    let names = ConnectorsRuntimeConfig::env_templates()
        .iter()
        .map(|t| t.env_name.to_string())
        .chain(
            CONNECTORS_RUNTIME_ENV_VARS
                .iter()
                .map(std::string::ToString::to_string),
        )
        .chain(sink_source_templates);

    let mut stdout = std::io::stdout();
    print_env_var_names(names, &mut stdout)
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the guard through the complete state transition and its reporting"
)]
async fn run() -> Result<(), RuntimeError> {
    let config = load_config().await?;
    log::init_logging(&config.telemetry, &config.logging, VERSION)?;

    let state_factory = state::factory_from_config(&config.state)?;

    let iggy_clients = Arc::new(stream::init(config.iggy.clone()).await?);

    let connectors_config_provider: Box<dyn ConnectorsConfigProvider> =
        create_connectors_config_provider(&config.connectors).await?;

    let connectors_config = connectors_config_provider.get_active_configs().await?;
    info!(
        "Found {} source and {} sink configurations.",
        connectors_config.sources().len(),
        connectors_config.sinks().len()
    );
    warn_on_unaddressable_keys(&connectors_config);
    let mut shutdown_signal = ShutdownSignal::listen()?;
    let sources_config = connectors_config.sources();
    let (sources, failed_sources) = source::init(
        sources_config.clone(),
        &iggy_clients.producer,
        &state_factory,
        &shutdown_signal,
    )
    .await?;

    let sinks_config = connectors_config.sinks();
    let (sinks, failed_sinks) =
        sink::init(sinks_config.clone(), &iggy_clients, &shutdown_signal).await?;

    let mut sink_wrappers = vec![];
    let mut sink_containers_by_key: HashMap<String, Arc<Container<SinkApi>>> = HashMap::new();
    for (_path, sink) in sinks {
        let container = sink.container;
        let callback = container.iggy_sink_consume;
        for plugin in &sink.plugins {
            let _: Option<_> = sink_containers_by_key.insert(plugin.key.clone(), container.clone());
        }
        sink_wrappers.push(SinkConnectorWrapper {
            callback,
            plugins: sink.plugins,
        });
    }

    let mut source_wrappers = vec![];
    let mut source_containers_by_key: HashMap<String, Arc<Container<SourceApi>>> = HashMap::new();
    for (_path, source) in sources {
        let container = source.container;
        let handle_callback = container.iggy_source_handle_v2;
        let register_stop_callback = container.iggy_source_register_stop_callback;
        let register_poll_error_callback = container.iggy_source_register_poll_error_callback;
        let batch_result_callback = container.iggy_source_batch_result;
        for plugin in &source.plugins {
            let _: Option<_> =
                source_containers_by_key.insert(plugin.key.clone(), container.clone());
        }
        source_wrappers.push(SourceConnectorWrapper {
            handle_callback,
            register_stop_callback,
            register_poll_error_callback,
            batch_result_callback,
            plugins: source.plugins,
        });
    }

    let context = context::init(
        &config,
        sinks_config,
        sources_config,
        &sink_wrappers,
        &source_wrappers,
        &failed_sinks,
        &failed_sources,
        connectors_config_provider,
        iggy_clients.clone(),
        state_factory,
    );
    for (key, container) in sink_containers_by_key {
        if let Some(details) = context.sinks.get(&key) {
            let mut details = details.lock().await;
            details.container = Some(container);
        }
    }
    for (key, container) in source_containers_by_key {
        if let Some(details) = context.sources.get(&key) {
            let mut details = details.lock().await;
            details.container = Some(container);
        }
    }

    let context = Arc::new(context);

    // Started even after a signal, so that the stop below releases what the startup opened
    // the same way as on any other shutdown.
    start_connectors(source_wrappers, sink_wrappers, &context).await;

    let result = serve_until_shutdown(&config.http, &context, &mut shutdown_signal).await;
    stop_connectors(&context).await;
    let shutdown = iggy_clients.producer.shutdown().await;
    result?;
    shutdown?;
    info!("All connectors closed. Runtime shutdown complete.");
    Ok(())
}

async fn load_config() -> Result<ConnectorsRuntimeConfig, RuntimeError> {
    println!("{STARTUP_BANNER}");

    if let Ok(env_path) = std::env::var(CONNECTORS_ENV_PATH_ENV) {
        if dotenvy::from_path(&env_path).is_ok() {
            println!("Loaded environment variables from path: {env_path}");
        }
    } else if let Ok(path) = dotenv() {
        println!(
            "Loaded environment variables from .env file at path: {}",
            path.display()
        );
    }

    let config_path =
        env::var(CONNECTORS_CONFIG_PATH_ENV).unwrap_or_else(|_| DEFAULT_CONFIG_PATH.to_string());
    println!("Starting Iggy Connectors Runtime, loading configuration from: {config_path}...");

    let config: ConnectorsRuntimeConfig = ConnectorsRuntimeConfig::config_provider(config_path)
        .load_config()
        .await
        .map_err(|error| {
            RuntimeError::InvalidConfiguration(format!("Failed to load configuration: {error}"))
        })?;

    Ok(config)
}

async fn start_connectors(
    source_wrappers: Vec<SourceConnectorWrapper>,
    sink_wrappers: Vec<SinkConnectorWrapper>,
    context: &Arc<context::RuntimeContext>,
) {
    let source_handles = source::handle(source_wrappers, context);
    for (key, handler_tasks) in source_handles {
        if let Some(details) = context.sources.get(&key) {
            let mut details = details.lock().await;
            details.handler_tasks = handler_tasks;
        }
    }

    sink::consume(sink_wrappers, context).await;

    info!("All sources and sinks spawned.");
}

/// Serves the HTTP API until a signal asks the runtime to shut down. A signal while the API
/// starts ends the wait without it.
async fn serve_until_shutdown(
    config: &HttpConfig,
    context: &Arc<context::RuntimeContext>,
    shutdown_signal: &mut ShutdownSignal,
) -> Result<(), RuntimeError> {
    let started = tokio::select! {
        biased;
        () = shutdown_signal.requested() => return Ok(()),
        started = api::init(config, context.clone()) => started,
    };
    // At-most-once polls can already have committed offsets when API setup fails.
    started.inspect_err(|error| error!("{error}"))?;
    shutdown_signal.requested().await;
    Ok(())
}

async fn stop_connectors(context: &context::RuntimeContext) {
    context.begin_shutdown();
    let (source_keys, sink_keys) = tokio::join!(
        async {
            context
                .sources
                .get_all()
                .await
                .into_iter()
                .map(|s| s.key)
                .collect::<Vec<_>>()
        },
        async {
            context
                .sinks
                .get_all()
                .await
                .into_iter()
                .map(|s| s.key)
                .collect::<Vec<_>>()
        },
    );

    // Every source and sink waits for its in-flight work, so both groups stop together: a slow
    // source send or state save must not hold up the sinks, and a slow sink call must not hold
    // up the sources or the other sinks.
    let stop_sources = join_all(source_keys.iter().map(|key| async move {
        if let Err(err) = context
            .sources
            .stop_connector_with_guard(key, &context.metrics)
            .await
        {
            error!("Failed to stop source connector: {key}. {err}");
        }
    }));
    let stop_sinks = join_all(sink_keys.iter().map(|key| async move {
        if let Err(err) = context
            .sinks
            .stop_connector_with_guard(key, &context.metrics)
            .await
        {
            error!("Failed to stop sink connector: {key}. {err}");
        }
    }));
    let _: (Vec<()>, Vec<()>) = tokio::join!(stop_sources, stop_sinks);
}

/// Keys loaded from a provider are not held to `ConnectorKey`, so existing
/// deployments keep starting, but the control API only routes keys that pass
/// it. Say so at startup instead of letting the operator discover a 400.
fn warn_on_unaddressable_keys(connectors_config: &ConnectorsConfig) {
    let keys = connectors_config
        .sinks()
        .keys()
        .map(|key| ("sink", key))
        .chain(
            connectors_config
                .sources()
                .keys()
                .map(|key| ("source", key)),
        );
    for (connector_type, key) in keys {
        if let Err(error) = key.parse::<ConnectorKey>() {
            warn!(
                "Loaded {connector_type} connector with key {key:?} that the control API cannot address: {error}"
            );
        }
    }
}

/// Resolves a plugin shared library path from the connector config `path` field.
///
/// Accepts both `plugin.so` and `plugin` (OS-specific extension appended if missing).
/// For absolute paths, checks existence at the literal location.
/// For relative paths, searches in order:
///   1. Literal path (relative to working directory)
///   2. Directory of the runtime binary
///   3. Current working directory (filename only)
///   4. /usr/lib
///   5. /usr/lib64
///   6. /lib
///   7. /lib64
///   8. /usr/local/lib
///   9. /usr/local/lib64
pub(crate) fn resolve_plugin_path(path: &str) -> Result<String, RuntimeError> {
    let extension = std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default();
    let with_extension = if ALLOWED_PLUGIN_EXTENSIONS.contains(&extension) {
        path.to_string()
    } else {
        format!("{path}.{}", std::env::consts::DLL_EXTENSION)
    };

    let candidate = std::path::Path::new(&with_extension);

    if candidate.exists() {
        info!("Resolved plugin path: {with_extension}");
        return Ok(with_extension);
    }

    if candidate.is_relative() {
        let Some(file_name) = candidate.file_name() else {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "Invalid plugin path: '{with_extension}'"
            )));
        };

        let search_dirs: Vec<std::path::PathBuf> = [
            std::env::current_exe()
                .ok()
                .and_then(|p| p.parent().map(std::path::Path::to_path_buf)),
            std::env::current_dir().ok(),
            Some(std::path::PathBuf::from("/usr/lib")),
            Some(std::path::PathBuf::from("/usr/lib64")),
            Some(std::path::PathBuf::from("/lib")),
            Some(std::path::PathBuf::from("/lib64")),
            Some(std::path::PathBuf::from("/usr/local/lib")),
            Some(std::path::PathBuf::from("/usr/local/lib64")),
        ]
        .into_iter()
        .flatten()
        .collect();

        for dir in &search_dirs {
            let full = dir.join(file_name);
            if full.exists() {
                let resolved = match full.to_str() {
                    Some(s) => s.to_owned(),
                    None => continue,
                };
                info!(
                    "Resolved plugin path: {resolved} (found in {})",
                    dir.display()
                );
                return Ok(resolved);
            }
        }

        let searched: Vec<String> = std::iter::once(with_extension.clone())
            .chain(search_dirs.iter().filter_map(|d| {
                let full = d.join(file_name);
                full.to_str().map(std::borrow::ToOwned::to_owned)
            }))
            .collect();

        return Err(RuntimeError::InvalidConfiguration(format!(
            "Plugin library not found. Searched paths:\n{}\n\
             Ensure the shared library (.so/.dylib/.dll) is built and placed in one of these locations.",
            searched
                .iter()
                .map(|p| format!("  - {p}"))
                .collect::<Vec<_>>()
                .join("\n")
        )));
    }

    Err(RuntimeError::InvalidConfiguration(format!(
        "Plugin library not found at '{with_extension}'. \
         Ensure the shared library file exists at this path."
    )))
}

struct SinkConnector {
    container: Arc<Container<SinkApi>>,
    plugins: Vec<SinkConnectorPlugin>,
}

struct SinkConnectorPlugin {
    id: u32,
    key: String,
    name: String,
    path: String,
    version: String,
    config_format: Option<ConfigFormat>,
    consumers: Vec<SinkConnectorConsumer>,
    client: Option<Arc<IggyClient>>,
    error: Option<String>,
    verbose: bool,
    benchmark: bool,
    delivery: Option<sink_delivery::Delivery>,
}

struct SinkConnectorConsumer {
    batch_size: u32,
    consumer: IggyConsumer,
    decoder: Arc<dyn StreamDecoder>,
    transforms: Vec<Arc<dyn Transform>>,
}

struct SinkConnectorWrapper {
    callback: ConsumeCallback,
    plugins: Vec<SinkConnectorPlugin>,
}

/// Closes a plugin instance whose setup did not finish, reporting a refusal
/// rather than returning it: every caller is already on a failure path with an
/// error of its own to surface.
///
/// The two sides had this body inline, one word apart. That word is the label
/// [`ConnectorType`] already defines, so it is taken as the enum rather than a
/// string nothing constrains.
pub(crate) fn close_plugin_instance(
    close: &dyn Fn(u32) -> i32,
    kind: ConnectorType,
    plugin_id: u32,
    key: &str,
) {
    let close_result = close(plugin_id);
    if close_result != 0 {
        let kind = kind.as_label();
        warn!(
            "iggy_{kind}_close returned {close_result} while cleaning up failed {kind} connector with ID: {plugin_id} ({key})"
        );
    }
}

/// Checks the plugin interface version that a plugin library at `path` reports. `reported` is
/// `None` for a library built before plugins reported it. Such a library still loads, with a
/// warning, so that an update of the runtime does not stop every plugin that was not rebuilt.
pub(crate) fn check_plugin_interface(
    kind: ConnectorType,
    path: &str,
    reported: Option<u32>,
) -> Result<(), RuntimeError> {
    match reported {
        Some(version) if version == PLUGIN_INTERFACE_VERSION => Ok(()),
        Some(version) => Err(RuntimeError::PluginInterfaceMismatch {
            path: path.to_owned(),
            plugin_version: version,
            runtime_version: PLUGIN_INTERFACE_VERSION,
        }),
        None => {
            warn!(
                "The {} plugin {path} does not report its plugin interface version, so an SDK from before plugin interface version {PLUGIN_INTERFACE_VERSION} built it. It still loads, but it can misread what this runtime sends it. Rebuild it with the current SDK.",
                kind.as_label()
            );
            Ok(())
        }
    }
}

struct SourceConnector {
    container: Arc<Container<SourceApi>>,
    plugins: Vec<SourceConnectorPlugin>,
}

struct SourceConnectorPlugin {
    id: u32,
    key: String,
    name: String,
    path: String,
    version: String,
    config_format: Option<ConfigFormat>,
    transforms: Vec<Arc<dyn Transform>>,
    producer: Option<SourceConnectorProducer>,
    state_storage: StateStorage,
    error: Option<String>,
    verbose: bool,
    benchmark: bool,
}

struct SourceConnectorProducer {
    encoder: Arc<dyn StreamEncoder>,
    producer: IggyProducer,
    /// Set when the source delivers exactly once. See `exactly_once`.
    exactly_once: Option<exactly_once::ExactlyOnce>,
}

struct SourceConnectorWrapper {
    handle_callback: HandleCallback,
    register_stop_callback: Option<RegisterStopCallback>,
    register_poll_error_callback: Option<RegisterPollErrorCallback>,
    batch_result_callback: BatchResultCallback,
    plugins: Vec<SourceConnectorPlugin>,
}

/// Records a connector that failed before its FFI container could be loaded
/// (path resolution, dlopen, or pre-container setup). Surfaced to the runtime
/// API/health view as `ConnectorStatus::Error` so one bad config does not hide
/// the connector or block healthy peers from running.
pub(crate) struct FailedPlugin {
    pub id: u32,
    pub key: String,
    pub name: String,
    pub path: String,
    pub config_format: Option<ConfigFormat>,
    pub error: String,
    pub enabled: bool,
}

impl FailedPlugin {
    pub(crate) fn new(
        id: u32,
        key: &str,
        name: &str,
        path: &str,
        config_format: Option<ConfigFormat>,
        enabled: bool,
        error: String,
    ) -> Self {
        Self {
            id,
            key: key.to_owned(),
            name: name.to_owned(),
            path: path.to_owned(),
            config_format,
            error,
            enabled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::test_support::test_context;
    use crate::manager::{
        sink::{SinkDetails, SinkInfo},
        source::{SourceDetails, SourceInfo},
    };
    use clap::CommandFactory;
    use iggy_connector_sdk::api::ConnectorStatus;
    use std::fs;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::sync::{Mutex, oneshot, watch};

    #[test]
    fn path_with_known_extension_is_preserved() {
        let result = resolve_plugin_path("/tmp/nonexistent_test_plugin.so");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("nonexistent_test_plugin.so"),
            "Error should mention the .so path, got: {err}"
        );
    }

    #[test]
    fn path_without_extension_gets_os_suffix() {
        let result = resolve_plugin_path("/tmp/nonexistent_test_plugin");
        let err = result.unwrap_err().to_string();
        let expected_ext = std::env::consts::DLL_EXTENSION;
        assert!(
            err.contains(&format!("nonexistent_test_plugin.{expected_ext}")),
            "Error should mention OS-specific extension, got: {err}"
        );
    }

    #[test]
    fn nonexistent_relative_path_lists_searched_locations() {
        let result = resolve_plugin_path("nonexistent_test_plugin.so");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Searched paths:"),
            "Should list searched paths, got: {err}"
        );
    }

    #[test]
    fn nonexistent_absolute_path_returns_specific_error() {
        let result = resolve_plugin_path("/no/such/dir/plugin.so");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("/no/such/dir/plugin.so"),
            "Should mention the exact path, got: {err}"
        );
    }

    #[test]
    fn existing_file_resolves_directly() {
        let dir = TempDir::new().unwrap();
        let plugin_path = dir.path().join("test_plugin.so");
        fs::write(&plugin_path, b"fake-plugin").unwrap();

        let result = resolve_plugin_path(plugin_path.to_str().unwrap())
            .expect("should resolve existing file");
        assert_eq!(result, plugin_path.to_str().unwrap());
    }

    #[test]
    fn given_plugin_without_interface_version_when_checked_should_load_it() {
        let checked = check_plugin_interface(ConnectorType::Sink, "libold_sink.so", None);

        assert!(checked.is_ok(), "{checked:?}");
    }

    #[test]
    fn given_plugin_of_another_interface_version_when_checked_should_refuse_it() {
        let reported = PLUGIN_INTERFACE_VERSION + 1;

        let checked = check_plugin_interface(ConnectorType::Sink, "libnew_sink.so", Some(reported));

        let error = checked.expect_err("another interface version must be refused");
        let message = error.to_string();
        assert!(
            message.contains(&format!("plugin interface version {reported}"))
                && message.contains(&format!("implements version {PLUGIN_INTERFACE_VERSION}")),
            "the error should name both versions, got: {message}"
        );
        assert!(
            check_plugin_interface(
                ConnectorType::Sink,
                "libsink.so",
                Some(PLUGIN_INTERFACE_VERSION)
            )
            .is_ok()
        );
    }

    #[test]
    fn list_config_env_help_matches_stream_template_limit() {
        let template = SinkConfig::env_templates()
            .iter()
            .find(|template| template.env_name == "STREAMS_<N>_STREAM")
            .expect("sink stream template");
        assert_eq!(template.max_elements, &[256]);

        let help = Args::command().render_long_help().to_string();
        assert!(help.contains("0-255 for stream fields"));
    }

    #[tokio::test]
    async fn given_slow_source_and_running_sink_when_stopping_connectors_should_stop_both_together()
    {
        let dir = TempDir::new().expect("temp dir");
        let (sink_stopping_tx, sink_stopping_rx) = oneshot::channel();
        let (sink_shutdown_tx, mut sink_shutdown_rx) = watch::channel(());

        let source_task = tokio::spawn(async move {
            let _stopped = sink_stopping_rx.await;
        });
        let sink_task = tokio::spawn(async move {
            let _shutdown = sink_shutdown_rx.changed().await;
            let _signaled = sink_stopping_tx.send(());
            Ok(())
        });

        let source = SourceDetails {
            info: SourceInfo {
                id: 1,
                key: "slow_source".to_string(),
                name: "slow source".to_string(),
                path: "/path/to/source".to_string(),
                version: "1.0.0".to_string(),
                enabled: true,
                status: ConnectorStatus::Running,
                last_error: None,
                plugin_config_format: None,
            },
            config: SourceConfig {
                key: "slow_source".to_string(),
                enabled: true,
                ..Default::default()
            },
            handler_tasks: vec![source_task],
            container: None,
            instance: None,
            restart_guard: Arc::new(Mutex::new(())),
        };
        let mut sink = SinkDetails::new(
            SinkInfo {
                id: 2,
                key: "running_sink".to_string(),
                name: "running sink".to_string(),
                path: "/path/to/sink".to_string(),
                version: "1.0.0".to_string(),
                enabled: true,
                status: ConnectorStatus::Running,
                last_error: None,
                plugin_config_format: None,
            },
            SinkConfig {
                key: "running_sink".to_string(),
                enabled: true,
                ..Default::default()
            },
            None,
        );
        sink.shutdown_tx = Some(sink_shutdown_tx);
        sink.task_handles = vec![sink_task];

        let context = test_context(vec![sink], vec![source], dir.path()).await;

        tokio::time::timeout(Duration::from_secs(2), stop_connectors(&context))
            .await
            .expect("sources and sinks must stop concurrently without waiting on each other");

        assert_eq!(
            context.sources.get_all().await[0].status,
            ConnectorStatus::Stopped
        );
        assert_eq!(
            context.sinks.get_all().await[0].status,
            ConnectorStatus::Stopped
        );
    }
}
