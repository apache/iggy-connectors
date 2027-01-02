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

use dashmap::DashMap;
use dlopen2::wrapper::Container;
use flume::{Receiver, Sender};
use futures::FutureExt;
use iggy::prelude::StreamCreateOptions;
use iggy::prelude::{
    Client, DirectConfig, HeaderKey, HeaderValue, Identifier, IggyClient, IggyDuration, IggyError,
    IggyMessage, Partitioning, StreamClient, TopicClient, TopicCreateOptions,
};
use iggy_common::{BINARY_OPERATION_TIMEOUT, Durability, TopicRuntimeOptions};
use iggy_connector_sdk::encoders::avro::{AvroEncoderConfig, AvroStreamEncoder};
use iggy_connector_sdk::{
    ConnectorState, DecodedMessage, Error as SdkError, ProducedMessages, Schema, StreamEncoder,
    TopicMetadata,
    source::{
        BATCH_RESULT_STOPS_SOURCE, BatchResultCallback, HandleCallback, SourceBatchResult,
        SourcePollErrorCallback, SourceStopReason, SourceStoppedCallback,
    },
    transforms::Transform,
};
use std::{
    any::Any,
    collections::{BTreeMap, HashMap},
    future::Future,
    panic::AssertUnwindSafe,
    str::FromStr,
    sync::{Arc, LazyLock, atomic::Ordering},
    time::Instant,
};
use tracing::{debug, error, info, trace, warn};

use crate::benchmark;
use crate::configs::connectors::{SourceConfig, StreamProducerConfig, TransformsConfig};
use crate::context::RuntimeContext;
use crate::exactly_once::{ExactlyOnce, ExactlyOnceTarget, SendError, StoredState};
use crate::log::LOG_CALLBACK;
use crate::manager::source::StopReport;
use crate::metrics::{ConnectorType, SourceLabels};
use crate::plugin_instance::PluginInstanceGuard;
use crate::shutdown::ShutdownSignal;
use crate::{
    FailedPlugin, PLUGIN_ID, RuntimeError, SourceApi, SourceConnector, SourceConnectorPlugin,
    SourceConnectorProducer, SourceConnectorWrapper, check_plugin_interface, resolve_plugin_path,
    state::{StateStorage, StateStorageFactory},
    transform,
};
use prometheus_client::metrics::counter::Counter;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::timeout;

const MAX_FAILED_TAIL_RETRIES: u32 = 3;
const SOURCE_TOPIC_MESSAGES_REQUIRED_TO_SAVE: u32 = 1;

pub type RegisterStopCallback = extern "C" fn(u32, SourceStoppedCallback) -> i32;
pub type RegisterPollErrorCallback = extern "C" fn(u32, SourcePollErrorCallback) -> i32;

pub struct SourceSenderEntry {
    pub(crate) sender: Sender<ProducedBatch>,
    stop_sender: mpsc::UnboundedSender<SourceStopReason>,
    // Owned errors counter (Arc<AtomicU64> inside) so the FFI callback bumps
    // it with one relaxed atomic - no Family RwLock + HashMap lookup per call.
    pub(crate) error_counter: Counter,
}

#[derive(Debug)]
pub struct ProducedBatch {
    id: u64,
    messages: ProducedMessages,
}

pub static SOURCE_SENDERS: LazyLock<DashMap<u32, SourceSenderEntry>> = LazyLock::new(DashMap::new);

pub fn cleanup_sender(plugin_id: u32) {
    let _: Option<_> = SOURCE_SENDERS.remove(&plugin_id);
}

#[cfg(test)]
pub fn insert_test_sender(plugin_id: u32) {
    let (sender, _receiver) = flume::unbounded();
    let (stop_sender, _stop_receiver) = mpsc::unbounded_channel();
    let _: Option<_> = SOURCE_SENDERS.insert(
        plugin_id,
        SourceSenderEntry {
            sender,
            stop_sender,
            error_counter: Counter::default(),
        },
    );
}

extern "C" fn source_stopped(plugin_id: u32, reason: u8) {
    if let Some(entry) = SOURCE_SENDERS.get(&plugin_id) {
        let _notified = entry.stop_sender.send(SourceStopReason::from(reason));
    }
}

/// Counts one failed `poll()`. The status does not change, because the source keeps polling.
/// The entry is missing once the source stops or its forwarding ends, and errors no longer count.
extern "C" fn source_poll_failed(plugin_id: u32) {
    if let Some(entry) = SOURCE_SENDERS.get(&plugin_id) {
        let _: u64 = entry.error_counter.inc();
    }
}

/// Initializes all enabled source connectors.
///
/// Per-connector failures (path resolution, dlopen, plugin init,
/// producer/encoder/transform setup) are captured against the offending
/// connector and do not abort the runtime. Connectors that fail before their
/// FFI container can be loaded are returned in the second tuple element so
/// they remain visible in health/status output.
///
/// Only system-level errors that prevent any connector from running are
/// propagated as `Err`. That includes classified state-store failures
/// (`TransientState`/`PermanentState`/`StateLatched`) while loading an
/// enabled source's state: the store is unhealthy, so the process must fail
/// rather than rewind the source or mint a `FailedPlugin`. Unclassified
/// state-load failures (the file backend) keep the per-connector path.
pub async fn init(
    source_configs: HashMap<String, SourceConfig>,
    iggy_client: &IggyClient,
    state_factory: &Arc<dyn StateStorageFactory>,
    shutdown: &ShutdownSignal,
) -> Result<(HashMap<String, SourceConnector>, Vec<FailedPlugin>), RuntimeError> {
    let mut source_connectors: HashMap<String, SourceConnector> = HashMap::new();
    let mut failed_plugins: Vec<FailedPlugin> = Vec::new();

    for (key, config) in source_configs {
        let name = config.name.clone();
        if shutdown.is_requested() {
            info!("Shutting down, so source: {name} ({key}) is not started.");
            continue;
        }
        if !config.enabled {
            warn!("Source: {name} is disabled ({key})");
            continue;
        }

        let plugin_id = PLUGIN_ID.fetch_add(1, Ordering::SeqCst);

        let path = match resolve_plugin_path(&config.path) {
            Ok(path) => path,
            Err(error) => {
                let message = format!("Failed to resolve plugin path: {error}");
                error!("Source: {name} ({key}) - {message}");
                failed_plugins.push(FailedPlugin::new(
                    plugin_id,
                    &key,
                    &name,
                    &config.path,
                    config.plugin_config_format,
                    config.enabled,
                    message,
                ));
                continue;
            }
        };

        info!(
            "Initializing source container with name: {name} ({key}), config version: {}, plugin: {path}",
            &config.version
        );

        let state_storage = state_factory.storage_for(&key)?;
        let load_outcome = load_plugin_state_until_shutdown(
            &state_storage,
            &key,
            plugin_id,
            &config,
            &mut failed_plugins,
            shutdown,
        )
        .await?;
        let stored = match load_outcome {
            StateLoadOutcome::Loaded(stored) => stored,
            StateLoadOutcome::Failed => continue,
            StateLoadOutcome::Shutdown => {
                info!("Shutting down, so source: {name} ({key}) is not started.");
                break;
            }
        };
        let connector = match source_connectors.entry(path.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                info!("Source container for plugin: {path} is already loaded.");
                entry.into_mut()
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let container = match load_container(&path) {
                    Ok(container) => container,
                    Err(message) => {
                        error!("Source: {name} ({key}) - {message}");
                        failed_plugins.push(FailedPlugin::new(
                            plugin_id,
                            &key,
                            &name,
                            &config.path,
                            config.plugin_config_format,
                            config.enabled,
                            message,
                        ));
                        continue;
                    }
                };
                info!("Source container for plugin: {path} loaded successfully.");

                entry.insert(SourceConnector {
                    container: Arc::new(container),
                    plugins: Vec::new(),
                })
            }
        };
        let Some(plugin) = initialize_plugin(
            connector,
            plugin_id,
            &key,
            &path,
            &config,
            iggy_client,
            (stored, state_storage),
            shutdown,
        )
        .await
        else {
            break;
        };
        connector.plugins.push(plugin);
    }

    Ok((source_connectors, failed_plugins))
}

/// Loads the plugin library at `path` and checks the plugin interface version that it reports.
/// The error is the reason to record against the connector.
fn load_container(path: &str) -> Result<Container<SourceApi>, String> {
    #[expect(
        unsafe_code,
        reason = "The configured plugin must implement the SDK ABI and remains loaded while callbacks are in use"
    )]
    let container = unsafe { Container::<SourceApi>::load(path) }
        .map_err(|error| format!("Failed to load source container from {path}: {error}"))?;
    let reported = container
        .iggy_source_interface_version
        .map(|version| version());
    check_plugin_interface(ConnectorType::Source, path, reported)
        .map_err(|error| error.to_string())?;
    Ok(container)
}

enum StateLoadOutcome {
    Loaded(StoredState),
    Failed,
    Shutdown,
}

async fn load_plugin_state_until_shutdown(
    state_storage: &StateStorage,
    key: &str,
    plugin_id: u32,
    config: &SourceConfig,
    failed_plugins: &mut Vec<FailedPlugin>,
    shutdown: &ShutdownSignal,
) -> Result<StateLoadOutcome, RuntimeError> {
    let mut shutdown_rx = shutdown.clone();
    let loaded = tokio::select! {
        biased;
        () = shutdown_rx.requested() => return Ok(StateLoadOutcome::Shutdown),
        loaded = load_plugin_state(state_storage, key, plugin_id, config, failed_plugins) => loaded?,
    };
    if shutdown.is_requested() {
        return Ok(StateLoadOutcome::Shutdown);
    }
    Ok(loaded.map_or(StateLoadOutcome::Failed, StateLoadOutcome::Loaded))
}

async fn load_plugin_state(
    state_storage: &StateStorage,
    key: &str,
    plugin_id: u32,
    config: &SourceConfig,
    failed_plugins: &mut Vec<FailedPlugin>,
) -> Result<Option<StoredState>, RuntimeError> {
    let name = &config.name;
    let state = match state_storage.load().await {
        Ok(state) => state,
        Err(
            load_error @ (SdkError::TransientState(_)
            | SdkError::PermanentState(_)
            | SdkError::StateLatched),
        ) => {
            // A classified failure means the state store is unhealthy,
            // not the plugin. Treating it as "no state" would silently
            // rewind the source, and parking it as a failed plugin would
            // hide an outage the next restart could clear, so abort boot.
            error!("Source: {name} ({key}) - failed to load state: {load_error}");
            return Err(RuntimeError::StateLoadFailed {
                connector_key: key.to_owned(),
                source: load_error,
            });
        }
        Err(error) => {
            let message = format!("Failed to load source state: {error}");
            error!("Source: {name} ({key}) - {message}");
            failed_plugins.push(FailedPlugin::new(
                plugin_id,
                key,
                name,
                &config.path,
                config.plugin_config_format,
                config.enabled,
                message,
            ));
            return Ok(None);
        }
    };

    // An exactly-once source keeps its producer around the plugin's bytes. The plugin gets
    // only its own.
    let stored = match StoredState::split(state) {
        Ok(stored) => stored,
        Err(error) => {
            let message = format!("Failed to read source state: {error}");
            error!("Source: {name} ({key}) - {message}");
            failed_plugins.push(FailedPlugin::new(
                plugin_id,
                key,
                name,
                &config.path,
                config.plugin_config_format,
                config.enabled,
                message,
            ));
            return Ok(None);
        }
    };

    Ok(Some(stored))
}

async fn initialize_plugin(
    connector: &SourceConnector,
    plugin_id: u32,
    key: &str,
    path: &str,
    config: &SourceConfig,
    iggy_client: &IggyClient,
    (stored, state_storage): (StoredState, StateStorage),
    shutdown: &ShutdownSignal,
) -> Option<SourceConnectorPlugin> {
    let name = &config.name;
    let version = get_plugin_version(&connector.container);
    let init_error = init_source(
        &connector.container,
        &config.plugin_config.clone().unwrap_or_default(),
        plugin_id,
        stored.plugin.as_ref(),
    )
    .err()
    .map(|error| error.to_string());

    let mut plugin = SourceConnectorPlugin {
        id: plugin_id,
        key: key.to_owned(),
        name: config.name.clone(),
        path: path.to_owned(),
        version,
        config_format: config.plugin_config_format,
        producer: None,
        transforms: vec![],
        state_storage,
        error: init_error.clone(),
        verbose: config.verbose,
        benchmark: config.benchmark,
    };

    if let Some(error) = init_error {
        error!("Source container with name: {name} ({key}) failed to initialize: {error}");
        return Some(plugin);
    }

    // A plugin left with `error` set is skipped by `handle`, so nothing
    // would ever reach the instance `init_source` just created.
    let instance_guard =
        PluginInstanceGuard::for_source(connector.container.clone(), plugin_id, key);

    let mut shutdown_rx = shutdown.clone();
    let setup_result = tokio::select! {
        biased;
        () = shutdown_rx.requested() => None,
        result = async {
            let encoders = stream_encoders(&config.streams).await?;
            let transforms = load_source_transforms(config.transforms.as_ref()).await?;
            setup_source_producer(
                key,
                config,
                SourceSettings {
                    encoders,
                    transforms,
                },
                iggy_client,
                stored,
            )
            .await
        } => Some(result),
    };
    match setup_result {
        Some(Ok((producer, transforms))) => {
            plugin.producer = Some(producer);
            plugin.transforms = transforms;
            instance_guard.disarm();
            info!(
                "Source container with name: {name} ({key}) initialized successfully with ID: {plugin_id}."
            );
            Some(plugin)
        }
        Some(Err(error)) => {
            let message = format!("Failed to set up source producer: {error}");
            error!("Source: {name} ({key}) - {message}");
            instance_guard.close().await;

            plugin.error = Some(message);
            Some(plugin)
        }
        None => {
            info!(
                "Shutting down during setup of source: {name} ({key}); closing plugin instance {plugin_id}."
            );
            instance_guard.close().await;
            None
        }
    }
}

#[expect(
    unsafe_code,
    reason = "The SDK exports a static NUL-terminated version string from the loaded library"
)]
fn get_plugin_version(container: &Container<SourceApi>) -> String {
    unsafe {
        let version_ptr = (container.iggy_source_version)();
        std::ffi::CStr::from_ptr(version_ptr)
            .to_string_lossy()
            .into_owned()
    }
}

pub fn init_source(
    container: &Container<SourceApi>,
    plugin_config: &serde_json::Value,
    id: u32,
    state: Option<&ConnectorState>,
) -> Result<(), RuntimeError> {
    // The configuration holds credentials, and the runtime cannot tell which
    // fields they are.
    trace!("Initializing source plugin (ID: {id})");
    let plugin_config = serde_json::to_string(plugin_config)
        .map_err(|_| RuntimeError::CannotConvertConfiguration)?;
    let state_ptr = state.map_or(std::ptr::null(), |s| s.0.as_ptr());
    let state_len = state.map_or(0, |s| s.0.len());
    let result = (container.iggy_source_open)(
        id,
        plugin_config.as_ptr(),
        plugin_config.len(),
        state_ptr,
        state_len,
        LOG_CALLBACK,
    );
    if result != 0 {
        let error = format!("Plugin initialization failed (ID: {id})");
        error!("{error}");
        Err(RuntimeError::InvalidConfiguration(error))
    } else {
        Ok(())
    }
}

/// Checks what of the streams, transforms, and schemas of a source needs no connection, so that
/// a restart can refuse a configuration that cannot start before it stops the running instance.
/// Returns the stream encoders and transforms, which the restart starts with.
pub async fn check_source_settings(
    streams: &[StreamProducerConfig],
    transforms: Option<&TransformsConfig>,
) -> Result<SourceSettings, RuntimeError> {
    if streams.is_empty() {
        return Err(RuntimeError::InvalidConfiguration(
            "No streams configured for source".to_owned(),
        ));
    }
    let transforms = load_source_transforms(transforms).await?;
    for stream in streams {
        let _: IggyDuration = parse_linger_time(stream)?;
        let _: Identifier = Identifier::named(&stream.stream).map_err(|error| {
            RuntimeError::InvalidConfiguration(format!(
                "Invalid stream name {:?}: {error}",
                stream.stream
            ))
        })?;
        let _: Identifier = Identifier::named(&stream.topic).map_err(|error| {
            RuntimeError::InvalidConfiguration(format!(
                "Invalid topic name {:?} for stream {:?}: {error}",
                stream.topic, stream.stream
            ))
        })?;
    }
    let encoders = stream_encoders(streams).await?;
    Ok(SourceSettings {
        encoders,
        transforms,
    })
}

/// The encoder of each stream of a source, in the order of its streams.
pub type StreamEncoders = Vec<Arc<dyn StreamEncoder>>;

/// The validated encoders and transforms built before a source starts.
pub struct SourceSettings {
    pub encoders: StreamEncoders,
    pub transforms: Vec<Arc<dyn Transform>>,
}

/// Builds the encoder of each of `streams` on the blocking pool, since an Avro encoder reads
/// its schema file and a slow file would hold the worker, and with it the HTTP API.
pub async fn stream_encoders(
    streams: &[StreamProducerConfig],
) -> Result<StreamEncoders, RuntimeError> {
    let streams = streams.to_vec();
    spawn_blocking(move || streams.iter().map(stream_encoder).collect())
        .await
        .map_err(|error| {
            RuntimeError::InvalidConfiguration(format!(
                "Failed to create the stream encoders: {error}"
            ))
        })?
}

async fn load_source_transforms(
    transforms_config: Option<&TransformsConfig>,
) -> Result<Vec<Arc<dyn Transform>>, RuntimeError> {
    let Some(transforms_config) = transforms_config else {
        return Ok(Vec::new());
    };
    transform::load(transforms_config).await.map_err(|error| {
        RuntimeError::InvalidConfiguration(format!("Failed to load transforms: {error}"))
    })
}

fn parse_linger_time(stream: &StreamProducerConfig) -> Result<IggyDuration, RuntimeError> {
    IggyDuration::from_str(stream.linger_time.as_deref().unwrap_or("5ms")).map_err(|error| {
        RuntimeError::InvalidConfiguration(format!("Invalid linger time: {error}"))
    })
}

fn stream_encoder(stream: &StreamProducerConfig) -> Result<Arc<dyn StreamEncoder>, RuntimeError> {
    match stream.schema {
        Schema::Avro => {
            let avro_config = AvroEncoderConfig {
                schema_json: stream.avro_schema_json.clone(),
                schema_path: stream.avro_schema_path.clone(),
                ..AvroEncoderConfig::default()
            };
            Ok(Arc::new(AvroStreamEncoder::try_new(avro_config).map_err(
                |error| {
                    RuntimeError::InvalidConfiguration(format!(
                        "Failed to create Avro encoder for stream '{}': {error}",
                        stream.stream
                    ))
                },
            )?))
        }
        other
        @ (Schema::Json | Schema::Raw | Schema::Text | Schema::Proto | Schema::FlatBuffer) => {
            Ok(other.encoder())
        }
    }
}

/// Returns the last stream's producer with its encoder, and the transforms.
/// `stored` is the state that init gave the plugin. An exactly-once source starts from it.
#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the guard through the complete state transition and its reporting"
)]
pub async fn setup_source_producer(
    key: &str,
    config: &SourceConfig,
    settings: SourceSettings,
    iggy_client: &IggyClient,
    stored: StoredState,
) -> Result<(SourceConnectorProducer, Vec<Arc<dyn Transform>>), RuntimeError> {
    let SourceSettings {
        encoders,
        transforms,
    } = settings;
    for t in &transforms {
        info!("Loaded transform: {:?} for source: {key}", t.r#type());
    }

    let mut last_producer = None;
    let mut last_encoder = None;
    let mut last_target = None;
    for (stream, encoder) in config.streams.iter().zip(encoders) {
        let linger_time = parse_linger_time(stream)?;
        ensure_durable_source_topic(iggy_client, &stream.stream, &stream.topic).await?;
        let batch_length = stream.batch_length.unwrap_or(1000);
        let mut builder = iggy_client
            .producer(&stream.stream, &stream.topic)?
            // The topic was validated above. If it disappears before init,
            // recreating it with producer defaults would drop the durability guarantee.
            .do_not_create_stream_if_not_exists()
            .do_not_create_topic_if_not_exists()
            .direct(
                DirectConfig::builder()
                    .batch_length(batch_length)
                    .linger_time(linger_time)
                    .build(),
            );
        if let Some(partition_id) = stream.partition_id {
            builder = builder.partitioning(Partitioning::partition_id(partition_id));
        }
        let producer = builder.build();
        producer.init().await?;
        last_target = if config.exactly_once {
            Some(ExactlyOnceTarget {
                stream: Identifier::named(&stream.stream)?,
                topic: Identifier::named(&stream.topic)?,
                partition_id: stream.partition_id.unwrap_or(0),
            })
        } else {
            None
        };
        last_encoder = Some(encoder);
        last_producer = Some(producer);
    }

    let producer = last_producer.ok_or_else(|| {
        RuntimeError::InvalidConfiguration("No streams configured for source".to_string())
    })?;
    let encoder = last_encoder.ok_or_else(|| {
        RuntimeError::InvalidConfiguration("No encoder configured for source".to_string())
    })?;

    Ok((
        SourceConnectorProducer {
            encoder,
            producer,
            exactly_once: last_target.map(|target| ExactlyOnce::new(key, target, stored)),
        },
        transforms,
    ))
}

async fn ensure_durable_source_topic(
    client: &IggyClient,
    stream_name: &str,
    topic_name: &str,
) -> Result<(), RuntimeError> {
    let stream_id = Identifier::named(stream_name)?;
    if client.get_stream(&stream_id).await?.is_none() {
        let _: iggy_common::StreamDetails = client
            .create_stream(stream_name, &StreamCreateOptions::default())
            .await?;
    }

    let topic_id = Identifier::named(topic_name)?;
    let topic = match client.get_topic(&stream_id, &topic_id).await? {
        Some(topic) => topic,
        None => {
            client
                .create_topic(
                    &stream_id,
                    topic_name,
                    &TopicCreateOptions {
                        partitions_count: Some(1),
                        durability: Durability::Persisted,
                        messages_required_to_save: Some(SOURCE_TOPIC_MESSAGES_REQUIRED_TO_SAVE),
                        ..TopicCreateOptions::default()
                    },
                )
                .await?
        }
    };

    validate_source_topic_durability(
        stream_name,
        topic_name,
        TopicRuntimeOptions::from_resource_options(&topic.options),
    )
}

fn validate_source_topic_durability(
    stream_name: &str,
    topic_name: &str,
    options: TopicRuntimeOptions,
) -> Result<(), RuntimeError> {
    if options.durability == Durability::Persisted {
        return Ok(());
    }

    Err(RuntimeError::InvalidConfiguration(format!(
        "Source destination topic '{stream_name}/{topic_name}' must use durability=persisted; found durability={}",
        options.durability
    )))
}

struct SourceForwarder {
    plugin_id: u32,
    plugin_key: String,
    verbose: bool,
    benchmark: bool,
    producer: SourceConnectorProducer,
    transforms: Vec<Arc<dyn Transform>>,
    state_storage: StateStorage,
    batch_result_callback: BatchResultCallback,
    context: Arc<RuntimeContext>,
    labels: Arc<SourceLabels>,
    /// What caused the last error that forwarding recorded for the source.
    error_cause: Option<ErrorCause>,
    /// Whether the plugin reports through the stop callback that its polling stopped. Without
    /// the callback, only a batch result that answers `BATCH_RESULT_STOPS_SOURCE` tells of it.
    reports_stops: bool,
}

impl SourceForwarder {
    async fn run(
        mut self,
        receiver: Receiver<ProducedBatch>,
        mut stop_receiver: mpsc::UnboundedReceiver<SourceStopReason>,
    ) {
        let plugin_id = self.plugin_id;
        let plugin_key = &self.plugin_key;
        info!("Source connector with ID: {plugin_id} started.");
        if self.benchmark {
            info!(
                "Benchmark mode enabled for source connector with ID: {plugin_id}, key: {plugin_key}. \
             Per-batch events on target 'iggy_connectors::benchmark'."
            );
        }
        self.context
            .sources
            .record_started(plugin_key, plugin_id, Some(&self.context.metrics))
            .await;

        let mut number = 1u64;
        let topic_metadata = TopicMetadata {
            stream: self.producer.producer.stream().to_string(),
            topic: self.producer.producer.topic().to_string(),
        };

        let mut stop_receiver_open = true;
        let end = loop {
            let produced_batch = tokio::select! {
                biased;
                stopped = stop_receiver.recv(), if stop_receiver_open => {
                    if let Some(reason) = stopped {
                        break ForwardingEnd::PluginStopped(reason);
                    }
                    stop_receiver_open = false;
                    continue;
                },
                batch = receiver.recv_async() => batch,
            };
            let Ok(produced_batch) = produced_batch else {
                break ForwardingEnd::Drained;
            };

            // A panic would end the task with the source shown as Running and nothing
            // forwarding its batches.
            match AssertUnwindSafe(self.forward(produced_batch, &topic_metadata, &mut number))
                .catch_unwind()
                .await
            {
                Ok(None) => {}
                Ok(Some(reason)) => break ForwardingEnd::PluginStopped(reason),
                Err(payload) => {
                    break ForwardingEnd::Panicked(panic_message(payload.as_ref()).to_owned());
                }
            }
        };
        info!("Source connector with ID: {plugin_id} stopped.");
        // A self-stopped source must release its sender even when no manager stop follows.
        if let Err(error) = tokio::task::spawn_blocking(move || cleanup_sender(plugin_id)).await {
            warn!(
                "The sender cleanup of source connector with ID: {plugin_id} did not run to completion: {error}"
            );
        }
        let error_msg = match end {
            ForwardingEnd::Drained => {
                self.context
                    .sources
                    .record_drained(&self.plugin_key, plugin_id, Some(&self.context.metrics))
                    .await;
                return;
            }
            ForwardingEnd::PluginStopped(reason) => format!(
                "Source polling stopped for connector with ID: {plugin_id}: {reason}; restart required"
            ),
            ForwardingEnd::Panicked(message) => format!(
                "Source connector with ID: {plugin_id} stopped forwarding batches after a panic: {message}; restart required"
            ),
        };
        match self
            .context
            .sources
            .report_unexpected_stop(
                &self.plugin_key,
                plugin_id,
                &error_msg,
                &self.context.metrics,
            )
            .await
        {
            StopReport::NewError => {
                error!("{error_msg}");
                self.context
                    .metrics
                    .inc_errors_with_labels(&self.labels.counter);
            }
            StopReport::AlreadyError => error!("{error_msg}"),
            StopReport::Ignored => {}
        }
    }

    /// Forwards one batch and hands its result to the plugin. Returns why the plugin stopped
    /// polling when only its answer to that result tells of the stop.
    async fn forward(
        &mut self,
        produced_batch: ProducedBatch,
        topic_metadata: &TopicMetadata,
        number: &mut u64,
    ) -> Option<SourceStopReason> {
        let plugin_id = self.plugin_id;
        let context = &self.context;
        let labels = &self.labels;
        let total_start = Instant::now();
        let batch_id = produced_batch.id;
        let produced_messages = produced_batch.messages;
        let count = produced_messages.messages.len();
        context
            .metrics
            .inc_messages_produced_with_labels(&labels.counter, count as u64);
        if self.verbose {
            info!("Source connector with ID: {plugin_id} received {count} messages");
        } else {
            debug!("Source connector with ID: {plugin_id} received {count} messages");
        }

        let (messages, decode_errors, decode_elapsed) =
            self.decode(produced_messages.schema, produced_messages.messages, number);
        let prepare_start = Instant::now();
        let processed = process_messages(
            plugin_id,
            &self.producer.encoder,
            topic_metadata,
            messages,
            &self.transforms,
            &context.metrics,
            labels,
        );
        let prepare_elapsed = prepare_start.elapsed();
        context
            .metrics
            .observe_stage_with_labels(&labels.stage_prepare, prepare_elapsed);

        let processing_errors = decode_errors + processed.error_count;

        let (batch_result, sent_count, iggy_send_elapsed, state_save_us) = self
            .deliver(
                batch_id,
                processed.messages,
                processing_errors,
                produced_messages.state,
                count,
            )
            .await;
        let stopped = self
            .report_result(batch_id, batch_result, sent_count, state_save_us.is_some())
            .await;
        let total_elapsed = total_start.elapsed();
        self.context
            .metrics
            .observe_stage_with_labels(&self.labels.stage_total, total_elapsed);

        if self.benchmark {
            benchmark::emit_source_event(
                &self.plugin_key,
                &topic_metadata.stream,
                &topic_metadata.topic,
                count,
                sent_count,
                benchmark::as_micros(decode_elapsed),
                benchmark::as_micros(prepare_elapsed),
                benchmark::as_micros(iggy_send_elapsed),
                state_save_us,
                benchmark::as_micros(total_elapsed),
            );
        }
        stopped
    }

    fn decode(
        &self,
        schema: Schema,
        incoming: Vec<iggy_connector_sdk::ProducedMessage>,
        number: &mut u64,
    ) -> (Vec<DecodedMessage>, u64, std::time::Duration) {
        let plugin_id = self.plugin_id;
        let context = &self.context;
        let labels = &self.labels;

        let mut messages: Vec<DecodedMessage> = Vec::with_capacity(incoming.len());
        let mut decode_errors = 0u64;
        let decode_start = Instant::now();
        for message in incoming {
            let Ok(payload) = schema.try_into_payload(message.payload) else {
                error!(
                    "Failed to decode message payload with schema: {schema} for source connector with ID: {plugin_id}",
                );
                decode_errors += 1;
                continue;
            };

            debug!(
                "Source connector with ID: {plugin_id}] received message: {number} | schema: {schema} | payload: {payload}"
            );
            messages.push(DecodedMessage {
                id: message.id,
                offset: None,
                headers: message.headers,
                checksum: message.checksum,
                timestamp: message.timestamp,
                origin_timestamp: message.origin_timestamp,
                payload,
            });
            *number += 1;
        }
        context
            .metrics
            .inc_errors_by_with_labels(&labels.counter, decode_errors);
        let decode_elapsed = decode_start.elapsed();
        context
            .metrics
            .observe_stage_with_labels(&labels.stage_decode, decode_elapsed);

        (messages, decode_errors, decode_elapsed)
    }

    async fn deliver(
        &mut self,
        batch_id: u64,
        outgoing: Vec<IggyMessage>,
        processing_errors: u64,
        state: Option<ConnectorState>,
        count: usize,
    ) -> (SourceBatchResult, usize, std::time::Duration, Option<u64>) {
        let plugin_id = self.plugin_id;
        let context = &self.context;
        let labels = &self.labels;
        let plugin_key = &self.plugin_key;

        let state_storage = &self.state_storage;
        let prepared_count = outgoing.len();
        let pending_state_error = state_storage.resolve_pending().await.err();
        let state_latched = state_storage.is_latched();
        let state_unavailable = pending_state_error.is_some() || state_latched;

        let iggy_send_start = Instant::now();
        let send_result = if state_unavailable {
            Err(SendError::Iggy(IggyError::Error))
        } else if processing_errors == 0 {
            match self.producer.exactly_once.as_mut() {
                Some(exactly_once) => {
                    let mut messages = outgoing;
                    exactly_once
                        .send(&context.iggy_clients.producer, state_storage, &mut messages)
                        .await
                }
                None => send_with_failed_tail_retries(
                    outgoing,
                    plugin_id,
                    &context.iggy_clients.producer,
                    |messages| self.producer.producer.send(messages),
                    |op| {
                        context
                            .iggy_clients
                            .producer
                            .resolve_operation(op, Instant::now() + BINARY_OPERATION_TIMEOUT)
                    },
                )
                .await
                .map_err(SendError::Iggy),
            }
        } else {
            Err(SendError::Iggy(IggyError::Error))
        };
        let sent_count = if send_result.is_ok() {
            prepared_count
        } else {
            0
        };
        let iggy_send_elapsed = iggy_send_start.elapsed();
        context
            .metrics
            .observe_stage_with_labels(&labels.stage_iggy_send, iggy_send_elapsed);

        // Total histogram + emit (below) run regardless of send outcome.

        if let Err(error) = send_result {
            let (error_msg, cause) = self.describe_rejection(
                batch_id,
                prepared_count,
                processing_errors,
                pending_state_error.as_ref(),
                state_latched,
                &error,
            );
            error!("{error_msg}");
            context.metrics.inc_errors_with_labels(&labels.counter);
            let preserve_original_error =
                matches!(pending_state_error.as_ref(), Some(SdkError::StateLatched))
                    || (pending_state_error.is_none() && state_latched);
            if !preserve_original_error {
                context
                    .sources
                    .set_error(plugin_key, plugin_id, &error_msg, Some(&context.metrics))
                    .await;
                self.note_error_cause(cause, 0);
            }

            (SourceBatchResult::Nack, 0, iggy_send_elapsed, None)
        } else {
            let (result, state_save_us) = self.save_state(state, count, sent_count).await;
            (result, sent_count, iggy_send_elapsed, state_save_us)
        }
    }

    /// The error of a batch that did not go out, and what caused it.
    fn describe_rejection(
        &self,
        batch_id: u64,
        prepared_count: usize,
        processing_errors: u64,
        pending_state_error: Option<&SdkError>,
        state_latched: bool,
        error: &SendError,
    ) -> (String, ErrorCause) {
        let plugin_id = self.plugin_id;
        match (pending_state_error, error) {
            (Some(state_error), _) => (
                format!(
                    "Rejected source batch {batch_id} while resolving a pending checkpoint for source connector with ID: {plugin_id}. {state_error}"
                ),
                ErrorCause::State,
            ),
            (None, _) if state_latched => (
                format!(
                    "Rejected source batch {batch_id} because state storage is latched for source connector with ID: {plugin_id}"
                ),
                ErrorCause::State,
            ),
            (None, SendError::State(state_error)) => (
                format!(
                    "Rejected source batch {batch_id} because its producer could not be saved to the state storage for source connector with ID: {plugin_id}. {state_error}"
                ),
                ErrorCause::State,
            ),
            (None, SendError::Iggy(_)) if processing_errors > 0 => (
                format!(
                    "Rejected source batch {batch_id} after {processing_errors} decode or processing errors for source connector with ID: {plugin_id}"
                ),
                ErrorCause::Batch,
            ),
            (None, SendError::Iggy(send_error)) => (
                format!(
                    "Failed to send {prepared_count} messages to stream: {}, topic: {} by source connector with ID: {plugin_id}. {send_error}",
                    self.producer.producer.stream(),
                    self.producer.producer.topic(),
                ),
                ErrorCause::Batch,
            ),
        }
    }

    async fn save_state(
        &mut self,
        state: Option<ConnectorState>,
        count: usize,
        sent_count: usize,
    ) -> (SourceBatchResult, Option<u64>) {
        let plugin_id = self.plugin_id;
        let context = &self.context;
        let labels = &self.labels;
        let plugin_key = &self.plugin_key;
        let state_storage = &self.state_storage;
        context
            .metrics
            .inc_messages_sent_with_labels(&labels.counter, sent_count as u64);

        if self.verbose {
            info!(
                "Sent {sent_count} of {count} messages to stream: {}, topic: {} by source connector with ID: {plugin_id}",
                self.producer.producer.stream(),
                self.producer.producer.topic()
            );
        } else {
            debug!(
                "Sent {sent_count} of {count} messages to stream: {}, topic: {} by source connector with ID: {plugin_id}",
                self.producer.producer.stream(),
                self.producer.producer.topic()
            );
        }

        let state_save_start = Instant::now();
        // An exactly-once source saves its producer only with new plugin bytes. Without
        // them, a restart produces the batch again with the same producer section.
        let saved = match self.producer.exactly_once.as_mut() {
            Some(exactly_once) => {
                exactly_once
                    .commit(&context.iggy_clients.producer, state_storage, state)
                    .await
            }
            None => match state {
                Some(state) => Some(state_storage.save(state).await),
                None => None,
            },
        };
        match saved {
            Some(Ok(())) => {
                debug!("State saved for source connector with ID: {plugin_id}");
                let elapsed = state_save_start.elapsed();
                context
                    .metrics
                    .observe_stage_with_labels(&labels.stage_state_save, elapsed);
                (SourceBatchResult::Ack, Some(benchmark::as_micros(elapsed)))
            }
            Some(Err(error)) => {
                let error_msg = format!(
                    "Failed to save state for source connector with ID: {plugin_id}. {error}"
                );
                error!("{error_msg}");
                context.metrics.inc_errors_with_labels(&labels.counter);
                context
                    .sources
                    .set_error(plugin_key, plugin_id, &error_msg, Some(&context.metrics))
                    .await;
                self.note_error_cause(ErrorCause::State, sent_count);
                (SourceBatchResult::Nack, None)
            }
            None => {
                debug!("No state provided for source connector with ID: {plugin_id}");
                (SourceBatchResult::Ack, None)
            }
        }
    }

    /// Records `cause` for the error that forwarding just reported. A state failure of a batch
    /// that sent no messages says nothing about the sends, so an error of a send stays the cause
    /// until a batch with messages goes out.
    fn note_error_cause(&mut self, cause: ErrorCause, sent_count: usize) {
        if cause == ErrorCause::State
            && sent_count == 0
            && self.error_cause == Some(ErrorCause::Batch)
        {
            return;
        }
        self.error_cause = Some(cause);
    }

    /// Hands the result of a batch to the plugin. Returns why the plugin stopped polling when its
    /// answer says that it stopped and no stop callback reports that.
    async fn report_result(
        &mut self,
        batch_id: u64,
        batch_result: SourceBatchResult,
        sent_count: usize,
        state_saved: bool,
    ) -> Option<SourceStopReason> {
        let batch_result_callback = self.batch_result_callback;
        let plugin_id = self.plugin_id;
        let context = &self.context;
        let labels = &self.labels;
        let plugin_key = &self.plugin_key;
        let result_code = tokio::task::spawn_blocking(move || {
            batch_result_callback(plugin_id, batch_id, batch_result as u8)
        })
        .await
        .unwrap_or(-1);
        if result_code == BATCH_RESULT_STOPS_SOURCE {
            debug!(
                "Source connector with ID: {plugin_id} received {batch_result:?} for batch ID: {batch_id} and stops polling"
            );
            // Without the callback, this answer is the only word of the stop, and it names no
            // reason.
            if !self.reports_stops {
                return Some(SourceStopReason::Unexpected);
            }
        } else if result_code != 0 {
            if context
                .sources
                .is_current_instance(plugin_key, plugin_id)
                .await
            {
                let error_msg = format!(
                    "Failed to deliver {batch_result:?} for source connector with ID: {plugin_id}, batch ID: {batch_id}. Plugin returned: {result_code}"
                );
                error!("{error_msg}");
                context.metrics.inc_errors_with_labels(&labels.counter);
                context
                    .sources
                    .set_error(plugin_key, plugin_id, &error_msg, Some(&context.metrics))
                    .await;
                self.error_cause = Some(ErrorCause::Batch);
            } else {
                trace!(
                    "Source connector with ID: {plugin_id} stopped before {batch_result:?} could be delivered for batch ID: {batch_id}"
                );
            }
        } else if should_recover_source(batch_result, sent_count, state_saved, self.error_cause) {
            context
                .sources
                .recover_from_error(plugin_key, plugin_id, Some(&context.metrics))
                .await;
            self.error_cause = None;
        }
        None
    }
}

/// How the forwarding loop of a source ended.
enum ForwardingEnd {
    /// The plugin and the manager let go of the sender, and no batch is left.
    Drained,
    /// The plugin reported that its polling stopped.
    PluginStopped(SourceStopReason),
    /// Forwarding a batch panicked, with this message.
    Panicked(String),
}

/// The text of a panic, which `panic!` and `assert!` give as `&str` or `String`.
fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("the panic carries no message")
}

/// What caused an error that forwarding recorded, which decides what clears it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorCause {
    /// A state save failed or could not run, so a later save that succeeds shows that the state
    /// storage works again.
    State,
    /// A send, a batch or its result failed. A batch without messages never reaches Iggy, so only
    /// a batch whose messages went out clears it.
    Batch,
}

fn should_recover_source(
    batch_result: SourceBatchResult,
    sent_count: usize,
    state_saved: bool,
    cause: Option<ErrorCause>,
) -> bool {
    if batch_result != SourceBatchResult::Ack {
        return false;
    }
    match cause {
        Some(ErrorCause::Batch) => sent_count > 0,
        Some(ErrorCause::State) => sent_count > 0 || state_saved,
        None => false,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Both startup and restart supply the plugin callbacks and delivery resources"
)]
pub fn spawn_source_handler(
    plugin_id: u32,
    plugin_key: &str,
    verbose: bool,
    benchmark: bool,
    producer: SourceConnectorProducer,
    transforms: Vec<Arc<dyn Transform>>,
    state_storage: StateStorage,
    handle_callback: HandleCallback,
    register_stop_callback: Option<RegisterStopCallback>,
    register_poll_error_callback: Option<RegisterPollErrorCallback>,
    batch_result_callback: BatchResultCallback,
    context: Arc<RuntimeContext>,
) -> Vec<JoinHandle<()>> {
    let (sender, receiver) = flume::unbounded();
    let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
    let reports_stops = register_stop_callback.is_some();
    let plugin_key = plugin_key.to_string();
    let labels = Arc::new(SourceLabels::new(&plugin_key));
    let _: Option<_> = SOURCE_SENDERS.insert(
        plugin_id,
        SourceSenderEntry {
            sender,
            stop_sender,
            error_counter: context.metrics.error_counter(&labels.counter),
        },
    );

    let blocking_handle = tokio::task::spawn_blocking(move || {
        start_source_polling(
            plugin_id,
            handle_callback,
            register_stop_callback,
            register_poll_error_callback,
        );
    });
    let handler_task = tokio::spawn(async move {
        SourceForwarder {
            plugin_id,
            plugin_key,
            verbose,
            benchmark,
            producer,
            transforms,
            state_storage,
            batch_result_callback,
            context,
            labels,
            error_cause: None,
            reports_stops,
        }
        .run(receiver, stop_receiver)
        .await;
    });

    vec![blocking_handle, handler_task]
}

fn start_source_polling(
    plugin_id: u32,
    handle_callback: HandleCallback,
    register_stop_callback: Option<RegisterStopCallback>,
    register_poll_error_callback: Option<RegisterPollErrorCallback>,
) {
    let registration_failed = register_stop_callback.map_or_else(|| {
        warn!(
            "Source connector with ID: {plugin_id} has no stop callback export; rebuild it with the current connector SDK to report poll-task stops"
        );
        false
    },|register|register(plugin_id, source_stopped)!=0);
    // Without the count the source still delivers, so a failure here does not stop it.
    match register_poll_error_callback {
        None => warn!(
            "Source connector with ID: {plugin_id} has no poll error callback export, so its poll errors are not counted; rebuild it with the current connector SDK to count them"
        ),
        Some(register) if register(plugin_id, source_poll_failed) != 0 => warn!(
            "Source connector with ID: {plugin_id} refused the poll error callback, so its poll errors are not counted"
        ),
        Some(_) => {}
    }
    let stop_reason = if registration_failed {
        Some(SourceStopReason::RegistrationFailed)
    } else if handle_callback(plugin_id, handle_produced_messages) != 0 {
        Some(SourceStopReason::HandlerFailed)
    } else {
        None
    };
    if let Some(reason) = stop_reason {
        source_stopped(plugin_id, reason as u8);
    }
}

pub fn handle(
    sources: Vec<SourceConnectorWrapper>,
    context: &Arc<RuntimeContext>,
) -> Vec<(String, Vec<JoinHandle<()>>)> {
    let mut handles = Vec::new();
    for source in sources {
        for plugin in source.plugins {
            let plugin_id = plugin.id;
            let plugin_key = plugin.key.clone();

            if let Some(error) = &plugin.error {
                error!(
                    "Failed to initialize source connector with ID: {plugin_id}: {error}. Skipping...",
                );
                continue;
            }
            info!("Starting handler for source connector with ID: {plugin_id}...");

            let Some(producer) = plugin.producer else {
                error!("Producer not initialized for source connector with ID: {plugin_id}");
                continue;
            };

            let handler_tasks = spawn_source_handler(
                plugin_id,
                &plugin_key,
                plugin.verbose,
                plugin.benchmark,
                producer,
                plugin.transforms,
                plugin.state_storage,
                source.handle_callback,
                source.register_stop_callback,
                source.register_poll_error_callback,
                source.batch_result_callback,
                context.clone(),
            );

            handles.push((plugin_key, handler_tasks));
        }
    }
    handles
}

struct ProcessedMessages {
    messages: Vec<IggyMessage>,
    error_count: u64,
}

fn process_messages(
    id: u32,
    encoder: &Arc<dyn StreamEncoder>,
    topic_metadata: &TopicMetadata,
    messages: Vec<DecodedMessage>,
    transforms: &Vec<Arc<dyn Transform>>,
    metrics: &Arc<crate::metrics::Metrics>,
    labels: &SourceLabels,
) -> ProcessedMessages {
    let mut iggy_messages = Vec::with_capacity(messages.len());
    // Accumulate per-message drops, flush once after the loop - one Family
    // lookup instead of one per message under filter/error storms.
    let mut error_count = 0u64;
    let mut filtered_count = 0u64;
    for input in messages {
        let mut current_message = Some(input);
        let mut transform_failed = false;
        for transform in transforms {
            let Some(input_message) = current_message.take() else {
                break;
            };

            match transform.transform(topic_metadata, input_message) {
                Ok(next) => current_message = next,
                Err(error) => {
                    error!(
                        "Transform '{:?}' failed for source connector with ID: {id}, stream: {}, topic: {}: {error}",
                        transform.r#type(),
                        topic_metadata.stream,
                        topic_metadata.topic
                    );
                    error_count += 1;
                    transform_failed = true;
                    break;
                }
            }
        }
        if transform_failed {
            continue;
        }

        // Filter contract: transform returning Ok(None) is an intentional drop.
        let Some(message) = current_message else {
            filtered_count += 1;
            continue;
        };

        let Ok(payload) = encoder.encode(message.payload) else {
            error!(
                "Failed to encode message payload for source connector with ID: {id}, stream: {}, topic: {}",
                topic_metadata.stream, topic_metadata.topic
            );
            error_count += 1;
            continue;
        };

        let Ok(iggy_message) = build_iggy_message(payload, message.id, message.headers) else {
            error!(
                "Failed to build Iggy message for source connector with ID: {id}, stream: {}, topic: {}",
                topic_metadata.stream, topic_metadata.topic
            );
            error_count += 1;
            continue;
        };

        iggy_messages.push(iggy_message);
    }
    metrics.inc_errors_by_with_labels(&labels.counter, error_count);
    if filtered_count > 0 {
        metrics.inc_messages_filtered_with_labels(&labels.counter, filtered_count);
    }
    ProcessedMessages {
        messages: iggy_messages,
        error_count,
    }
}

/// Sends `messages`, then resends only the failed tail of a partial failure, at most
/// [`MAX_FAILED_TAIL_RETRIES`] times.
///
/// The caller NACKs the batch on any error returned here. The plugin can then poll the same
/// messages again, and all of them are sent again. Chunks that committed before the error land
/// twice, and so does an uncertain chunk that committed: delivery is at-least-once. At the retry
/// limit the uncertain chunk is not resolved first, because its outcome would not change the
/// NACK. The producer resolves it before its next send to that partition.
async fn send_with_failed_tail_retries<S, SendFut, T, R, ResolveFut>(
    mut messages: Vec<IggyMessage>,
    plugin_id: u32,
    client: &IggyClient,
    mut send: S,
    mut resolve: R,
) -> Result<(), IggyError>
where
    S: FnMut(Vec<IggyMessage>) -> SendFut,
    SendFut: Future<Output = Result<T, IggyError>>,
    R: FnMut(u64) -> ResolveFut,
    ResolveFut: Future<Output = Result<(), IggyError>>,
{
    let mut retry = 0;
    loop {
        match send(messages).await {
            Ok(_) => return Ok(()),
            Err(IggyError::ProducerSendFailed {
                cause,
                failed,
                uncertain,
                committed,
                stream_name,
                topic_name,
            }) => {
                warn!(
                    cause_code = cause.as_code(),
                    "Source connector with ID: {plugin_id} send failed after {} chunks committed; {} messages remain",
                    committed.len(),
                    failed.len()
                );
                // Exhausted SDK reconnect tasks need an explicit connect. A possibly
                // submitted binary chunk returns OperationUncertain instead.
                if retry >= MAX_FAILED_TAIL_RETRIES
                    || failed.is_empty()
                    || (matches!(*cause, IggyError::NotConnected | IggyError::Disconnected)
                        && !matches!(
                            timeout(BINARY_OPERATION_TIMEOUT, client.connect()).await,
                            Ok(Ok(()))
                        ))
                {
                    return Err(IggyError::ProducerSendFailed {
                        cause,
                        failed,
                        uncertain,
                        committed,
                        stream_name,
                        topic_name,
                    });
                }

                messages = match Arc::try_unwrap(failed) {
                    Ok(recovered) => recovered,
                    Err(failed) => {
                        return Err(IggyError::ProducerSendFailed {
                            cause,
                            failed,
                            uncertain,
                            committed,
                            stream_name,
                            topic_name,
                        });
                    }
                };
                // The tail starts with the `uncertain` messages that `op` sent. A
                // resend under a new request id would append them twice if they
                // committed, so only a proved commit lets the rest go out.
                if let IggyError::OperationUncertain(op) = *cause {
                    resolve(op).await?;
                    drop(messages.drain(..uncertain.min(messages.len())));
                    if messages.is_empty() {
                        return Ok(());
                    }
                } else if let IggyError::LaneBlocked(op) = *cause {
                    // A restart loses the old producer's ownership set. Replaying
                    // its blocker preserves the outcome for its original caller
                    // and never confirms any messages in this unsent tail.
                    if matches!(resolve(op).await, Err(IggyError::OperationUncertain(_))) {
                        return Err(IggyError::LaneBlocked(op));
                    }
                }
                retry += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

#[expect(
    unsafe_code,
    reason = "The SDK owns the serialized batch until this callback returns"
)]
pub extern "C" fn handle_produced_messages(
    plugin_id: u32,
    batch_id: u64,
    messages_ptr: *const u8,
    messages_len: usize,
) -> i32 {
    unsafe {
        // Entry missing = SOURCE_SENDERS cleaned up at shutdown; benign race
        // expected on stop/restart. No metric (would conflate with real failures).
        let Some(entry) = SOURCE_SENDERS.get(&plugin_id) else {
            tracing::trace!(
                plugin_id,
                "dropping produced batch: sender already cleaned up"
            );
            return -1;
        };
        let messages = std::slice::from_raw_parts(messages_ptr, messages_len);
        match postcard::from_bytes::<ProducedMessages>(messages) {
            Ok(messages) => {
                if let Err(send_error) = entry.sender.send(ProducedBatch {
                    id: batch_id,
                    messages,
                }) {
                    error!(
                        "Failed to send messages for source connector with ID: {plugin_id}. Channel closed: {send_error}"
                    );
                    let _: u64 = entry.error_counter.inc();
                    return -1;
                }
                0
            }
            Err(err) => {
                error!(
                    "Failed to deserialize produced messages for source connector with ID: {plugin_id}. {err}"
                );
                let _: u64 = entry.error_counter.inc();
                -1
            }
        }
    }
}

fn build_iggy_message(
    payload: Vec<u8>,
    id: Option<u128>,
    headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
) -> Result<IggyMessage, IggyError> {
    match (id, headers) {
        (Some(id), Some(h)) => IggyMessage::builder()
            .payload(payload.into())
            .id(id)
            .user_headers(h)
            .build(),
        (Some(id), None) => IggyMessage::builder()
            .payload(payload.into())
            .id(id)
            .build(),
        (None, Some(h)) => IggyMessage::builder()
            .payload(payload.into())
            .user_headers(h)
            .build(),
        (None, None) => IggyMessage::builder().payload(payload.into()).build(),
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use super::*;
    use crate::configs::connectors::create_connectors_config_provider;
    use crate::configs::runtime::{ConnectorsConfig, IggyConfig, LocalConnectorsConfig};
    use crate::manager::sink::SinkManager;
    use crate::manager::source::{SourceDetails, SourceInfo, SourceManager};
    use crate::metrics::Metrics;
    use crate::state::{FileStateFactory, HttpStateFactory};
    use crate::stream::IggyClients;
    use iggy_common::IggyTimestamp;
    use iggy_connector_sdk::api::ConnectorStatus;
    use iggy_connector_sdk::source::SendCallback;
    use iggy_connector_sdk::transforms::TransformType;
    use secrecy::SecretString;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::future::{Ready, ready};
    use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    static TEST_PLUGIN_ID: AtomicU32 = AtomicU32::new(u32::MAX / 2);
    static HANDLE_CALLS: AtomicUsize = AtomicUsize::new(0);
    static DRAINED_BATCH_ID: AtomicU64 = AtomicU64::new(0);
    static DRAINED_BATCH_RESULT: AtomicU32 = AtomicU32::new(u32::MAX);

    extern "C" fn reject_stop_registration(_: u32, _: SourceStoppedCallback) -> i32 {
        -1
    }

    extern "C" fn accept_stop_registration(_: u32, _: SourceStoppedCallback) -> i32 {
        0
    }

    extern "C" fn reject_poll_error_registration(_: u32, _: SourcePollErrorCallback) -> i32 {
        -1
    }

    extern "C" fn reject_source_handle(_: u32, _: SendCallback) -> i32 {
        HANDLE_CALLS.fetch_add(1, Ordering::SeqCst);
        -1
    }

    extern "C" fn reject_source_handle_untracked(_: u32, _: SendCallback) -> i32 {
        -1
    }

    extern "C" fn ignore_batch_result(_: u32, _: u64, _: u8) -> i32 {
        0
    }

    extern "C" fn record_drained_batch_result(_: u32, batch_id: u64, result: u8) -> i32 {
        DRAINED_BATCH_RESULT.store(u32::from(result), Ordering::SeqCst);
        DRAINED_BATCH_ID.store(batch_id, Ordering::SeqCst);
        0
    }

    extern "C" fn stop_after_batch_result(_: u32, _: u64, _: u8) -> i32 {
        BATCH_RESULT_STOPS_SOURCE
    }

    async fn test_source_runtime(
        plugin_id: u32,
        plugin_key: &str,
        directory: &std::path::Path,
    ) -> (Arc<RuntimeContext>, StateStorage, SourceConnectorProducer) {
        let config_provider =
            create_connectors_config_provider(&ConnectorsConfig::Local(LocalConnectorsConfig {
                config_dir: directory.display().to_string(),
            }))
            .await
            .expect("local config provider should initialize");
        let state_factory = Arc::new(FileStateFactory::new(directory.display().to_string()));
        let state_storage = state_factory
            .storage_for(plugin_key)
            .expect("file state storage should initialize");
        let producer = SourceConnectorProducer {
            encoder: Schema::Raw.encoder(),
            producer: IggyClient::default()
                .producer("stream", "topic")
                .expect("producer builder should initialize")
                .build(),
            exactly_once: None,
        };
        let context = Arc::new(RuntimeContext {
            sinks: SinkManager::new(vec![]),
            sources: SourceManager::new(vec![SourceDetails {
                info: SourceInfo {
                    id: plugin_id,
                    key: plugin_key.to_string(),
                    name: plugin_key.to_string(),
                    path: "test".to_string(),
                    version: "test".to_string(),
                    enabled: true,
                    status: ConnectorStatus::Starting,
                    last_error: None,
                    plugin_config_format: None,
                },
                config: SourceConfig {
                    key: plugin_key.to_string(),
                    ..SourceConfig::default()
                },
                handler_tasks: vec![],
                container: None,
                instance: None,
                restart_guard: Arc::new(tokio::sync::Mutex::new(())),
            }]),
            api_key: SecretString::from("test".to_string()),
            config_provider: Arc::from(config_provider),
            metrics: Arc::new(Metrics::init()),
            start_time: IggyTimestamp::now(),
            iggy_clients: Arc::new(IggyClients {
                producer: IggyClient::default(),
                config: IggyConfig::default(),
            }),
            state_factory,
            shutting_down: watch::Sender::new(false),
        });
        (context, state_storage, producer)
    }

    async fn assert_start_failure(
        register_stop_callback: Option<RegisterStopCallback>,
        expected_reason: SourceStopReason,
    ) {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;

        let tasks = spawn_source_handler(
            plugin_id,
            &plugin_key,
            false,
            false,
            producer,
            vec![],
            state_storage,
            reject_source_handle_untracked,
            register_stop_callback,
            None,
            ignore_batch_result,
            Arc::clone(&context),
        );
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("source task should stop")
                .expect("source task should complete");
        }
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should be registered");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        let message = &source
            .info
            .last_error
            .as_ref()
            .expect("stop should record the reason")
            .message;
        assert!(message.contains(&expected_reason.to_string()));
        assert!(message.contains("restart required"));
        assert_eq!(context.metrics.get_sources_running(), 0);
        assert_eq!(
            context
                .metrics
                .error_counter(&SourceLabels::new(&plugin_key).counter)
                .get(),
            1
        );
    }

    fn next_plugin_id() -> u32 {
        TEST_PLUGIN_ID.fetch_add(1, Ordering::Relaxed)
    }

    fn test_message(marker: u8) -> IggyMessage {
        IggyMessage::builder()
            .payload(vec![marker].into())
            .build()
            .expect("test message should be valid")
    }

    fn failed_send(messages: Vec<IggyMessage>) -> IggyError {
        IggyError::ProducerSendFailed {
            cause: Box::new(IggyError::Error),
            failed: Arc::new(messages),
            uncertain: 0,
            committed: Arc::new(Vec::new()),
            stream_name: "test-stream".into(),
            topic_name: "test-topic".into(),
        }
    }

    /// A send whose first `chunk_length` messages were operation `op` and may
    /// have committed.
    fn uncertain_send(op: u64, chunk_length: usize, messages: Vec<IggyMessage>) -> IggyError {
        let mut failure = failed_send(messages);
        if let IggyError::ProducerSendFailed {
            cause, uncertain, ..
        } = &mut failure
        {
            **cause = IggyError::OperationUncertain(op);
            *uncertain = chunk_length;
        }
        failure
    }

    fn blocked_send(op: u64, messages: Vec<IggyMessage>) -> IggyError {
        let mut failure = failed_send(messages);
        if let IggyError::ProducerSendFailed { cause, .. } = &mut failure {
            **cause = IggyError::LaneBlocked(op);
        }
        failure
    }

    fn no_resolve(op: u64) -> Ready<Result<(), IggyError>> {
        panic!("operation {op} must not be resolved");
    }

    fn markers(messages: &[IggyMessage]) -> Vec<u8> {
        messages.iter().map(|message| message.payload[0]).collect()
    }

    #[test]
    fn given_serialized_batch_when_callback_runs_should_forward_batch_id() {
        let plugin_id = next_plugin_id();
        let batch_id = 73;
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, _stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: Counter::default(),
            },
        );
        let messages = ProducedMessages {
            schema: Schema::Raw,
            messages: Vec::new(),
            state: Some(ConnectorState(vec![1, 2, 3])),
        };
        let serialized = postcard::to_allocvec(&messages).expect("failed to serialize batch");

        assert_eq!(
            handle_produced_messages(plugin_id, batch_id, serialized.as_ptr(), serialized.len()),
            0
        );
        let forwarded = receiver.recv().expect("batch was not forwarded");
        assert_eq!(forwarded.id, batch_id);
        assert_eq!(
            forwarded
                .messages
                .state
                .expect("state should be preserved")
                .0,
            vec![1, 2, 3]
        );

        cleanup_sender(plugin_id);
    }

    #[test]
    fn given_source_stop_when_callback_runs_should_signal_forwarder() {
        let plugin_id = next_plugin_id();
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, mut stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: Counter::default(),
            },
        );

        source_stopped(plugin_id, SourceStopReason::NackLimit as u8);
        assert_eq!(stop_receiver.try_recv(), Ok(SourceStopReason::NackLimit));

        cleanup_sender(plugin_id);
        assert!(receiver.is_disconnected());
    }

    #[test]
    fn given_poll_errors_when_callback_runs_should_count_them_until_the_source_stops() {
        let plugin_id = next_plugin_id();
        let error_counter = Counter::default();
        let (sender, _receiver) = flume::unbounded();
        let (stop_sender, mut stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: error_counter.clone(),
            },
        );

        source_poll_failed(plugin_id);
        source_poll_failed(plugin_id);
        assert_eq!(error_counter.get(), 2);
        assert_eq!(
            stop_receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty),
            "a poll error must not stop the source"
        );

        cleanup_sender(plugin_id);
        source_poll_failed(plugin_id);
        assert_eq!(error_counter.get(), 2);
    }

    #[test]
    fn given_registration_failure_should_stop_without_starting_handle() {
        let plugin_id = next_plugin_id();
        let (sender, _receiver) = flume::unbounded();
        let (stop_sender, mut stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: Counter::default(),
            },
        );
        HANDLE_CALLS.store(0, Ordering::SeqCst);

        start_source_polling(
            plugin_id,
            reject_source_handle,
            Some(reject_stop_registration),
            None,
        );
        assert_eq!(
            stop_receiver.try_recv(),
            Ok(SourceStopReason::RegistrationFailed)
        );
        assert_eq!(HANDLE_CALLS.load(Ordering::SeqCst), 0);
        cleanup_sender(plugin_id);
    }

    #[test]
    fn given_handle_failure_should_signal_stop_reason() {
        let plugin_id = next_plugin_id();
        let (sender, _receiver) = flume::unbounded();
        let (stop_sender, mut stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: Counter::default(),
            },
        );

        start_source_polling(
            plugin_id,
            reject_source_handle_untracked,
            Some(accept_stop_registration),
            None,
        );
        assert_eq!(
            stop_receiver.try_recv(),
            Ok(SourceStopReason::HandlerFailed)
        );
        cleanup_sender(plugin_id);
    }

    #[test]
    fn given_poll_error_registration_failure_should_still_start_handle() {
        let plugin_id = next_plugin_id();
        let (sender, _receiver) = flume::unbounded();
        let (stop_sender, mut stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: Counter::default(),
            },
        );

        start_source_polling(
            plugin_id,
            reject_source_handle_untracked,
            Some(accept_stop_registration),
            Some(reject_poll_error_registration),
        );
        assert_eq!(
            stop_receiver.try_recv(),
            Ok(SourceStopReason::HandlerFailed)
        );
        cleanup_sender(plugin_id);
    }

    #[test]
    fn given_old_plugin_without_callback_exports_should_still_start_handle() {
        let plugin_id = next_plugin_id();
        let (sender, _receiver) = flume::unbounded();
        let (stop_sender, mut stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: Counter::default(),
            },
        );

        start_source_polling(plugin_id, reject_source_handle_untracked, None, None);
        assert_eq!(
            stop_receiver.try_recv(),
            Ok(SourceStopReason::HandlerFailed)
        );
        cleanup_sender(plugin_id);
    }

    #[tokio::test]
    async fn given_stop_registration_failure_should_report_restart_required() {
        assert_start_failure(
            Some(reject_stop_registration),
            SourceStopReason::RegistrationFailed,
        )
        .await;
    }

    #[tokio::test]
    async fn given_source_handle_failure_should_report_restart_required() {
        assert_start_failure(
            Some(accept_stop_registration),
            SourceStopReason::HandlerFailed,
        )
        .await;
    }

    #[tokio::test]
    async fn given_queued_batch_and_existing_error_when_stopped_should_not_process_or_recount() {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let (sender, receiver) = flume::unbounded();
        let queued = receiver.clone();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender: sender.clone(),
                stop_sender: stop_sender.clone(),
                error_counter: Counter::default(),
            },
        );
        let labels = Arc::new(SourceLabels::new(&plugin_key));
        let forwarding = tokio::spawn(
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: ignore_batch_result,
                context: Arc::clone(&context),
                labels: Arc::clone(&labels),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        );

        tokio::time::timeout(Duration::from_secs(2), async {
            while context.metrics.get_sources_running() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("forwarding loop should reach Running");
        context
            .sources
            .set_error(
                &plugin_key,
                plugin_id,
                "prior send failure",
                Some(&context.metrics),
            )
            .await;
        sender
            .send(ProducedBatch {
                id: 1,
                messages: ProducedMessages {
                    schema: Schema::Raw,
                    messages: vec![],
                    state: None,
                },
            })
            .expect("batch should enter the queue");
        stop_sender
            .send(SourceStopReason::NackLimit)
            .expect("stop should reach the forwarding loop");

        tokio::time::timeout(Duration::from_secs(2), forwarding)
            .await
            .expect("forwarding loop should stop")
            .expect("forwarding task should complete");
        assert_eq!(queued.try_recv().expect("queued batch must remain").id, 1);
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should remain registered");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        assert!(
            source
                .info
                .last_error
                .as_ref()
                .expect("stop reason should replace the prior error")
                .message
                .contains("consecutive NACK limit reached")
        );
        assert_eq!(context.metrics.get_sources_running(), 0);
        assert_eq!(context.metrics.error_counter(&labels.counter).get(), 0);
        assert!(!SOURCE_SENDERS.contains_key(&plugin_id));
    }

    fn empty_batch_with_state(id: u64, state: u8) -> ProducedBatch {
        ProducedBatch {
            id,
            messages: ProducedMessages {
                schema: Schema::Raw,
                messages: vec![],
                state: Some(ConnectorState(vec![state])),
            },
        }
    }

    #[tokio::test]
    async fn given_a_failed_save_of_an_empty_batch_when_the_next_save_succeeds_should_recover_the_source()
     {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let blocked_tmp = directory
            .path()
            .join(format!("source_{plugin_key}.state.tmp"));
        std::fs::create_dir(&blocked_tmp).expect("a directory blocks the temp file");
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        let forwarding = tokio::spawn(
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: ignore_batch_result,
                context: Arc::clone(&context),
                labels: Arc::new(SourceLabels::new(&plugin_key)),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        );
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should be registered");
        sender
            .send(empty_batch_with_state(1, 1))
            .expect("batch should enter the queue");
        tokio::time::timeout(Duration::from_secs(2), async {
            while source.lock().await.info.status != ConnectorStatus::Error {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the failed save should set the error");

        std::fs::remove_dir(&blocked_tmp).expect("the temp file path should clear");
        sender
            .send(empty_batch_with_state(2, 2))
            .expect("batch should enter the queue");
        drop(sender);
        drop(stop_sender);
        tokio::time::timeout(Duration::from_secs(2), forwarding)
            .await
            .expect("forwarding loop should stop")
            .expect("forwarding task should complete");

        let state_file = directory.path().join(format!("source_{plugin_key}.state"));
        assert_eq!(
            std::fs::read(state_file).expect("the state is saved"),
            vec![2]
        );
        let source = source.lock().await;
        assert!(
            source.info.last_error.is_none(),
            "the save that worked should clear the error of the failed one: {:?}",
            source.info.last_error
        );
        assert_ne!(source.info.status, ConnectorStatus::Error);
    }

    #[tokio::test]
    async fn given_a_failed_batch_when_an_empty_checkpoint_fails_and_then_saves_should_keep_the_error()
     {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let blocked_tmp = directory
            .path()
            .join(format!("source_{plugin_key}.state.tmp"));
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        let forwarding = tokio::spawn(
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: ignore_batch_result,
                context: Arc::clone(&context),
                labels: Arc::new(SourceLabels::new(&plugin_key)),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        );
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should be registered");
        // A message that does not decode fails its batch, which sends nothing.
        sender
            .send(ProducedBatch {
                id: 1,
                messages: ProducedMessages {
                    schema: Schema::Json,
                    messages: vec![iggy_connector_sdk::ProducedMessage {
                        id: None,
                        checksum: None,
                        timestamp: None,
                        origin_timestamp: None,
                        headers: None,
                        payload: b"not json".to_vec(),
                    }],
                    state: None,
                },
            })
            .expect("batch should enter the queue");
        tokio::time::timeout(Duration::from_secs(2), async {
            while source.lock().await.info.status != ConnectorStatus::Error {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the failed batch should set the error");

        std::fs::create_dir(&blocked_tmp).expect("a directory blocks the temp file");
        sender
            .send(empty_batch_with_state(2, 2))
            .expect("batch should enter the queue");
        tokio::time::timeout(Duration::from_secs(2), async {
            while !source
                .lock()
                .await
                .info
                .last_error
                .as_ref()
                .is_some_and(|error| error.message.contains("Failed to save state"))
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the failed save should replace the error message");
        std::fs::remove_dir(&blocked_tmp).expect("the temp file path should clear");
        sender
            .send(empty_batch_with_state(3, 3))
            .expect("batch should enter the queue");
        drop(sender);
        drop(stop_sender);
        tokio::time::timeout(Duration::from_secs(2), forwarding)
            .await
            .expect("forwarding loop should stop")
            .expect("forwarding task should complete");

        let state_file = directory.path().join(format!("source_{plugin_key}.state"));
        assert_eq!(
            std::fs::read(state_file).expect("the state is saved"),
            vec![3]
        );
        let source = source.lock().await;
        assert_eq!(
            source.info.status,
            ConnectorStatus::Error,
            "a saved checkpoint without messages does not show that batches go out again: {:?}",
            source.info.last_error
        );
        assert!(source.info.last_error.is_some());
    }

    #[tokio::test]
    async fn given_queued_batch_when_stop_channel_closes_should_deliver_result_before_stopping() {
        DRAINED_BATCH_ID.store(0, Ordering::SeqCst);
        DRAINED_BATCH_RESULT.store(u32::MAX, Ordering::SeqCst);
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        sender
            .send(ProducedBatch {
                id: 41,
                messages: ProducedMessages {
                    schema: Schema::Raw,
                    messages: vec![],
                    state: None,
                },
            })
            .expect("batch should enter the queue");
        drop(sender);
        drop(stop_sender);

        tokio::time::timeout(
            Duration::from_secs(2),
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: record_drained_batch_result,
                context: Arc::clone(&context),
                labels: Arc::new(SourceLabels::new(&plugin_key)),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        )
        .await
        .expect("forwarding loop should drain and stop");

        assert_eq!(DRAINED_BATCH_ID.load(Ordering::SeqCst), 41);
        assert_eq!(
            DRAINED_BATCH_RESULT.load(Ordering::SeqCst),
            u32::from(SourceBatchResult::Ack as u8)
        );
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should remain registered");
        assert_eq!(source.lock().await.info.status, ConnectorStatus::Stopped);
    }

    #[tokio::test]
    async fn given_a_result_that_stops_the_source_when_reported_should_not_count_a_delivery_error()
    {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        sender
            .send(ProducedBatch {
                id: 3,
                messages: ProducedMessages {
                    schema: Schema::Raw,
                    messages: vec![],
                    state: None,
                },
            })
            .expect("batch should enter the queue");
        drop(sender);
        drop(stop_sender);
        let labels = Arc::new(SourceLabels::new(&plugin_key));

        tokio::time::timeout(
            Duration::from_secs(2),
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: stop_after_batch_result,
                context: Arc::clone(&context),
                labels: Arc::clone(&labels),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        )
        .await
        .expect("forwarding loop should drain and stop");

        assert_eq!(context.metrics.error_counter(&labels.counter).get(), 0);
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should remain registered");
        let source = source.lock().await;
        assert!(
            source.info.last_error.is_none(),
            "the plugin received the result, so no delivery failed: {:?}",
            source.info.last_error
        );
    }

    #[tokio::test]
    async fn given_a_plugin_without_a_stop_callback_when_a_result_stops_it_should_report_the_stop_once()
     {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender: sender.clone(),
                stop_sender,
                error_counter: Counter::default(),
            },
        );
        let labels = Arc::new(SourceLabels::new(&plugin_key));
        let forwarding = tokio::spawn(
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: stop_after_batch_result,
                context: Arc::clone(&context),
                labels: Arc::clone(&labels),
                error_cause: None,
                reports_stops: false,
            }
            .run(receiver, stop_receiver),
        );

        sender
            .send(ProducedBatch {
                id: 1,
                messages: ProducedMessages {
                    schema: Schema::Raw,
                    messages: vec![],
                    state: None,
                },
            })
            .expect("batch should enter the queue");
        tokio::time::timeout(Duration::from_secs(2), forwarding)
            .await
            .expect("a result that stops the plugin should end the forwarding loop")
            .expect("forwarding task should complete");

        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should remain registered");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        assert!(
            source
                .info
                .last_error
                .as_ref()
                .is_some_and(|error| error.message.contains("restart required")),
            "the stop should leave its reason: {:?}",
            source.info.last_error
        );
        assert_eq!(context.metrics.error_counter(&labels.counter).get(), 1);
        assert_eq!(context.metrics.get_sources_running(), 0);
        assert!(!SOURCE_SENDERS.contains_key(&plugin_id));
    }

    #[tokio::test]
    async fn given_a_stopping_source_when_its_forwarder_starts_should_not_mark_it_running() {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should be registered");
        source.lock().await.info.status = ConnectorStatus::Stopping;
        let (sender, receiver) = flume::unbounded::<ProducedBatch>();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        let forwarding = tokio::spawn(
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![],
                state_storage,
                batch_result_callback: ignore_batch_result,
                context: Arc::clone(&context),
                labels: Arc::new(SourceLabels::new(&plugin_key)),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(source.lock().await.info.status, ConnectorStatus::Stopping);
        assert_eq!(context.metrics.get_sources_running(), 0);
        drop(sender);
        drop(stop_sender);
        tokio::time::timeout(Duration::from_secs(2), forwarding)
            .await
            .expect("forwarding loop should stop")
            .expect("forwarding task should complete");
    }

    struct PanickingTransform;

    impl Transform for PanickingTransform {
        fn r#type(&self) -> iggy_connector_sdk::transforms::TransformType {
            iggy_connector_sdk::transforms::TransformType::FilterFields
        }

        fn transform(
            &self,
            _metadata: &TopicMetadata,
            _message: DecodedMessage,
        ) -> Result<Option<DecodedMessage>, SdkError> {
            panic!("the transform fails as the test asks");
        }
    }

    #[tokio::test]
    async fn given_a_panicking_transform_when_a_batch_is_forwarded_should_stop_the_source_with_an_error()
     {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let (sender, receiver) = flume::unbounded();
        let (stop_sender, stop_receiver) = mpsc::unbounded_channel();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender: sender.clone(),
                stop_sender,
                error_counter: Counter::default(),
            },
        );
        let forwarding = tokio::spawn(
            SourceForwarder {
                plugin_id,
                plugin_key: plugin_key.clone(),
                verbose: false,
                benchmark: false,
                producer,
                transforms: vec![Arc::new(PanickingTransform)],
                state_storage,
                batch_result_callback: ignore_batch_result,
                context: Arc::clone(&context),
                labels: Arc::new(SourceLabels::new(&plugin_key)),
                error_cause: None,
                reports_stops: true,
            }
            .run(receiver, stop_receiver),
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while context.metrics.get_sources_running() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("forwarding loop should reach Running");

        sender
            .send(ProducedBatch {
                id: 1,
                messages: ProducedMessages {
                    schema: Schema::Raw,
                    messages: vec![iggy_connector_sdk::ProducedMessage {
                        id: None,
                        checksum: None,
                        timestamp: None,
                        origin_timestamp: None,
                        headers: None,
                        payload: vec![1],
                    }],
                    state: None,
                },
            })
            .expect("batch should enter the queue");
        tokio::time::timeout(Duration::from_secs(2), forwarding)
            .await
            .expect("forwarding loop should stop")
            .expect("forwarding task should complete");

        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should remain registered");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        assert!(
            source.info.last_error.is_some(),
            "the panic should leave its reason"
        );
        assert_eq!(context.metrics.get_sources_running(), 0);
        assert!(!SOURCE_SENDERS.contains_key(&plugin_id));
    }

    #[test]
    fn given_invalid_payload_when_callback_runs_should_reject_batch() {
        let plugin_id = next_plugin_id();
        let (sender, _receiver) = flume::unbounded();
        let (stop_sender, _stop_receiver) = mpsc::unbounded_channel();
        let error_counter = Counter::default();
        SOURCE_SENDERS.insert(
            plugin_id,
            SourceSenderEntry {
                sender,
                stop_sender,
                error_counter: error_counter.clone(),
            },
        );
        let invalid_payload = [0xff];

        assert_eq!(
            handle_produced_messages(
                plugin_id,
                1,
                invalid_payload.as_ptr(),
                invalid_payload.len(),
            ),
            -1
        );
        assert_eq!(error_counter.get(), 1);

        cleanup_sender(plugin_id);
    }

    #[test]
    fn given_missing_sender_when_callback_runs_should_reject_batch() {
        let plugin_id = next_plugin_id();
        let serialized = postcard::to_allocvec(&ProducedMessages {
            schema: Schema::Raw,
            messages: Vec::new(),
            state: None,
        })
        .expect("failed to serialize batch");

        assert_eq!(
            handle_produced_messages(plugin_id, 1, serialized.as_ptr(), serialized.len()),
            -1
        );
    }

    #[test]
    fn given_acknowledged_nonempty_batch_when_recovering_should_restore_source_status() {
        assert!(should_recover_source(
            SourceBatchResult::Ack,
            1,
            false,
            Some(ErrorCause::Batch)
        ));
        assert!(should_recover_source(
            SourceBatchResult::Ack,
            1,
            false,
            Some(ErrorCause::State)
        ));
    }

    #[test]
    fn given_no_recorded_error_when_nonempty_batch_is_acked_should_skip_recovery() {
        assert!(!should_recover_source(
            SourceBatchResult::Ack,
            1,
            false,
            None
        ));
        assert!(!should_recover_source(
            SourceBatchResult::Ack,
            1,
            true,
            None
        ));
    }

    #[tokio::test]
    async fn given_healthy_source_when_nonempty_batch_is_acked_should_not_lock_manager() {
        let plugin_id = next_plugin_id();
        let plugin_key = format!("source_{plugin_id}");
        let directory = tempfile::tempdir().expect("test directory should exist");
        let (context, state_storage, producer) =
            test_source_runtime(plugin_id, &plugin_key, directory.path()).await;
        let source = context
            .sources
            .get(&plugin_key)
            .expect("source should be registered");
        let _details_guard = source.lock().await;
        let mut forwarder = SourceForwarder {
            plugin_id,
            plugin_key,
            verbose: false,
            benchmark: false,
            producer,
            transforms: vec![],
            state_storage,
            batch_result_callback: ignore_batch_result,
            context,
            labels: Arc::new(SourceLabels::new("healthy")),
            error_cause: None,
            reports_stops: true,
        };

        let stopped = tokio::time::timeout(
            Duration::from_secs(1),
            forwarder.report_result(1, SourceBatchResult::Ack, 1, false),
        )
        .await
        .expect("an ACK with no error to clear must not take the manager lock");
        assert_eq!(stopped, None);
    }

    #[test]
    fn given_acknowledged_empty_batch_when_recovering_should_preserve_source_error() {
        assert!(!should_recover_source(
            SourceBatchResult::Ack,
            0,
            false,
            None
        ));
        assert!(!should_recover_source(
            SourceBatchResult::Ack,
            0,
            true,
            Some(ErrorCause::Batch)
        ));
    }

    #[test]
    fn given_rejected_nonempty_batch_when_recovering_should_preserve_source_error() {
        assert!(!should_recover_source(
            SourceBatchResult::Nack,
            1,
            false,
            Some(ErrorCause::Batch)
        ));
    }

    #[test]
    fn given_persisted_per_batch_topic_when_validating_source_destination_should_accept() {
        let options = TopicRuntimeOptions {
            durability: Durability::Persisted,
            messages_required_to_save: Some(1),
            ..TopicRuntimeOptions::default()
        };

        assert!(validate_source_topic_durability("stream", "topic", options).is_ok());
    }

    #[test]
    fn given_replicated_topic_when_validating_source_destination_should_reject() {
        let options = TopicRuntimeOptions {
            durability: Durability::Replicated,
            messages_required_to_save: Some(1),
            ..TopicRuntimeOptions::default()
        };

        let error = validate_source_topic_durability("stream", "topic", options)
            .expect_err("replicated topic must not receive checkpointed source data");

        assert!(error.to_string().contains("durability=replicated"));
    }

    #[test]
    fn given_persisted_buffered_topic_when_validating_source_destination_should_accept() {
        let options = TopicRuntimeOptions {
            durability: Durability::Persisted,
            messages_required_to_save: Some(10),
            ..TopicRuntimeOptions::default()
        };

        assert!(validate_source_topic_durability("stream", "topic", options).is_ok());
    }

    #[test]
    fn given_partially_committed_send_should_retry_only_failed_tail() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let mut attempts = Vec::new();
            let mut responses = VecDeque::from([
                Err(failed_send(vec![test_message(2), test_message(3)])),
                Ok(()),
            ]);

            let result = send_with_failed_tail_retries(
                vec![test_message(1), test_message(2), test_message(3)],
                31,
                &IggyClient::default(),
                |messages| {
                    attempts.push(
                        messages
                            .iter()
                            .map(|message| message.payload[0])
                            .collect::<Vec<_>>(),
                    );
                    ready(responses.pop_front().expect("send response should exist"))
                },
                no_resolve,
            )
            .await;

            assert!(result.is_ok());
            assert_eq!(attempts, vec![vec![1, 2, 3], vec![2, 3]]);
        });
    }

    #[test]
    fn given_repeated_failed_tail_when_retries_are_exhausted_should_return_error() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let mut attempts = 0;
            let mut responses = VecDeque::from(
                (0..=MAX_FAILED_TAIL_RETRIES)
                    .map(|_| Err::<(), _>(failed_send(vec![test_message(1)])))
                    .collect::<Vec<_>>(),
            );

            let result = send_with_failed_tail_retries(
                vec![test_message(1)],
                37,
                &IggyClient::default(),
                |_| {
                    attempts += 1;
                    ready(responses.pop_front().expect("send response should exist"))
                },
                no_resolve,
            )
            .await;

            assert!(matches!(result, Err(IggyError::ProducerSendFailed { .. })));
            assert_eq!(attempts, MAX_FAILED_TAIL_RETRIES + 1);
        });
    }

    #[test]
    fn given_shared_failed_tail_when_retrying_should_return_original_error() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let failed = Arc::new(vec![test_message(2)]);
            let retained = Arc::clone(&failed);
            let mut response = Some(Err::<(), _>(IggyError::ProducerSendFailed {
                cause: Box::new(IggyError::Error),
                failed,
                uncertain: 0,
                committed: Arc::new(Vec::new()),
                stream_name: "test-stream".into(),
                topic_name: "test-topic".into(),
            }));
            let mut attempts = 0;

            let result = send_with_failed_tail_retries(
                vec![test_message(1), test_message(2)],
                41,
                &IggyClient::default(),
                |_| {
                    attempts += 1;
                    ready(response.take().expect("send response should exist"))
                },
                no_resolve,
            )
            .await;

            assert!(matches!(result, Err(IggyError::ProducerSendFailed { .. })));
            assert_eq!(attempts, 1);
            assert_eq!(retained.len(), 1);
        });
    }

    #[test]
    fn given_unsent_tail_when_reconnect_fails_should_preserve_the_original_failure() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            for failure_cause in [IggyError::NotConnected, IggyError::Disconnected] {
                let client = IggyClient::default();
                client.shutdown().await.expect("client should shut down");
                let mut failure = failed_send(vec![test_message(2), test_message(3)]);
                let IggyError::ProducerSendFailed { cause, .. } = &mut failure else {
                    panic!("expected producer failure");
                };
                **cause = failure_cause.clone();
                let mut responses = VecDeque::from([Err(failure), Ok(())]);
                let mut attempts = 0;

                let result = send_with_failed_tail_retries(
                    vec![test_message(1), test_message(2), test_message(3)],
                    43,
                    &client,
                    |_| {
                        attempts += 1;
                        ready(responses.pop_front().expect("send response should exist"))
                    },
                    no_resolve,
                )
                .await;

                let Err(IggyError::ProducerSendFailed {
                    cause,
                    failed,
                    committed,
                    stream_name,
                    topic_name,
                    ..
                }) = result
                else {
                    panic!("reconnect failure must preserve the producer failure");
                };
                assert_eq!(*cause, failure_cause);
                assert_eq!(
                    failed
                        .iter()
                        .map(|message| message.payload[0])
                        .collect::<Vec<_>>(),
                    [2, 3]
                );
                assert!(committed.is_empty());
                assert_eq!(stream_name.as_ref(), "test-stream");
                assert_eq!(topic_name.as_ref(), "test-topic");
                assert_eq!(attempts, 1, "reconnect failure must not resubmit the tail");
            }
        });
    }

    #[test]
    fn given_previous_source_blocker_when_resolved_should_send_the_entire_unsent_tail() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            for outcome in [
                Ok(()),
                Err(IggyError::StreamNameNotFound("previous-stream".to_string())),
                Err(IggyError::OperationNotRetained(7)),
            ] {
                let resolved = Cell::new(false);
                let mut attempts = Vec::new();
                let result = send_with_failed_tail_retries(
                    vec![test_message(1), test_message(2), test_message(3)],
                    47,
                    &IggyClient::default(),
                    |messages| {
                        attempts.push(markers(&messages));
                        ready(if resolved.get() {
                            Ok(())
                        } else {
                            Err(blocked_send(7, messages))
                        })
                    },
                    |op| {
                        assert_eq!(op, 7);
                        resolved.set(true);
                        ready(outcome.clone())
                    },
                )
                .await;

                assert_eq!(result, Ok(()), "earlier operation outcome: {outcome:?}");
                assert_eq!(attempts, [vec![1, 2, 3], vec![1, 2, 3]]);
            }
        });
    }

    #[test]
    fn given_previous_source_blocker_when_still_uncertain_should_not_send_the_unsent_tail() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let mut attempts = Vec::new();
            let mut resolved = Vec::new();
            let result = send_with_failed_tail_retries(
                vec![test_message(1), test_message(2), test_message(3)],
                47,
                &IggyClient::default(),
                |messages| {
                    attempts.push(markers(&messages));
                    ready(Err::<(), _>(blocked_send(7, messages)))
                },
                |op| {
                    resolved.push(op);
                    ready(Err(IggyError::OperationUncertain(op)))
                },
            )
            .await;

            assert_eq!(result, Err(IggyError::LaneBlocked(7)));
            assert_eq!(attempts, [vec![1, 2, 3]]);
            assert_eq!(resolved, [7]);
        });
    }

    #[test]
    fn given_uncertain_chunk_when_resolve_proves_it_should_resend_only_the_rest() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let failed = vec![
                test_message(1),
                test_message(2),
                test_message(3),
                test_message(4),
            ];
            let mut responses = VecDeque::from([Err(uncertain_send(7, 2, failed)), Ok(())]);
            let mut attempts = Vec::new();
            let mut resolved = Vec::new();

            let result = send_with_failed_tail_retries(
                vec![
                    test_message(1),
                    test_message(2),
                    test_message(3),
                    test_message(4),
                ],
                47,
                &IggyClient::default(),
                |messages| {
                    attempts.push(markers(&messages));
                    ready(responses.pop_front().expect("send response should exist"))
                },
                |op| {
                    resolved.push(op);
                    ready(Ok(()))
                },
            )
            .await;

            assert_eq!(result, Ok(()));
            assert_eq!(attempts, [vec![1, 2, 3, 4], vec![3, 4]]);
            assert_eq!(resolved, [7]);
        });
    }

    #[test]
    fn given_uncertain_chunk_when_resolve_fails_should_return_that_error_without_a_resend() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let failed = vec![test_message(1), test_message(2), test_message(3)];
            let mut responses = VecDeque::from([Err(uncertain_send(7, 1, failed)), Ok(())]);
            let mut attempts = Vec::new();

            let result = send_with_failed_tail_retries(
                vec![test_message(1), test_message(2), test_message(3)],
                53,
                &IggyClient::default(),
                |messages| {
                    attempts.push(markers(&messages));
                    ready(responses.pop_front().expect("send response should exist"))
                },
                |op| ready(Err(IggyError::OperationNotRetained(op))),
            )
            .await;

            assert_eq!(result, Err(IggyError::OperationNotRetained(7)));
            assert_eq!(attempts, [vec![1, 2, 3]]);
        });
    }

    #[test]
    fn given_uncertain_last_chunk_when_resolve_proves_it_should_not_send_again() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let failed = vec![test_message(1), test_message(2), test_message(3)];
            let mut responses = VecDeque::from([Err(uncertain_send(7, 3, failed)), Ok(())]);
            let mut attempts = Vec::new();

            let result = send_with_failed_tail_retries(
                vec![test_message(1), test_message(2), test_message(3)],
                59,
                &IggyClient::default(),
                |messages| {
                    attempts.push(markers(&messages));
                    ready(responses.pop_front().expect("send response should exist"))
                },
                |_| ready(Ok(())),
            )
            .await;

            assert_eq!(result, Ok(()));
            assert_eq!(attempts, [vec![1, 2, 3]]);
        });
    }

    #[tokio::test]
    async fn given_shutdown_during_checkpoint_read_when_initializing_sources_should_skip_opening() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind state server");
        let addr = listener.local_addr().expect("local addr");
        let (shutdown_tx, shutdown) = ShutdownSignal::channel();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept request");
            let mut buf = [0u8; 1024];
            let _bytes = stream.read(&mut buf).await.expect("read request");
            // Signal shutdown while the HTTP checkpoint read is in flight, then
            // reply 404 so load_plugin_state completes right as shutdown is set.
            let _: bool = shutdown_tx.send_replace(true);
            stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .expect("write 404");
        });

        let http_config = crate::configs::runtime::HttpStateConfig {
            url: format!("http://{addr}/state"),
            ..Default::default()
        };
        let factory: Arc<dyn StateStorageFactory> =
            Arc::new(HttpStateFactory::new(&http_config).expect("http state factory"));
        let dir = tempfile::TempDir::new().expect("temp dir should be created");
        // An existing non-library file passes `resolve_plugin_path`, so if
        // `source::init` fails to re-check shutdown after the checkpoint read,
        // it reaches `load_container` and pushes a `FailedPlugin`.
        let fake_plugin = dir.path().join("fake_source.so");
        std::fs::write(&fake_plugin, b"not a shared library").expect("write fake plugin");

        let mut source_configs = HashMap::new();
        let _: Option<_> = source_configs.insert(
            "random".to_owned(),
            SourceConfig {
                key: "random".to_owned(),
                enabled: true,
                name: "Random Source".to_owned(),
                path: fake_plugin.to_string_lossy().into_owned(),
                ..Default::default()
            },
        );

        let (connectors, failed) =
            init(source_configs, &IggyClient::default(), &factory, &shutdown)
                .await
                .expect("source init should return cleanly on shutdown");
        server.await.expect("state server task");

        assert!(
            connectors.is_empty(),
            "source must not be opened after shutdown arrived during checkpoint read"
        );
        assert!(
            failed.is_empty(),
            "source must skip container loading after shutdown arrived during checkpoint read"
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn given_a_proto_convert_schema_file_that_blocks_when_checking_source_settings_should_leave_the_worker_free()
     {
        const BLOCKED_SCHEMA_RELEASE: Duration = Duration::from_secs(2);
        let directory = tempfile::TempDir::new().expect("a temporary directory");
        let schema_path = directory.path().join("schema.proto");
        let made = std::process::Command::new("mkfifo")
            .arg(&schema_path)
            .status()
            .expect("mkfifo should run");
        assert!(made.success(), "mkfifo should create the pipe");
        let stream = StreamProducerConfig {
            stream: "test_stream".to_owned(),
            topic: "test_topic".to_owned(),
            ..StreamProducerConfig::default()
        };
        let transforms = TransformsConfig {
            transforms: HashMap::from([(
                TransformType::ProtoConvert,
                serde_json::json!({
                    "enabled": true,
                    "source_format": "json",
                    "target_format": "proto",
                    "schema_path": schema_path,
                    "include_paths": [directory.path()],
                    "message_type": "Event",
                    "preserve_unknown_fields": false,
                    "conversion_options": {
                        "validate_messages": true,
                        "pretty_json": false,
                        "include_metadata": false,
                        "type_url_prefix": "type.googleapis.com",
                        "strict_mode": false
                    }
                }),
            )]),
        };
        let check =
            tokio::spawn(async move { check_source_settings(&[stream], Some(&transforms)).await });
        let writer = std::thread::spawn(move || {
            std::thread::sleep(BLOCKED_SCHEMA_RELEASE);
            std::fs::write(
                &schema_path,
                "syntax = \"proto3\";\nmessage Event { string id = 1; }\n",
            )
            .expect("the proto schema should be written to the pipe");
        });

        let started = Instant::now();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let waited = started.elapsed();

        assert!(
            waited < BLOCKED_SCHEMA_RELEASE,
            "the worker should stay free while proto_convert compiles its schema file, waited {waited:?}"
        );
        writer.join().expect("the schema writer should finish");
        let settings = check
            .await
            .expect("the check should finish")
            .expect("the proto transform should load");
        assert_eq!(settings.transforms.len(), 1);
    }
}
