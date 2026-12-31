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

use crate::configs::connectors::{ConnectorsConfigProvider, SinkConfig, SourceConfig};
use crate::configs::runtime::ConnectorsRuntimeConfig;
use crate::metrics::Metrics;
use crate::state::StateStorageFactory;
use crate::stream::IggyClients;
use crate::{
    FailedPlugin, SinkConnectorWrapper, SourceConnectorWrapper,
    manager::{
        sink::{SinkDetails, SinkInfo, SinkManager},
        source::{SourceDetails, SourceInfo, SourceManager},
    },
};
use iggy_common::IggyTimestamp;
use iggy_connector_sdk::api::ConnectorError;
use iggy_connector_sdk::api::ConnectorStatus;
use secrecy::SecretString;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{Mutex, watch};
use tracing::error;

pub struct RuntimeContext {
    pub sinks: SinkManager,
    pub sources: SourceManager,
    pub api_key: SecretString,
    pub config_provider: Arc<dyn ConnectorsConfigProvider>,
    pub metrics: Arc<Metrics>,
    pub start_time: IggyTimestamp,
    pub iggy_clients: Arc<IggyClients>,
    pub state_factory: Arc<dyn StateStorageFactory>,
    pub shutting_down: watch::Sender<bool>,
}

impl RuntimeContext {
    /// Marks the runtime as shutting down, after which it refuses to restart a connector and
    /// cancels any restart that is still connecting or setting up. Call it before the shutdown
    /// stops the first connector.
    pub fn begin_shutdown(&self) {
        let _: bool = self.shutting_down.send_replace(true);
    }

    pub fn is_shutting_down(&self) -> bool {
        *self.shutting_down.borrow()
    }

    /// Resolves once [`Self::begin_shutdown`] has been called, returning immediately if shutdown
    /// has already begun.
    pub fn shutdown_requested(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut receiver = self.shutting_down.subscribe();
        async move {
            drop(receiver.wait_for(|shutting_down| *shutting_down).await);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Startup passes the two plugin registries with their configurations and shared services"
)]
pub fn init(
    config: &ConnectorsRuntimeConfig,
    sinks_config: &HashMap<String, SinkConfig>,
    sources_config: &HashMap<String, SourceConfig>,
    sink_wrappers: &[SinkConnectorWrapper],
    source_wrappers: &[SourceConnectorWrapper],
    failed_sinks: &[FailedPlugin],
    failed_sources: &[FailedPlugin],
    config_provider: Box<dyn ConnectorsConfigProvider>,
    iggy_clients: Arc<IggyClients>,
    state_factory: Arc<dyn StateStorageFactory>,
) -> RuntimeContext {
    let metrics = Arc::new(Metrics::init());
    let mut sink_details = map_sinks(sinks_config, sink_wrappers);
    sink_details.extend(map_failed_sinks(sinks_config, failed_sinks));
    sink_details.extend(map_disabled_sinks(sinks_config));
    let mut source_details = map_sources(sources_config, source_wrappers);
    source_details.extend(map_failed_sources(sources_config, failed_sources));
    source_details.extend(map_disabled_sources(sources_config));

    let sinks = SinkManager::new(sink_details);
    let sources = SourceManager::new(source_details);

    metrics.set_sinks_total(u32::try_from(sinks_config.len()).unwrap_or(u32::MAX));
    metrics.set_sources_total(u32::try_from(sources_config.len()).unwrap_or(u32::MAX));

    RuntimeContext {
        sinks,
        sources,
        api_key: config.http.api_key.clone(),
        config_provider: Arc::from(config_provider),
        metrics,
        start_time: IggyTimestamp::now(),
        iggy_clients,
        state_factory,
        shutting_down: watch::Sender::new(false),
    }
}

fn map_sinks(
    sinks_config: &HashMap<String, SinkConfig>,
    sink_wrappers: &[SinkConnectorWrapper],
) -> Vec<SinkDetails> {
    let mut sinks = vec![];
    for sink_wrapper in sink_wrappers {
        for sink_plugin in &sink_wrapper.plugins {
            let Some(config) = sinks_config.get(&sink_plugin.key) else {
                error!("Missing sink config for: {}", sink_plugin.key);
                continue;
            };

            let status = if sink_plugin.error.is_some() {
                ConnectorStatus::Error
            } else if config.enabled {
                ConnectorStatus::Starting
            } else {
                ConnectorStatus::Stopped
            };

            // A sink whose plugin failed to open or whose setup failed has its instance
            // closed already.
            let instance = sink_plugin.error.is_none().then_some(sink_plugin.id);
            sinks.push(SinkDetails::new(
                SinkInfo {
                    id: sink_plugin.id,
                    key: sink_plugin.key.clone(),
                    name: sink_plugin.name.clone(),
                    path: sink_plugin.path.clone(),
                    version: sink_plugin.version.clone(),
                    enabled: config.enabled,
                    status,
                    last_error: sink_plugin
                        .error
                        .as_ref()
                        .map(|err| ConnectorError::new(&err.clone())),
                    plugin_config_format: sink_plugin.config_format,
                },
                config.clone(),
                instance,
            ));
        }
    }
    sinks
}

fn map_sources(
    sources_config: &HashMap<String, SourceConfig>,
    source_wrappers: &[SourceConnectorWrapper],
) -> Vec<SourceDetails> {
    let mut sources = vec![];
    for source_wrapper in source_wrappers {
        for source_plugin in &source_wrapper.plugins {
            let Some(config) = sources_config.get(&source_plugin.key) else {
                error!("Missing source config for: {}", source_plugin.key);
                continue;
            };

            let status = if source_plugin.error.is_some() {
                ConnectorStatus::Error
            } else if config.enabled {
                ConnectorStatus::Starting
            } else {
                ConnectorStatus::Stopped
            };

            // A source whose plugin failed to open or whose setup failed has its instance
            // closed already, so a stop must not close it again.
            let instance = source_plugin.error.is_none().then_some(source_plugin.id);
            sources.push(SourceDetails {
                info: SourceInfo {
                    id: source_plugin.id,
                    key: source_plugin.key.clone(),
                    name: source_plugin.name.clone(),
                    path: source_plugin.path.clone(),
                    version: source_plugin.version.clone(),
                    enabled: config.enabled,
                    status,
                    last_error: source_plugin
                        .error
                        .as_ref()
                        .map(|err| ConnectorError::new(&err.clone())),
                    plugin_config_format: source_plugin.config_format,
                },
                config: config.clone(),
                handler_tasks: vec![],
                container: None,
                instance,
                restart_guard: Arc::new(Mutex::new(())),
            });
        }
    }
    sources
}

const UNKNOWN_PLUGIN_VERSION: &str = "unknown";
/// The plugin ID of a connector that has no plugin instance, since IDs start at 1.
const NO_PLUGIN_ID: u32 = 0;

/// The sinks that the startup skips because they are disabled, stopped and without a plugin, so
/// that the API shows them and their configurations.
fn map_disabled_sinks(
    sinks_config: &HashMap<String, SinkConfig>,
) -> impl Iterator<Item = SinkDetails> {
    sinks_config
        .iter()
        .filter(|(_, config)| !config.enabled)
        .map(|(key, config)| {
            SinkDetails::new(
                SinkInfo {
                    id: NO_PLUGIN_ID,
                    key: key.clone(),
                    name: config.name.clone(),
                    path: config.path.clone(),
                    version: UNKNOWN_PLUGIN_VERSION.to_owned(),
                    enabled: false,
                    status: ConnectorStatus::Stopped,
                    last_error: None,
                    plugin_config_format: config.plugin_config_format,
                },
                config.clone(),
                None,
            )
        })
}

/// The sources that the startup skips because they are disabled, like [`map_disabled_sinks`].
fn map_disabled_sources(
    sources_config: &HashMap<String, SourceConfig>,
) -> impl Iterator<Item = SourceDetails> {
    sources_config
        .iter()
        .filter(|(_, config)| !config.enabled)
        .map(|(key, config)| SourceDetails {
            info: SourceInfo {
                id: NO_PLUGIN_ID,
                key: key.clone(),
                name: config.name.clone(),
                path: config.path.clone(),
                version: UNKNOWN_PLUGIN_VERSION.to_owned(),
                enabled: false,
                status: ConnectorStatus::Stopped,
                last_error: None,
                plugin_config_format: config.plugin_config_format,
            },
            config: config.clone(),
            handler_tasks: vec![],
            container: None,
            instance: None,
            restart_guard: Arc::new(Mutex::new(())),
        })
}

fn map_failed_sinks(
    sinks_config: &HashMap<String, SinkConfig>,
    failed: &[FailedPlugin],
) -> Vec<SinkDetails> {
    let mut sinks = Vec::with_capacity(failed.len());
    for plugin in failed {
        let Some(config) = sinks_config.get(&plugin.key) else {
            error!("Missing sink config for failed plugin: {}", plugin.key);
            continue;
        };
        sinks.push(SinkDetails::new(
            SinkInfo {
                id: plugin.id,
                key: plugin.key.clone(),
                name: plugin.name.clone(),
                path: plugin.path.clone(),
                version: UNKNOWN_PLUGIN_VERSION.to_owned(),
                enabled: plugin.enabled,
                status: ConnectorStatus::Error,
                last_error: Some(ConnectorError::new(&plugin.error)),
                plugin_config_format: plugin.config_format,
            },
            config.clone(),
            None,
        ));
    }
    sinks
}

fn map_failed_sources(
    sources_config: &HashMap<String, SourceConfig>,
    failed: &[FailedPlugin],
) -> Vec<SourceDetails> {
    let mut sources = Vec::with_capacity(failed.len());
    for plugin in failed {
        let Some(config) = sources_config.get(&plugin.key) else {
            error!("Missing source config for failed plugin: {}", plugin.key);
            continue;
        };
        sources.push(SourceDetails {
            info: SourceInfo {
                id: plugin.id,
                key: plugin.key.clone(),
                name: plugin.name.clone(),
                path: plugin.path.clone(),
                version: UNKNOWN_PLUGIN_VERSION.to_owned(),
                enabled: plugin.enabled,
                status: ConnectorStatus::Error,
                last_error: Some(ConnectorError::new(&plugin.error)),
                plugin_config_format: plugin.config_format,
            },
            config: config.clone(),
            handler_tasks: vec![],
            container: None,
            instance: None,
            restart_guard: Arc::new(Mutex::new(())),
        });
    }
    sources
}

#[cfg(test)]
pub mod test_support {
    use super::{
        IggyClients, IggyTimestamp, Metrics, RuntimeContext, SecretString, SinkDetails,
        SinkManager, SourceDetails, SourceManager, watch,
    };
    use crate::configs::connectors::create_connectors_config_provider;
    use crate::configs::runtime::{ConnectorsConfig, IggyConfig, LocalConnectorsConfig};
    use crate::state::FileStateFactory;
    use iggy::prelude::IggyClient;
    use std::path::Path;
    use std::sync::Arc;

    /// A context whose configuration provider reads `config_dir` and whose clients reach no
    /// server, for tests of the connector lifecycle.
    pub async fn test_context(
        sinks: Vec<SinkDetails>,
        sources: Vec<SourceDetails>,
        config_dir: &Path,
    ) -> Arc<RuntimeContext> {
        let config_dir = config_dir.display().to_string();
        let config_provider =
            create_connectors_config_provider(&ConnectorsConfig::Local(LocalConnectorsConfig {
                config_dir: config_dir.clone(),
            }))
            .await
            .expect("the configuration directory should load");
        Arc::new(RuntimeContext {
            sinks: SinkManager::new(sinks),
            sources: SourceManager::new(sources),
            api_key: SecretString::from(String::new()),
            config_provider: Arc::from(config_provider),
            metrics: Arc::new(Metrics::init()),
            start_time: IggyTimestamp::now(),
            iggy_clients: Arc::new(IggyClients {
                producer: IggyClient::default(),
                config: IggyConfig::default(),
            }),
            state_factory: Arc::new(FileStateFactory::new(config_dir)),
            shutting_down: watch::Sender::new(false),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn given_disabled_connector_with_colliding_inner_key_when_mapped_should_use_outer_map_key()
     {
        let mut sinks_config = HashMap::new();
        let _: Option<_> = sinks_config.insert(
            "live".to_owned(),
            SinkConfig {
                key: "live".to_owned(),
                enabled: true,
                name: "Live Sink".to_owned(),
                ..Default::default()
            },
        );
        let _: Option<_> = sinks_config.insert(
            "disabled_alias".to_owned(),
            SinkConfig {
                key: "live".to_owned(),
                enabled: false,
                name: "Disabled Sink".to_owned(),
                ..Default::default()
            },
        );

        let mut sources_config = HashMap::new();
        let _: Option<_> = sources_config.insert(
            "live".to_owned(),
            SourceConfig {
                key: "live".to_owned(),
                enabled: true,
                name: "Live Source".to_owned(),
                ..Default::default()
            },
        );
        let _: Option<_> = sources_config.insert(
            "disabled_alias".to_owned(),
            SourceConfig {
                key: "live".to_owned(),
                enabled: false,
                name: "Disabled Source".to_owned(),
                ..Default::default()
            },
        );

        let mut sink_details = vec![SinkDetails::new(
            SinkInfo {
                id: 7,
                key: "live".to_owned(),
                name: "Live Sink".to_owned(),
                path: "/live".to_owned(),
                version: "1.0.0".to_owned(),
                enabled: true,
                status: ConnectorStatus::Starting,
                last_error: None,
                plugin_config_format: None,
            },
            sinks_config["live"].clone(),
            None,
        )];
        sink_details.extend(map_disabled_sinks(&sinks_config));
        let sink_manager = SinkManager::new(sink_details);

        let live_sink = sink_manager
            .get("live")
            .expect("live sink must remain registered");
        assert_eq!(live_sink.lock().await.info.id, 7);
        assert!(live_sink.lock().await.info.enabled);
        let disabled_sink = sink_manager
            .get("disabled_alias")
            .expect("disabled sink must use its outer map key");
        assert_eq!(disabled_sink.lock().await.info.id, NO_PLUGIN_ID);
        assert!(!disabled_sink.lock().await.info.enabled);

        let mut source_details = vec![SourceDetails {
            info: SourceInfo {
                id: 9,
                key: "live".to_owned(),
                name: "Live Source".to_owned(),
                path: "/live".to_owned(),
                version: "1.0.0".to_owned(),
                enabled: true,
                status: ConnectorStatus::Starting,
                last_error: None,
                plugin_config_format: None,
            },
            config: sources_config["live"].clone(),
            handler_tasks: vec![],
            container: None,
            instance: None,
            restart_guard: Arc::new(Mutex::new(())),
        }];
        source_details.extend(map_disabled_sources(&sources_config));
        let source_manager = SourceManager::new(source_details);

        let live_source = source_manager
            .get("live")
            .expect("live source must remain registered");
        assert_eq!(live_source.lock().await.info.id, 9);
        assert!(live_source.lock().await.info.enabled);
        let disabled_source = source_manager
            .get("disabled_alias")
            .expect("disabled source must use its outer map key");
        assert_eq!(disabled_source.lock().await.info.id, NO_PLUGIN_ID);
        assert!(!disabled_source.lock().await.info.enabled);
    }
}
