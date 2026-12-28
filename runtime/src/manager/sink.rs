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

use crate::PLUGIN_ID;
use crate::SinkApi;
use crate::configs::connectors::{ConfigFormat, ConnectorsConfigProvider, SinkConfig};
use crate::context::RuntimeContext;
use crate::error::RuntimeError;
use crate::metrics::Metrics;
use crate::plugin_instance::PluginInstanceGuard;
use crate::sink::{self, ConsumeTask, SinkSettings};
use dashmap::DashMap;
use dlopen2::wrapper::Container;
use futures::future::join_all;
use iggy::prelude::IggyClient;
use iggy_common::{BINARY_OPERATION_TIMEOUT, IggyDuration, PollOptions};
use iggy_connector_sdk::api::{ConnectorError, ConnectorStatus};
use std::collections::HashMap;
use std::fmt;
use std::pin::pin;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{Mutex, watch};
use tokio::task::{JoinHandle, spawn_blocking};
use tracing::{error, info, warn};

#[derive(Debug)]
pub struct SinkManager {
    sinks: DashMap<String, Arc<Mutex<SinkDetails>>>,
}

impl SinkManager {
    pub fn new(sinks: Vec<SinkDetails>) -> Self {
        Self {
            sinks: DashMap::from_iter(
                sinks
                    .into_iter()
                    .map(|sink| (sink.info.key.clone(), Arc::new(Mutex::new(sink))))
                    .collect::<HashMap<_, _>>(),
            ),
        }
    }

    pub fn get(&self, key: &str) -> Option<Arc<Mutex<SinkDetails>>> {
        self.sinks.get(key).map(|entry| entry.value().clone())
    }

    pub async fn get_config(&self, key: &str) -> Option<SinkConfig> {
        if let Some(sink) = self.sinks.get(key).map(|entry| entry.value().clone()) {
            let sink = sink.lock().await;
            Some(sink.config.clone())
        } else {
            None
        }
    }

    pub async fn get_all(&self) -> Vec<SinkInfo> {
        let sinks = &self.sinks;
        let mut results = Vec::with_capacity(sinks.len());
        for sink in sinks.iter().map(|entry| entry.value().clone()) {
            let sink = sink.lock().await;
            results.push(sink.info.clone());
        }
        results
    }

    /// Records an error that a consume task of the plugin instance `plugin_id` reports. A stop
    /// collects the errors of the tasks that it ends itself, so the report of a sink that is
    /// stopping or stopped changes nothing, and neither does one of an instance that a restart
    /// replaced.
    pub async fn set_error(
        &self,
        key: &str,
        plugin_id: u32,
        error_message: &str,
        metrics: Option<&Arc<Metrics>>,
    ) {
        let Some(sink) = self.get(key) else {
            return;
        };
        let mut sink = sink.lock().await;
        if sink.info.id != plugin_id
            || matches!(
                sink.info.status,
                ConnectorStatus::Stopping | ConnectorStatus::Stopped
            )
        {
            return;
        }
        sink.record_error(error_message, metrics.map(Arc::as_ref));
    }

    pub async fn stop_connector_with_guard(
        &self,
        key: &str,
        metrics: &Arc<Metrics>,
    ) -> Result<(), RuntimeError> {
        let guard = {
            let details = self
                .sinks
                .get(key)
                .map(|e| e.value().clone())
                .ok_or_else(|| RuntimeError::SinkNotFound(key.to_string()))?;
            let details = details.lock().await;
            details.restart_guard.clone()
        };
        let _lock = guard.lock().await;
        self.stop_connector(key, metrics).await
    }

    /// Stops the consume tasks of the sink, waits until each one has ended and then closes its
    /// plugin instance. A failure of a task to shut down its consumer stays the error of the
    /// sink and is returned.
    pub async fn stop_connector(
        &self,
        key: &str,
        metrics: &Arc<Metrics>,
    ) -> Result<(), RuntimeError> {
        let details = self
            .get(key)
            .ok_or_else(|| RuntimeError::SinkNotFound(key.to_string()))?;

        let (shutdown_tx, task_handles, budget) = {
            let mut details = details.lock().await;
            if details.info.status == ConnectorStatus::Running {
                metrics.decrement_sinks_running();
            }
            details.info.status = ConnectorStatus::Stopping;
            (
                details.shutdown_tx.take(),
                std::mem::take(&mut details.task_handles),
                close_budget(&details.config),
            )
        };

        let (finished, running): (Vec<_>, Vec<_>) =
            task_handles.into_iter().partition(JoinHandle::is_finished);
        for handle in finished {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => warn!(
                    "Sink connector: {key} had a consume task that ended with an error before this stop: {error}"
                ),
                Err(error) => warn!(
                    "Sink connector: {key} had a consume task that ended abnormally before this stop: {error}"
                ),
            }
        }
        if let Some(tx) = shutdown_tx {
            let _shutdown = tx.send(());
        }
        let failures = drain_consume_tasks(key, running, budget).await;

        // Take `instance` only after the drain completes so dropping this future
        // mid-drain (e.g. an HTTP client disconnect during restart) leaves the
        // open plugin ID tracked for a later stop.
        let (instance, container) = {
            let mut details = details.lock().await;
            (details.instance.take(), details.container.clone())
        };

        if let (Some(plugin_id), Some(container)) = (instance, container) {
            close_instance(container, plugin_id, key).await;
        }

        let mut failures = failures.into_iter();
        let Some(first) = failures.next() else {
            details.lock().await.record_stopped();
            return Ok(());
        };
        let message = failures.fold(first.to_string(), |message, failure| {
            format!("{message} {failure}")
        });
        error!("Sink connector: {key} stopped with an error. {message}");
        details.lock().await.record_error(&message, None);
        Err(first)
    }

    pub async fn start_connector(
        &self,
        key: &str,
        config: &SinkConfig,
        settings: SinkSettings,
        metrics: &Arc<Metrics>,
        context: &Arc<RuntimeContext>,
    ) -> Result<(), RuntimeError> {
        let details = self
            .sinks
            .get(key)
            .map(|e| e.value().clone())
            .ok_or_else(|| RuntimeError::SinkNotFound(key.to_string()))?;

        let container = {
            let details = details.lock().await;
            details
                .container
                .clone()
                .ok_or_else(|| RuntimeError::PluginNotLoaded(key.to_owned()))?
        };

        let plugin_id = PLUGIN_ID.fetch_add(1, Ordering::SeqCst);

        // Connected before the plugin starts, so a refused connection leaves no
        // plugin instance behind.
        let client = connect_sink_client_until_shutdown(context).await?;
        if context.is_shutting_down() {
            sink::release_sink_client(client, plugin_id).await;
            return Err(RuntimeError::ShuttingDown);
        }
        if let Err(error) = sink::open_sink(
            container.clone(),
            config.plugin_config.clone().unwrap_or_default(),
            config.delivery.guarantee,
            plugin_id,
        )
        .await
        {
            sink::release_sink_client(client, plugin_id).await;
            return Err(error);
        }
        info!("Sink connector with ID: {plugin_id} for plugin: {key} initialized successfully.");
        // Armed from here until the id is recorded below. `PluginInstanceGuard`
        // carries why that window strands the instance.
        let instance_guard = PluginInstanceGuard::for_sink(container.clone(), plugin_id, key);

        let delivery = match sink::enable_delivery(
            container.clone(),
            plugin_id,
            key,
            &config.delivery,
        )
        .await
        {
            Ok(delivery) => delivery,
            Err(error) => {
                sink::release_sink_client(client, plugin_id).await;
                instance_guard.close().await;
                return Err(error);
            }
        };

        let consumers = tokio::select! {
            biased;
            () = context.shutdown_requested() => {
                sink::release_sink_client(client, plugin_id).await;
                instance_guard.close().await;
                return Err(RuntimeError::ShuttingDown);
            }
            consumers = sink::setup_sink_consumers(key, config, settings, &client) => match consumers {
                Ok(consumers) => consumers,
                Err(error) => {
                    sink::release_sink_client(client, plugin_id).await;
                    instance_guard.close().await;
                    return Err(error);
                }
            },
        };
        if context.is_shutting_down() {
            sink::release_sink_client(client, plugin_id).await;
            instance_guard.close().await;
            return Err(RuntimeError::ShuttingDown);
        }

        let callback = container.iggy_sink_consume;
        // Locked before the spawn, so no await sits between starting the tasks
        // and recording the id: a cancellation there would leave the tasks
        // consuming into an instance the guard has just closed.
        {
            let mut details = details.lock().await;
            let (shutdown_tx, task_handles) = sink::spawn_consume_tasks(
                plugin_id,
                key,
                consumers,
                client,
                callback,
                delivery,
                config.verbose,
                config.benchmark,
                metrics,
                context,
            );
            details.info.name.clone_from(&config.name);
            details.info.plugin_config_format = config.plugin_config_format;
            details.config = config.clone();
            details.info.enabled = true;
            details.record_running(plugin_id, shutdown_tx, task_handles, metrics);
        }
        // `details.instance` now names this instance, so a later stop reaches it.
        instance_guard.disarm();

        Ok(())
    }

    /// Records the configuration of a connector that a restart leaves stopped, because the
    /// configuration disables it.
    async fn keep_disabled(&self, key: &str, config: SinkConfig) {
        if let Some(details) = self.get(key) {
            let mut details = details.lock().await;
            details.info.name.clone_from(&config.name);
            details.info.plugin_config_format = config.plugin_config_format;
            details.config = config;
            details.info.enabled = false;
        }
    }

    /// Restarts the sink with its newest configuration. The configuration is read and checked
    /// before the running instance stops, so one that cannot start leaves that instance running.
    /// A start that fails after the stop leaves the sink in Error with the reason.
    pub async fn restart_connector(
        &self,
        key: &str,
        config_provider: &dyn ConnectorsConfigProvider,
        metrics: &Arc<Metrics>,
        context: &Arc<RuntimeContext>,
    ) -> Result<(), RuntimeError> {
        let details = self
            .get(key)
            .ok_or_else(|| RuntimeError::SinkNotFound(key.to_string()))?;
        let guard = details.lock().await.restart_guard.clone();
        let Ok(_lock) = guard.try_lock() else {
            if context.is_shutting_down() {
                return Err(RuntimeError::ShuttingDown);
            }
            return Err(RuntimeError::RestartInProgress(key.to_owned()));
        };
        // The shutdown takes this guard for each connector that it stops, so a restart that
        // holds the guard and finds no shutdown yet starts its instance before that stop.
        if context.is_shutting_down() {
            return Err(RuntimeError::ShuttingDown);
        }

        // Resolved before the stop, so a failed lookup leaves the connector running.
        let config = tokio::select! {
            biased;
            () = context.shutdown_requested() => return Err(RuntimeError::ShuttingDown),
            config = config_provider.get_sink_config(key, None) => config?
                .ok_or_else(|| RuntimeError::SinkNotFound(key.to_string()))?,
        };
        let settings = if config.enabled {
            let settings = tokio::select! {
                biased;
                () = context.shutdown_requested() => return Err(RuntimeError::ShuttingDown),
                settings = sink::check_sink_settings(
                    key,
                    &config.streams,
                    config.transforms.as_ref(),
                    &config.delivery,
                ) => settings?,
            };
            // Without a plugin there is nothing to stop, and the status keeps the reason.
            if details.lock().await.container.is_none() {
                return Err(RuntimeError::PluginNotLoaded(key.to_owned()));
            }
            Some(settings)
        } else {
            None
        };

        info!("Restarting sink connector: {key}");
        let stop_result = self.stop_connector(key, metrics).await;
        let Some(settings) = settings else {
            self.keep_disabled(key, config).await;
            stop_result?;
            info!("Sink connector: {key} is disabled in its configuration, so it stays stopped.");
            return Ok(());
        };
        stop_result?;
        if context.is_shutting_down() {
            return Err(RuntimeError::ShuttingDown);
        }

        if let Err(error) = self
            .start_connector(key, &config, settings, metrics, context)
            .await
        {
            if matches!(error, RuntimeError::ShuttingDown) {
                return Err(error);
            }
            let reason = error.to_string();
            error!("Failed to restart sink connector: {key}. {reason}");
            details.lock().await.record_error(&reason, Some(metrics));
            return Err(RuntimeError::ConnectorStartFailed {
                key: key.to_owned(),
                reason,
            });
        }
        info!("Sink connector: {key} restarted successfully.");
        Ok(())
    }
}

/// Waits until every consume task of a sink has ended and returns the errors that they
/// returned. A task ends only after the plugin call that it is in returns, which the runtime
/// cannot interrupt, so the wait has no limit: a plugin closed before would get the batch that
/// the task still holds refused, and an exit before would end the task before its consumer
/// moves the offsets back. Each `budget` that passes is logged.
async fn drain_consume_tasks(
    key: &str,
    task_handles: Vec<ConsumeTask>,
    budget: Duration,
) -> Vec<RuntimeError> {
    let mut drained = pin!(join_all(task_handles));
    let mut waited = Duration::ZERO;
    let ended = loop {
        if let Ok(ended) = tokio::time::timeout(budget, &mut drained).await {
            break ended;
        }
        waited = waited.saturating_add(budget);
        warn!(
            "Sink connector: {key} still waits for its consume tasks after {waited:?}. A plugin call or a consumer shutdown has not returned yet, and the plugin closes once they end."
        );
    };
    ended
        .into_iter()
        .filter_map(|ended| match ended {
            Ok(result) => result.err(),
            Err(error) => Some(RuntimeError::SinkStopFailed {
                key: key.to_owned(),
                reason: error.to_string(),
            }),
        })
        .collect()
}

/// Closes the plugin instance `plugin_id` on the blocking pool, because the SDK runs the
/// plugin's `close` to its end under `block_on`. The closure carries the container, which keeps
/// the library mapped until the call returns.
async fn close_instance(container: Arc<Container<SinkApi>>, plugin_id: u32, key: &str) {
    info!("Closing sink connector with ID: {plugin_id} for plugin: {key}");
    match spawn_blocking(move || (container.iggy_sink_close)(plugin_id)).await {
        Ok(0) => info!("Closed sink connector with ID: {plugin_id} for plugin: {key}"),
        Ok(close_result) => warn!(
            "Sink connector with ID: {plugin_id} for plugin: {key} did not close cleanly, iggy_sink_close returned {close_result}"
        ),
        Err(error) => warn!(
            "The close of sink connector with ID: {plugin_id} for plugin: {key} did not run to completion: {error}"
        ),
    }
}

#[derive(Debug, Clone)]
pub struct SinkInfo {
    pub id: u32,
    pub key: String,
    pub name: String,
    pub path: String,
    pub version: String,
    pub enabled: bool,
    pub status: ConnectorStatus,
    pub last_error: Option<ConnectorError>,
    pub plugin_config_format: Option<ConfigFormat>,
}

pub struct SinkDetails {
    pub info: SinkInfo,
    pub config: SinkConfig,
    pub shutdown_tx: Option<watch::Sender<()>>,
    pub task_handles: Vec<ConsumeTask>,
    pub container: Option<Arc<Container<SinkApi>>>,
    /// The plugin instance that is open, which a stop takes and closes. `None` once it is
    /// closed, and for a sink whose plugin never opened or whose setup closed it again.
    pub instance: Option<u32>,
    pub restart_guard: Arc<Mutex<()>>,
}

impl SinkDetails {
    /// The details of a sink without consume tasks or a plugin library yet.
    pub fn new(info: SinkInfo, config: SinkConfig, instance: Option<u32>) -> Self {
        Self {
            info,
            config,
            shutdown_tx: None,
            task_handles: Vec::new(),
            container: None,
            instance,
            restart_guard: Arc::new(Mutex::new(())),
        }
    }

    /// Records the consume tasks of the instance `plugin_id` and marks the sink as Running.
    ///
    /// Call it under the lock that was taken before the tasks started. A task that fails at
    /// once then records its error after this, where it stays, and not before it.
    pub fn record_running(
        &mut self,
        plugin_id: u32,
        shutdown_tx: watch::Sender<()>,
        task_handles: Vec<ConsumeTask>,
        metrics: &Metrics,
    ) {
        if self.info.status != ConnectorStatus::Running {
            metrics.increment_sinks_running();
        }
        self.info.id = plugin_id;
        self.info.status = ConnectorStatus::Running;
        self.info.last_error = None;
        self.instance = Some(plugin_id);
        self.shutdown_tx = Some(shutdown_tx);
        self.task_handles = task_handles;
    }

    fn record_stopped(&mut self) {
        self.info.status = ConnectorStatus::Stopped;
        self.info.last_error = None;
    }

    fn record_error(&mut self, message: &str, metrics: Option<&Metrics>) {
        if self.info.status == ConnectorStatus::Running
            && let Some(metrics) = metrics
        {
            metrics.decrement_sinks_running();
        }
        self.info.status = ConnectorStatus::Error;
        self.info.last_error = Some(ConnectorError::new(message));
    }
}

impl fmt::Debug for SinkDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SinkDetails")
            .field("info", &self.info)
            .field("config", &self.config)
            .field("container", &self.container.as_ref().map(|_| "..."))
            .field("instance", &self.instance)
            .finish_non_exhaustive()
    }
}

/// Connects a sink client while bounding the connect and racing against runtime shutdown,
/// so an unreachable server cannot block shutdown on `restart_guard`.
async fn connect_sink_client_until_shutdown(
    context: &RuntimeContext,
) -> Result<Arc<IggyClient>, RuntimeError> {
    context
        .iggy_clients
        .connect_sink_client(context.shutdown_requested())
        .await
}

/// The time after which a stop logs that it still waits for the consumers of `config`: a
/// committing read, which the close cancels but a server that stopped answering ends only at
/// its deadline, then the rewind of the offsets and the leave of the group, each within one
/// operation timeout. A stream without `max_wait` waits one second.
fn close_budget(config: &SinkConfig) -> Duration {
    let read = config
        .streams
        .iter()
        .map(|stream| {
            stream
                .max_wait
                .as_deref()
                .and_then(|max_wait| IggyDuration::from_str(max_wait).ok())
                .unwrap_or(IggyDuration::ONE_SECOND)
        })
        .map(|max_wait| PollOptions::wait(max_wait).request_timeout().get_duration())
        .max()
        .unwrap_or_default();
    read.saturating_add(BINARY_OPERATION_TIMEOUT.saturating_mul(2))
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use super::*;
    use crate::configs::connectors::local_provider::LocalConnectorsConfigProvider;
    use crate::configs::connectors::{
        ConnectorKey, CreateSinkConfig, SinkConfig, StreamConsumerConfig, TransformsConfig,
    };
    use crate::configs::runtime::ConnectorsRuntimeConfig;
    use crate::context::test_support::test_context;
    use crate::manager::block_in_place_if_multi_thread;
    use crate::manager::test_support::UnreachableConfigProvider;
    use crate::state::StateStorageFactory;
    use crate::stream::IggyClients;
    use iggy::prelude::IggyError;
    use iggy_connector_sdk::Schema;
    use iggy_connector_sdk::transforms::TransformType;
    use std::sync::atomic::AtomicBool;
    use tempfile::TempDir;

    fn create_test_sink_info(key: &str, id: u32) -> SinkInfo {
        SinkInfo {
            id,
            key: key.to_string(),
            name: format!("{key} sink"),
            path: format!("/path/to/{key}"),
            version: "1.0.0".to_string(),
            enabled: true,
            status: ConnectorStatus::Running,
            last_error: None,
            plugin_config_format: None,
        }
    }

    fn create_test_sink_details(key: &str, id: u32) -> SinkDetails {
        SinkDetails::new(
            create_test_sink_info(key, id),
            SinkConfig {
                key: key.to_string(),
                enabled: true,
                version: 1,
                name: format!("{key} sink"),
                path: format!("/path/to/{key}"),
                ..Default::default()
            },
            Some(id),
        )
    }

    /// A consume task that ends once the stop signals it, after `close` more.
    fn consume_task(mut shutdown_rx: watch::Receiver<()>, close: Duration) -> ConsumeTask {
        tokio::spawn(async move {
            let _ = shutdown_rx.changed().await;
            tokio::time::sleep(close).await;
            Ok(())
        })
    }

    /// A running sink with one consume task that ends `close` after the stop signals it.
    fn running_sink(key: &str, id: u32, close: Duration) -> SinkDetails {
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let mut details = create_test_sink_details(key, id);
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![consume_task(shutdown_rx, close)];
        details
    }

    /// Writes `config` for the sink `key` as its next version to the configuration directory of
    /// `context`.
    async fn publish_config(context: &RuntimeContext, key: &str, config: CreateSinkConfig) {
        let key = ConnectorKey::from_str(key).expect("a valid connector key");
        let _: SinkConfig = context
            .config_provider
            .create_sink_config(&key, config)
            .await
            .expect("the configuration should be written");
    }

    fn sink_config(enabled: bool, stream: StreamConsumerConfig) -> CreateSinkConfig {
        CreateSinkConfig {
            enabled,
            name: "test sink".to_owned(),
            path: "/path/to/test".to_owned(),
            streams: vec![stream],
            ..Default::default()
        }
    }

    fn stream(topics: &[&str]) -> StreamConsumerConfig {
        StreamConsumerConfig {
            stream: "test_stream".to_owned(),
            topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn should_create_manager_with_sinks() {
        let manager = SinkManager::new(vec![
            create_test_sink_details("es", 1),
            create_test_sink_details("pg", 2),
        ]);

        let all = manager.get_all().await;
        assert_eq!(all.len(), 2);
    }

    #[tokio::test]
    async fn should_get_existing_sink() {
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);

        let sink = manager.get("es");
        assert!(sink.is_some());
        let binding = sink.unwrap();
        let details = binding.lock().await;
        assert_eq!(details.info.key, "es");
        assert_eq!(details.info.id, 1);
    }

    #[tokio::test]
    async fn should_return_none_for_unknown_key() {
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);

        assert!(manager.get("nonexistent").is_none());
    }

    #[tokio::test]
    async fn should_get_config() {
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);

        let config = manager.get_config("es").await;
        assert!(config.is_some());
        assert_eq!(config.unwrap().key, "es");
    }

    #[tokio::test]
    async fn should_return_none_config_for_unknown_key() {
        let manager = SinkManager::new(vec![]);

        assert!(manager.get_config("nonexistent").await.is_none());
    }

    #[tokio::test]
    async fn should_get_all_sinks() {
        let manager = SinkManager::new(vec![
            create_test_sink_details("es", 1),
            create_test_sink_details("pg", 2),
            create_test_sink_details("stdout", 3),
        ]);

        let all = manager.get_all().await;
        assert_eq!(all.len(), 3);
        let keys: Vec<String> = all.iter().map(|s| s.key.clone()).collect();
        assert!(keys.contains(&"es".to_string()));
        assert!(keys.contains(&"pg".to_string()));
        assert!(keys.contains(&"stdout".to_string()));
    }

    #[tokio::test]
    async fn should_increment_metrics_when_transitioning_to_running() {
        let metrics = Metrics::init();
        let mut details = create_test_sink_details("es", 1);
        details.info.status = ConnectorStatus::Stopped;

        details.record_running(2, watch::channel(()).0, vec![], &metrics);
        details.record_running(2, watch::channel(()).0, vec![], &metrics);

        assert_eq!(metrics.get_sinks_running(), 1);
    }

    #[tokio::test]
    async fn should_clear_error_when_status_becomes_running() {
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);
        manager.set_error("es", 1, "some error", None).await;

        let sink = manager.get("es").unwrap();
        let mut details = sink.lock().await;
        details.record_running(2, watch::channel(()).0, vec![], &Metrics::init());
        assert_eq!(details.info.status, ConnectorStatus::Running);
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn should_set_error_status_and_message() {
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);

        manager.set_error("es", 1, "connection failed", None).await;

        let sink = manager.get("es").unwrap();
        let details = sink.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Error);
        assert!(details.info.last_error.is_some());
    }

    #[tokio::test]
    async fn stop_should_return_not_found_for_unknown_key() {
        let metrics = Arc::new(Metrics::init());
        let manager = SinkManager::new(vec![]);

        let result = manager.stop_connector("nonexistent", &metrics).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, RuntimeError::SinkNotFound(_)));
    }

    #[tokio::test]
    async fn stop_should_send_shutdown_signal_and_update_status() {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sinks_running();
        let manager = SinkManager::new(vec![running_sink("es", 1, Duration::ZERO)]);

        let result = manager.stop_connector("es", &metrics).await;
        assert!(result.is_ok());

        let sink = manager.get("es").unwrap();
        let details = sink.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Stopped);
        assert!(details.shutdown_tx.is_none());
        assert!(details.task_handles.is_empty());
    }

    /// A consumer close can wait for a committing read and then store its offset and leave its
    /// group, which takes longer than a fixed few seconds.
    #[tokio::test]
    async fn given_a_consumer_close_longer_than_a_few_seconds_when_stopping_should_wait_for_it() {
        const CLOSE: Duration = Duration::from_secs(6);
        let metrics = Arc::new(Metrics::init());
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let closed = Arc::new(AtomicBool::new(false));
        let handle = tokio::spawn({
            let closed = Arc::clone(&closed);
            async move {
                let _ = shutdown_rx.changed().await;
                tokio::time::sleep(CLOSE).await;
                closed.store(true, Ordering::SeqCst);
                Ok(())
            }
        });
        let mut details = create_test_sink_details("es", 1);
        details.config.streams = vec![StreamConsumerConfig {
            max_wait: Some("10s".to_owned()),
            ..Default::default()
        }];
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![handle];
        let manager = SinkManager::new(vec![details]);

        manager.stop_connector("es", &metrics).await.unwrap();

        assert!(
            closed.load(Ordering::SeqCst),
            "the stop waits for the close of its consumer"
        );
    }

    #[tokio::test]
    async fn stop_should_work_without_container() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_sink_details("es", 1);
        details.container = None;
        details.info.status = ConnectorStatus::Stopped;
        let manager = SinkManager::new(vec![details]);

        let result = manager.stop_connector("es", &metrics).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn stop_should_decrement_metrics_from_running() {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sinks_running();
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);

        manager.stop_connector("es", &metrics).await.unwrap();

        assert_eq!(metrics.get_sinks_running(), 0);
    }

    #[tokio::test]
    async fn stop_should_clear_last_error() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_sink_details("es", 1);
        details.info.status = ConnectorStatus::Error;
        details.info.last_error = Some(ConnectorError::new("previous error"));
        let manager = SinkManager::new(vec![details]);

        manager.stop_connector("es", &metrics).await.unwrap();

        let sink = manager.get("es").unwrap();
        let details = sink.lock().await;
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn stop_should_not_decrement_metrics_from_non_running() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_sink_details("es", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SinkManager::new(vec![details]);

        manager.stop_connector("es", &metrics).await.unwrap();

        assert_eq!(metrics.get_sinks_running(), 0);
    }

    #[tokio::test]
    async fn set_error_should_be_noop_for_unknown_key() {
        let manager = SinkManager::new(vec![]);

        manager
            .set_error("nonexistent", 1, "some error", None)
            .await;
    }

    #[tokio::test]
    async fn given_sink_that_fails_at_once_when_startup_marks_it_running_should_keep_the_error() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_sink_details("failing", 1);
        details.info.status = ConnectorStatus::Starting;
        let manager = Arc::new(SinkManager::new(vec![details]));
        let details = manager.get("failing").expect("the sink should exist");

        {
            let mut details = details.lock().await;
            let (shutdown_tx, _) = watch::channel(());
            let failing_manager = manager.clone();
            let failing_metrics = metrics.clone();
            // Fails on its first batch, as a sink does that cannot decode the first message.
            let task = tokio::spawn(async move {
                failing_manager
                    .set_error(
                        "failing",
                        2,
                        "cannot decode the first message",
                        Some(&failing_metrics),
                    )
                    .await;
                Ok(())
            });
            tokio::task::yield_now().await;
            details.record_running(2, shutdown_tx, vec![task], &metrics);
        }
        let task = details
            .lock()
            .await
            .task_handles
            .pop()
            .expect("the task should be recorded");
        task.await
            .expect("the task should end")
            .expect("the task should succeed");

        let info = manager.get_all().await.remove(0);
        assert_eq!(info.status, ConnectorStatus::Error);
        assert!(info.last_error.is_some(), "the error must stay visible");
        assert_eq!(metrics.get_sinks_running(), 0);
    }

    #[tokio::test]
    async fn given_running_connector_when_error_repeats_should_decrement_once() {
        const FAILED_KEY: &str = "failed";
        let metrics = Arc::new(Metrics::init());
        let manager = SinkManager::new(vec![
            create_test_sink_details(FAILED_KEY, 1),
            create_test_sink_details("healthy", 2),
        ]);
        metrics.increment_sinks_running();
        metrics.increment_sinks_running();

        manager
            .set_error(FAILED_KEY, 1, "first error", Some(&metrics))
            .await;
        assert_eq!(
            metrics.get_sinks_running(),
            1,
            "the healthy connector remains running"
        );

        manager
            .set_error(FAILED_KEY, 1, "repeated error", Some(&metrics))
            .await;
        assert_eq!(
            metrics.get_sinks_running(),
            1,
            "repeated errors must not decrement twice"
        );

        manager
            .stop_connector(FAILED_KEY, &metrics)
            .await
            .expect("failed connector should stop");
        assert_eq!(
            metrics.get_sinks_running(),
            1,
            "stopping an errored connector must not decrement again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_consume_task_that_outlasts_the_close_budget_when_stopping_should_wait_for_it()
    {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_sink_details("es", 1);
        let budget = close_budget(&details.config);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let ended = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let ended = Arc::clone(&ended);
            async move {
                let _ = shutdown_rx.changed().await;
                // A plugin call to a slow destination that runs past the budget.
                tokio::time::sleep(budget.saturating_mul(2)).await;
                ended.store(true, Ordering::SeqCst);
                Ok(())
            }
        });
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![task];
        let manager = SinkManager::new(vec![details]);

        manager.stop_connector("es", &metrics).await.unwrap();

        assert!(
            ended.load(Ordering::SeqCst),
            "the stop should return only after the consume task ended, so that the plugin closes after its last call"
        );
    }

    #[tokio::test]
    async fn given_a_consumer_that_fails_to_shut_down_when_stopping_should_keep_and_return_the_error()
     {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sinks_running();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let task = tokio::spawn(async move {
            let _ = shutdown_rx.changed().await;
            Err(RuntimeError::SinkConsumerShutdownFailed {
                key: "es".to_owned(),
                stream: "test_stream".to_owned(),
                topic: "test_topic".to_owned(),
                error: Box::new(IggyError::Disconnected),
            })
        });
        let mut details = create_test_sink_details("es", 1);
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![task];
        let manager = SinkManager::new(vec![details]);

        let result = manager.stop_connector("es", &metrics).await;

        let error = result.expect_err("the stop should report the failed shutdown");
        assert!(
            matches!(error, RuntimeError::SinkConsumerShutdownFailed { .. }),
            "unexpected stop error: {error:?}"
        );
        assert_eq!(error.as_code(), "sink_stop_failed");
        assert!(
            error.to_string().contains("es"),
            "the stop error should name the stopped sink, got: {error}"
        );
        let info = manager.get_all().await.remove(0);
        assert_eq!(info.status, ConnectorStatus::Error);
        let last_error = info.last_error.expect("the error should stay visible");
        assert!(
            last_error.message.contains("es")
                && last_error.message.contains("test_topic")
                && last_error.message.contains("skipped"),
            "the error should name the sink and say which messages can be skipped, got: {}",
            last_error.message
        );
        assert_eq!(metrics.get_sinks_running(), 0);
    }

    #[tokio::test]
    async fn given_a_restarted_sink_when_its_old_instance_reports_an_error_should_keep_it_running()
    {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sinks_running();
        let manager = SinkManager::new(vec![create_test_sink_details("es", 2)]);

        manager
            .set_error("es", 1, "the old instance failed", Some(&metrics))
            .await;

        let info = manager.get_all().await.remove(0);
        assert_eq!(info.status, ConnectorStatus::Running);
        assert!(info.last_error.is_none(), "got: {:?}", info.last_error);
        assert_eq!(metrics.get_sinks_running(), 1);
    }

    #[tokio::test]
    async fn given_a_stopping_sink_when_its_task_reports_an_error_should_keep_its_status() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_sink_details("es", 1);
        details.info.status = ConnectorStatus::Stopping;
        let manager = SinkManager::new(vec![details]);

        manager
            .set_error("es", 1, "a batch failed during the stop", Some(&metrics))
            .await;

        let info = manager.get_all().await.remove(0);
        assert_eq!(info.status, ConnectorStatus::Stopping);
        assert!(info.last_error.is_none(), "got: {:?}", info.last_error);
    }

    #[tokio::test]
    async fn given_a_running_sink_when_restarted_with_a_config_that_cannot_start_should_keep_it_running()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let context = test_context(
            vec![running_sink("es", 1, Duration::ZERO)],
            vec![],
            directory.path(),
        )
        .await;
        context.metrics.increment_sinks_running();
        let unsupported = StreamConsumerConfig {
            poll_interval: Some("5ms".to_owned()),
            ..stream(&["test_topic"])
        };
        let without_topics = stream(&[]);
        let twice = stream(&["test_topic", "test_topic"]);

        for refused in [unsupported, without_topics, twice] {
            publish_config(&context, "es", sink_config(true, refused)).await;
            let result = context
                .sinks
                .restart_connector(
                    "es",
                    context.config_provider.as_ref(),
                    &context.metrics,
                    &context,
                )
                .await;

            assert!(
                matches!(
                    result,
                    Err(RuntimeError::UnsupportedPollInterval(_)
                        | RuntimeError::InvalidConfiguration(_))
                ),
                "the restart should refuse the configuration, got: {result:?}"
            );
            let details = context.sinks.get("es").expect("the sink should exist");
            let details = details.lock().await;
            assert_eq!(details.info.status, ConnectorStatus::Running);
            assert_eq!(
                details.instance,
                Some(1),
                "the old instance should stay open"
            );
            assert!(
                details.task_handles.iter().all(|task| !task.is_finished()),
                "the consume task should keep running"
            );
        }
        assert_eq!(context.metrics.get_sinks_running(), 1);
    }

    #[tokio::test]
    async fn given_a_sink_whose_plugin_did_not_load_when_restarted_should_keep_its_error() {
        const LOAD_ERROR: &str = "Failed to resolve plugin path";
        let directory = TempDir::new().expect("a temporary directory");
        let mut details = create_test_sink_details("es", 1);
        details.info.status = ConnectorStatus::Error;
        details.info.last_error = Some(ConnectorError::new(LOAD_ERROR));
        details.instance = None;
        let context = test_context(vec![details], vec![], directory.path()).await;
        publish_config(&context, "es", sink_config(true, stream(&["test_topic"]))).await;

        let result = context
            .sinks
            .restart_connector(
                "es",
                context.config_provider.as_ref(),
                &context.metrics,
                &context,
            )
            .await;

        assert!(
            matches!(result, Err(RuntimeError::PluginNotLoaded(_))),
            "got: {result:?}"
        );
        let info = context.sinks.get_all().await.remove(0);
        assert_eq!(info.status, ConnectorStatus::Error);
        assert_eq!(
            info.last_error.map(|error| error.message).as_deref(),
            Some(LOAD_ERROR),
            "the restart should keep the reason that the plugin did not load"
        );
    }

    #[tokio::test]
    async fn given_a_restart_in_progress_when_restarted_again_should_refuse_it() {
        let directory = TempDir::new().expect("a temporary directory");
        let context = test_context(
            vec![running_sink("es", 1, Duration::ZERO)],
            vec![],
            directory.path(),
        )
        .await;
        let guard = context
            .sinks
            .get("es")
            .expect("the sink should exist")
            .lock()
            .await
            .restart_guard
            .clone();
        let _restarting = guard.lock().await;

        let result = context
            .sinks
            .restart_connector(
                "es",
                context.config_provider.as_ref(),
                &context.metrics,
                &context,
            )
            .await;

        assert!(
            matches!(result, Err(RuntimeError::RestartInProgress(_))),
            "a restart that does not run should not report success, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn given_a_running_sink_when_restarted_with_invalid_transforms_avro_poll_limits_or_names_should_keep_it_running()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let context = test_context(
            vec![running_sink("es", 1, Duration::ZERO)],
            vec![],
            directory.path(),
        )
        .await;
        context.metrics.increment_sinks_running();

        let broken_transform = CreateSinkConfig {
            transforms: Some(TransformsConfig {
                transforms: HashMap::from([(
                    TransformType::AddFields,
                    serde_json::json!({"enabled": "not_a_bool"}),
                )]),
            }),
            ..sink_config(true, stream(&["test_topic"]))
        };
        let invalid_configs = [
            broken_transform,
            sink_config(
                true,
                StreamConsumerConfig {
                    schema: Schema::Avro,
                    avro_schema_json: Some("{invalid avro".to_owned()),
                    ..stream(&["test_topic"])
                },
            ),
            sink_config(
                true,
                StreamConsumerConfig {
                    max_wait: Some("11m".to_owned()),
                    ..stream(&["test_topic"])
                },
            ),
            sink_config(
                true,
                StreamConsumerConfig {
                    min_count: Some(0),
                    ..stream(&["test_topic"])
                },
            ),
            sink_config(true, stream(&[""])),
            sink_config(
                true,
                StreamConsumerConfig {
                    stream: String::new(),
                    ..stream(&["test_topic"])
                },
            ),
            sink_config(
                true,
                StreamConsumerConfig {
                    consumer_group: Some(String::new()),
                    ..stream(&["test_topic"])
                },
            ),
        ];

        for invalid in invalid_configs {
            publish_config(&context, "es", invalid).await;
            let result = context
                .sinks
                .restart_connector(
                    "es",
                    context.config_provider.as_ref(),
                    &context.metrics,
                    &context,
                )
                .await;

            assert!(
                matches!(result, Err(RuntimeError::InvalidConfiguration(_))),
                "the restart should refuse the configuration before stopping, got: {result:?}"
            );
            let details = context.sinks.get("es").expect("the sink should exist");
            let details = details.lock().await;
            assert_eq!(details.info.status, ConnectorStatus::Running);
            assert_eq!(details.instance, Some(1));
            assert!(details.task_handles.iter().all(|task| !task.is_finished()));
        }
        assert_eq!(context.metrics.get_sinks_running(), 1);
    }

    #[tokio::test]
    async fn given_an_old_consumer_shutdown_failure_when_restarted_should_only_log_it_and_finish_the_restart()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let old_failure = tokio::spawn(async {
            Err(RuntimeError::SinkConsumerShutdownFailed {
                key: "es".to_owned(),
                stream: "test_stream".to_owned(),
                topic: "failed_topic".to_owned(),
                error: Box::new(IggyError::Disconnected),
            })
        });
        while !old_failure.is_finished() {
            tokio::task::yield_now().await;
        }
        let live_task = consume_task(shutdown_rx, Duration::ZERO);
        let mut details = create_test_sink_details("es", 1);
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![old_failure, live_task];
        let context = test_context(vec![details], vec![], directory.path()).await;
        context.metrics.increment_sinks_running();
        publish_config(&context, "es", sink_config(false, stream(&["test_topic"]))).await;

        let result = context
            .sinks
            .restart_connector(
                "es",
                context.config_provider.as_ref(),
                &context.metrics,
                &context,
            )
            .await;

        assert!(
            result.is_ok(),
            "an old task failure must not abort a later restart, got: {result:?}"
        );
        let info = context.sinks.get_all().await.remove(0);
        assert_eq!(info.status, ConnectorStatus::Stopped);
        assert!(!info.enabled);
    }

    #[tokio::test]
    async fn given_restart_disabling_sink_when_kept_disabled_should_update_name_and_format() {
        let manager = SinkManager::new(vec![create_test_sink_details("es", 1)]);
        let updated = SinkConfig {
            key: "es".to_owned(),
            enabled: false,
            version: 2,
            name: "Renamed Disabled Sink".to_owned(),
            plugin_config_format: Some(ConfigFormat::Yaml),
            ..Default::default()
        };

        manager.keep_disabled("es", updated).await;

        let details = manager.get("es").expect("sink must exist");
        let details = details.lock().await;
        assert!(!details.info.enabled);
        assert_eq!(details.info.name, "Renamed Disabled Sink");
        assert_eq!(details.info.plugin_config_format, Some(ConfigFormat::Yaml));
    }

    #[tokio::test]
    async fn given_sink_with_startup_error_and_no_plugin_when_restarted_enabled_should_preserve_error()
     {
        let dir = TempDir::new().expect("temp dir should be created");
        std::fs::write(
            dir.path().join("sink_bad_0.toml"),
            r#"
type = "sink"
key = "bad"
enabled = true
version = 0
name = "Bad Sink"
path = "unused"

[[streams]]
stream = "events"
topics = ["orders"]
schema = "json"
"#,
        )
        .expect("write sink config");

        let mut details = create_test_sink_details("bad", 1);
        details.container = None;
        details.info.status = ConnectorStatus::Error;
        details.info.last_error = Some(ConnectorError::new("incompatible interface version"));
        let context = test_context(vec![details], vec![], dir.path()).await;

        let result = context
            .sinks
            .restart_connector(
                "bad",
                context.config_provider.as_ref(),
                &context.metrics,
                &context,
            )
            .await;

        assert!(matches!(result, Err(RuntimeError::PluginNotLoaded(_))));
        let details = context.sinks.get("bad").expect("sink must exist");
        let details = details.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Error);
        assert_eq!(
            details
                .info
                .last_error
                .as_ref()
                .map(|err| err.message.as_str()),
            Some("incompatible interface version")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn given_single_worker_runtime_when_plugin_call_blocks_should_keep_worker_responsive() {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let blocking_task = tokio::spawn(async move {
            block_in_place_if_multi_thread(move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_millis(1500));
            });
        });

        tokio::task::spawn_blocking(move || started_rx.recv_timeout(Duration::from_secs(2)))
            .await
            .expect("wait task should finish")
            .expect("blocking call should start");

        let wait_started = std::time::Instant::now();
        let peer_ran = tokio::spawn(async { true })
            .await
            .expect("peer task should finish");
        assert!(peer_ran);
        assert!(
            wait_started.elapsed() < Duration::from_millis(500),
            "single worker must stay free while a synchronous plugin call blocks, waited {:?}",
            wait_started.elapsed()
        );

        let _ = release_tx.send(());
        blocking_task.await.expect("blocking task should finish");
    }

    #[tokio::test]
    async fn given_a_consumer_shutdown_failure_when_restarted_with_disabled_config_should_record_disabled_and_return_error()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let failing_stop = tokio::spawn(async move {
            let _ = shutdown_rx.changed().await;
            Err(RuntimeError::SinkConsumerShutdownFailed {
                key: "es".to_owned(),
                stream: "test_stream".to_owned(),
                topic: "test_topic".to_owned(),
                error: Box::new(IggyError::Disconnected),
            })
        });
        let mut details = create_test_sink_details("es", 1);
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![failing_stop];
        let context = test_context(vec![details], vec![], directory.path()).await;
        context.metrics.increment_sinks_running();
        let disabled = CreateSinkConfig {
            name: "Disabled Sink".to_owned(),
            plugin_config_format: Some(ConfigFormat::Yaml),
            ..sink_config(false, stream(&["test_topic"]))
        };
        publish_config(&context, "es", disabled).await;

        let result = context
            .sinks
            .restart_connector(
                "es",
                context.config_provider.as_ref(),
                &context.metrics,
                &context,
            )
            .await;

        let error = result.expect_err("the stop failure should be returned");
        assert_eq!(error.as_code(), "sink_stop_failed");
        let details = context.sinks.get("es").expect("sink must exist");
        let details = details.lock().await;
        assert!(
            !details.info.enabled,
            "stopped sink should be listed as disabled"
        );
        assert!(!details.config.enabled);
        assert_eq!(details.info.name, "Disabled Sink");
        assert_eq!(details.info.plugin_config_format, Some(ConfigFormat::Yaml));
        assert_eq!(details.info.status, ConnectorStatus::Error);
        assert!(details.info.last_error.is_some());
    }

    #[tokio::test]
    async fn given_an_unreachable_config_provider_when_restarting_sink_should_return_provider_error_unchanged()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let context = test_context(
            vec![running_sink("es", 1, Duration::ZERO)],
            vec![],
            directory.path(),
        )
        .await;
        context.metrics.increment_sinks_running();

        let result = context
            .sinks
            .restart_connector("es", &UnreachableConfigProvider, &context.metrics, &context)
            .await;

        let error = result.expect_err("unreachable provider should fail the restart");
        assert!(
            matches!(error, RuntimeError::HttpRequestFailed(_)),
            "provider error must not be wrapped as invalid_configuration, got: {error:?}"
        );
        assert_eq!(error.as_code(), "http_request_failed");
        let details = context.sinks.get("es").expect("sink must exist");
        let details = details.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Running);
        assert!(details.task_handles.iter().all(|task| !task.is_finished()));
    }

    #[tokio::test]
    async fn given_stop_cancelled_during_drain_when_stopped_again_should_keep_instance_until_close()
    {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sinks_running();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let (draining_tx, draining_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _ = shutdown_rx.changed().await;
            let _ = draining_tx.send(());
            let _ = release_rx.await;
            Ok(())
        });
        let mut details = create_test_sink_details("es", 42);
        details.instance = Some(42);
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![handle];
        let manager = SinkManager::new(vec![details]);

        tokio::select! {
            _ = manager.stop_connector("es", &metrics) => {
                panic!("stop_connector must wait for the drain while the task is running");
            }
            result = draining_rx => {
                result.expect("task should receive the shutdown signal");
            }
        }

        let sink = manager.get("es").expect("sink must exist");
        assert_eq!(
            sink.lock().await.instance,
            Some(42),
            "cancelling during the drain must leave the open instance tracked for a later stop"
        );

        let _ = release_tx.send(());
        manager
            .stop_connector("es", &metrics)
            .await
            .expect("subsequent stop should succeed");
        let details = sink.lock().await;
        assert_eq!(details.instance, None);
        assert_eq!(details.info.status, ConnectorStatus::Stopped);
        assert_eq!(metrics.get_sinks_running(), 0);
    }

    #[tokio::test]
    async fn given_unreachable_server_when_shutdown_begins_should_abort_sink_connect() {
        struct NoopStateFactory;
        impl StateStorageFactory for NoopStateFactory {
            fn storage_for(
                &self,
                _connector_key: &str,
            ) -> Result<crate::state::StateStorage, RuntimeError> {
                Err(RuntimeError::InvalidConfiguration("unused".to_owned()))
            }
        }

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback port");
        let unreachable_addr = listener.local_addr().expect("local addr");
        drop(listener);

        let dir = tempfile::TempDir::new().expect("temp dir should be created");
        let mut iggy_config = ConnectorsRuntimeConfig::default().iggy;
        iggy_config.address = unreachable_addr.to_string();
        let metrics = Arc::new(Metrics::init());
        let context = Arc::new(RuntimeContext {
            sinks: SinkManager::new(vec![]),
            sources: crate::manager::source::SourceManager::new(vec![]),
            api_key: secrecy::SecretString::from(String::new()),
            config_provider: Arc::new(
                LocalConnectorsConfigProvider::new(dir.path().to_str().expect("utf8 path"))
                    .init()
                    .await
                    .expect("provider should init"),
            ),
            metrics,
            start_time: iggy_common::IggyTimestamp::now(),
            iggy_clients: Arc::new(IggyClients {
                producer: IggyClient::default(),
                config: iggy_config,
            }),
            state_factory: Arc::new(NoopStateFactory),
            shutting_down: watch::Sender::new(false),
        });

        let connect_task = {
            let context = Arc::clone(&context);
            tokio::spawn(async move { connect_sink_client_until_shutdown(&context).await })
        };

        // Give the default retry loop time to hit the refused port and start retrying.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !connect_task.is_finished(),
            "default sink connect should keep retrying an unreachable server until shutdown"
        );

        context.begin_shutdown();

        let result = tokio::time::timeout(Duration::from_secs(2), connect_task)
            .await
            .expect("shutdown must interrupt an unreachable sink connect promptly")
            .expect("connect task should not panic");
        assert!(
            matches!(result, Err(RuntimeError::ShuttingDown)),
            "expected ShuttingDown after begin_shutdown, got {result:?}"
        );
    }
}
