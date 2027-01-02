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
use crate::SourceApi;
use crate::configs::connectors::{ConfigFormat, ConnectorsConfigProvider, SourceConfig};
use crate::context::RuntimeContext;
use crate::error::RuntimeError;
use crate::metrics::Metrics;
use crate::plugin_instance::PluginInstanceGuard;
use crate::source::{self, SourceSettings};
use crate::state::StateStorage;
use dashmap::DashMap;
use dlopen2::wrapper::Container;
use futures::future::join_all;
use iggy::prelude::IggyClient;
use iggy_connector_sdk::ConnectorState;
use iggy_connector_sdk::api::{ConnectorError, ConnectorStatus};
use std::collections::HashMap;
use std::fmt;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, spawn_blocking};
use tracing::{error, info, warn};

/// The time after which a stop logs that it still waits for the tasks of a source.
const TASK_WAIT_BUDGET: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReport {
    Ignored,
    AlreadyError,
    NewError,
}

#[derive(Debug)]
pub struct SourceManager {
    sources: DashMap<String, Arc<Mutex<SourceDetails>>>,
}

impl SourceManager {
    pub fn new(sources: Vec<SourceDetails>) -> Self {
        Self {
            sources: DashMap::from_iter(
                sources
                    .into_iter()
                    .map(|source| (source.info.key.clone(), Arc::new(Mutex::new(source))))
                    .collect::<HashMap<_, _>>(),
            ),
        }
    }

    pub fn get(&self, key: &str) -> Option<Arc<Mutex<SourceDetails>>> {
        self.sources.get(key).map(|entry| entry.value().clone())
    }

    pub async fn get_config(&self, key: &str) -> Option<SourceConfig> {
        if let Some(source) = self.sources.get(key).map(|entry| entry.value().clone()) {
            let source = source.lock().await;
            Some(source.config.clone())
        } else {
            None
        }
    }

    pub async fn get_all(&self) -> Vec<SourceInfo> {
        let sources = &self.sources;
        let mut results = Vec::with_capacity(sources.len());
        for source in sources.iter().map(|entry| entry.value().clone()) {
            let source = source.lock().await;
            results.push(source.info.clone());
        }
        results
    }

    #[cfg(test)]
    pub async fn update_status(
        &self,
        key: &str,
        status: ConnectorStatus,
        metrics: Option<&Arc<Metrics>>,
    ) {
        if let Some(source) = self.sources.get(key) {
            source.lock().await.apply_status(status, metrics);
        }
    }

    /// Marks the instance `plugin_id` Running when its forwarding task starts, unless a stop or
    /// an error came first.
    pub async fn record_started(&self, key: &str, plugin_id: u32, metrics: Option<&Arc<Metrics>>) {
        let Some(source) = self.get(key) else {
            return;
        };
        let mut source = source.lock().await;
        if source.info.id == plugin_id && source.info.status == ConnectorStatus::Starting {
            source.apply_status(ConnectorStatus::Running, metrics);
        }
    }

    /// Marks the instance `plugin_id` Stopped when its forwarding task ran out of batches. A
    /// stop in progress sets Stopped itself, and an error keeps its reason.
    pub async fn record_drained(&self, key: &str, plugin_id: u32, metrics: Option<&Arc<Metrics>>) {
        let Some(source) = self.get(key) else {
            return;
        };
        let mut source = source.lock().await;
        if source.info.id == plugin_id
            && matches!(
                source.info.status,
                ConnectorStatus::Starting | ConnectorStatus::Running
            )
        {
            source.apply_status(ConnectorStatus::Stopped, metrics);
        }
    }

    /// Records an error of the instance `plugin_id`. An instance that stops or that a restart
    /// replaced fails as expected, so its error is not recorded.
    pub async fn set_error(
        &self,
        key: &str,
        plugin_id: u32,
        error_message: &str,
        metrics: Option<&Arc<Metrics>>,
    ) {
        let Some(source) = self.get(key) else {
            return;
        };
        let mut source = source.lock().await;
        if source.is_current_instance(plugin_id) {
            source.record_error(error_message, metrics);
        }
    }

    /// Whether `plugin_id` is the instance of the source and it does not stop.
    pub async fn is_current_instance(&self, key: &str, plugin_id: u32) -> bool {
        let Some(source) = self.get(key) else {
            return false;
        };
        source.lock().await.is_current_instance(plugin_id)
    }

    pub async fn report_unexpected_stop(
        &self,
        key: &str,
        plugin_id: u32,
        error_message: &str,
        metrics: &Arc<Metrics>,
    ) -> StopReport {
        let Some(source) = self.sources.get(key).map(|entry| entry.value().clone()) else {
            return StopReport::Ignored;
        };
        let mut source = source.lock().await;
        if !source.is_current_instance(plugin_id) {
            return StopReport::Ignored;
        }
        let already_error = source.info.status == ConnectorStatus::Error;
        source.record_error(error_message, Some(metrics));
        if already_error {
            StopReport::AlreadyError
        } else {
            StopReport::NewError
        }
    }

    pub async fn recover_from_error(
        &self,
        key: &str,
        plugin_id: u32,
        metrics: Option<&Arc<Metrics>>,
    ) {
        if let Some(source) = self.sources.get(key) {
            let mut source = source.lock().await;
            if source.info.id == plugin_id && source.info.status == ConnectorStatus::Error {
                source.apply_status(ConnectorStatus::Running, metrics);
            }
        }
    }

    pub async fn stop_connector_with_guard(
        &self,
        key: &str,
        metrics: &Arc<Metrics>,
    ) -> Result<(), RuntimeError> {
        let guard = {
            let details = self
                .sources
                .get(key)
                .map(|e| e.value().clone())
                .ok_or_else(|| RuntimeError::SourceNotFound(key.to_string()))?;
            let details = details.lock().await;
            details.restart_guard.clone()
        };
        let _lock = guard.lock().await;
        self.stop_connector(key, metrics).await
    }

    pub async fn stop_connector(
        &self,
        key: &str,
        metrics: &Arc<Metrics>,
    ) -> Result<(), RuntimeError> {
        let details = self
            .sources
            .get(key)
            .map(|e| e.value().clone())
            .ok_or_else(|| RuntimeError::SourceNotFound(key.to_string()))?;

        let (task_handles, plugin_id, instance, container) = {
            let mut details = details.lock().await;
            details.apply_status(ConnectorStatus::Stopping, Some(metrics));
            (
                std::mem::take(&mut details.handler_tasks),
                details.info.id,
                details.instance.take(),
                details.container.clone(),
            )
        };

        // The plugin stays open until the forwarding task ends, so the batch in flight gets
        // the result of its send and its save. Without the sender, the batches that the plugin
        // polls meanwhile are refused, and the SDK rejects them, since nothing sent them.
        // Sender removal takes the DashMap shard write lock, which waits while the plugin
        // callback holds the read lock through deserialization, so run it off the async worker.
        if let Err(error) = spawn_blocking(move || source::cleanup_sender(plugin_id)).await {
            warn!(
                "The sender cleanup of source connector with ID: {plugin_id} for plugin: {key} did not run to completion: {error}"
            );
        }
        drain_handler_tasks(key, plugin_id, task_handles).await;
        if let (Some(instance), Some(container)) = (instance, container) {
            close_instance(container, instance, key).await;
        }

        details
            .lock()
            .await
            .apply_status(ConnectorStatus::Stopped, Some(metrics));
        Ok(())
    }

    pub async fn start_connector(
        &self,
        key: &str,
        config: &SourceConfig,
        settings: SourceSettings,
        iggy_client: &IggyClient,
        metrics: &Arc<Metrics>,
        context: &Arc<RuntimeContext>,
    ) -> Result<(), RuntimeError> {
        let details = self
            .sources
            .get(key)
            .map(|e| e.value().clone())
            .ok_or_else(|| RuntimeError::SourceNotFound(key.to_string()))?;

        let container = {
            let details = details.lock().await;
            details
                .container
                .clone()
                .ok_or_else(|| RuntimeError::PluginNotLoaded(key.to_owned()))?
        };

        let plugin_id = PLUGIN_ID.fetch_add(1, Ordering::SeqCst);

        let state_storage = context.state_factory.storage_for(key)?;
        let state = load_source_state_until_shutdown(key, &state_storage, context).await?;
        // An exactly-once source keeps its producer around the plugin's bytes.
        let stored = crate::exactly_once::StoredState::split(state)
            .map_err(RuntimeError::ConnectorSdkError)?;

        let plugin_config = config.plugin_config.clone().unwrap_or_default();
        let opening = Arc::clone(&container);
        // On the blocking pool, because the SDK runs the plugin's `open` to its end under
        // `block_on`. Moving `stored` in and returning it avoids cloning the checkpoint.
        let stored = spawn_blocking(move || {
            source::init_source(&opening, &plugin_config, plugin_id, stored.plugin.as_ref())?;
            Ok::<_, RuntimeError>(stored)
        })
        .await
        .map_err(|error| {
            RuntimeError::TaskFailed(format!(
                "the open of source connector with ID: {plugin_id} for plugin: {key} did not run to completion: {error}"
            ))
        })??;
        info!("Source connector with ID: {plugin_id} for plugin: {key} initialized successfully.");
        // Armed from here until the id is recorded below. `PluginInstanceGuard`
        // carries why that window strands the instance.
        let instance_guard = PluginInstanceGuard::for_source(container.clone(), plugin_id, key);

        let (producer, transforms) = tokio::select! {
            biased;
            () = context.shutdown_requested() => {
                instance_guard.close().await;
                return Err(RuntimeError::ShuttingDown);
            }
            result = source::setup_source_producer(key, config, settings, iggy_client, stored) => match result {
                Ok(parts) => parts,
                Err(error) => {
                    // Awaited rather than left to `drop`, so this error reaches
                    // the caller after teardown. `drop` stays the net for a
                    // cancellation and for a `?` added here later.
                    instance_guard.close().await;
                    return Err(error);
                }
            },
        };
        if context.is_shutting_down() {
            instance_guard.close().await;
            return Err(RuntimeError::ShuttingDown);
        }

        let handle_callback = container.iggy_source_handle_v2;
        let register_stop_callback = container.iggy_source_register_stop_callback;
        let register_poll_error_callback = container.iggy_source_register_poll_error_callback;
        let batch_result_callback = container.iggy_source_batch_result;

        // The lock is taken before the spawn so nothing can await between
        // registering the tasks and recording the id that reaches them. A
        // cancellation in that gap left the `SOURCE_SENDERS` entry and both
        // spawned tasks behind with no id naming them, and the forwarding loop
        // then ran for the life of the process. The guard closes the plugin
        // instance on that path but cannot reach either of those.
        //
        // The forwarding loop's own first act is to take this lock, so it waits
        // for this block to end rather than racing it.
        {
            let mut details = details.lock().await;
            // Nothing between these three statements may await. The spawn used
            // to be passed in as a closure so the compiler refused one; inlined
            // here that is a rule rather than a check, so keep it: an await
            // between the spawn and the id strands the `SOURCE_SENDERS` entry
            // and both tasks with nothing naming them.
            details.handler_tasks = source::spawn_source_handler(
                plugin_id,
                key,
                config.verbose,
                config.benchmark,
                producer,
                transforms,
                state_storage,
                handle_callback,
                register_stop_callback,
                register_poll_error_callback,
                batch_result_callback,
                context.clone(),
            );
            details.info.id = plugin_id;
            details.instance = Some(plugin_id);
            details.info.name.clone_from(&config.name);
            details.info.plugin_config_format = config.plugin_config_format;
            details.config = config.clone();
            details.info.enabled = true;
            // In the same hold as the id record, not after it. Released first,
            // this transition raced the forwarding loop's own report and could
            // overwrite an `Error` the loop had already set.
            details.apply_status(ConnectorStatus::Running, Some(metrics));
        }
        // `details.info.id` now names this instance, so a later stop reaches it.
        instance_guard.disarm();

        Ok(())
    }

    /// Records the configuration of a connector that a restart leaves stopped, because the
    /// configuration disables it.
    async fn keep_disabled(&self, key: &str, config: SourceConfig) {
        if let Some(details) = self.get(key) {
            let mut details = details.lock().await;
            details.info.name.clone_from(&config.name);
            details.info.plugin_config_format = config.plugin_config_format;
            details.config = config;
            details.info.enabled = false;
        }
    }

    /// Restarts the source with its newest configuration. The configuration is read before the
    /// running instance stops, so one that is missing leaves that instance running. A start
    /// that fails after the stop leaves the source in Error with the reason.
    pub async fn restart_connector(
        &self,
        key: &str,
        config_provider: &dyn ConnectorsConfigProvider,
        iggy_client: &IggyClient,
        metrics: &Arc<Metrics>,
        context: &Arc<RuntimeContext>,
    ) -> Result<(), RuntimeError> {
        let details = self
            .get(key)
            .ok_or_else(|| RuntimeError::SourceNotFound(key.to_string()))?;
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
            config = config_provider.get_source_config(key, None) => config?
                .ok_or_else(|| RuntimeError::SourceNotFound(key.to_string()))?,
        };
        let settings = if config.enabled {
            let settings = tokio::select! {
                biased;
                () = context.shutdown_requested() => return Err(RuntimeError::ShuttingDown),
                settings = source::check_source_settings(&config.streams, config.transforms.as_ref()) => settings?,
            };
            // Without a plugin there is nothing to stop, and the status keeps the reason.
            if details.lock().await.container.is_none() {
                return Err(RuntimeError::PluginNotLoaded(key.to_owned()));
            }
            Some(settings)
        } else {
            None
        };

        info!("Restarting source connector: {key}");
        self.stop_connector(key, metrics).await?;
        let Some(settings) = settings else {
            self.keep_disabled(key, config).await;
            info!("Source connector: {key} is disabled in its configuration, so it stays stopped.");
            return Ok(());
        };
        if context.is_shutting_down() {
            return Err(RuntimeError::ShuttingDown);
        }

        if let Err(error) = self
            .start_connector(key, &config, settings, iggy_client, metrics, context)
            .await
        {
            if matches!(error, RuntimeError::ShuttingDown) {
                return Err(error);
            }
            let reason = error.to_string();
            error!("Failed to restart source connector: {key}. {reason}");
            details.lock().await.record_error(&reason, Some(metrics));
            return Err(RuntimeError::ConnectorStartFailed {
                key: key.to_owned(),
                reason,
            });
        }
        info!("Source connector: {key} restarted successfully.");
        Ok(())
    }
}

/// Waits for the tasks of the instance `plugin_id` with no time limit, since an abort would leave
/// a send or a state save running that the next instance does not know about.
async fn drain_handler_tasks(key: &str, plugin_id: u32, task_handles: Vec<JoinHandle<()>>) {
    let mut drained = pin!(join_all(task_handles));
    let mut waited = Duration::ZERO;
    let ended = loop {
        if let Ok(ended) = tokio::time::timeout(TASK_WAIT_BUDGET, &mut drained).await {
            break ended;
        }
        waited = waited.saturating_add(TASK_WAIT_BUDGET);
        warn!(
            "Source connector with ID: {plugin_id} for plugin: {key} still waits for its handler tasks to finish after {waited:?}; the plugin closes once they end."
        );
    };
    for error in ended.into_iter().filter_map(Result::err) {
        warn!(
            "A task of source connector with ID: {plugin_id} for plugin: {key} ended with {error}"
        );
    }
}

/// Closes the plugin instance `plugin_id` on the blocking pool, because the SDK runs the
/// plugin's `close` to its end under `block_on`. The closure carries the container, which keeps
/// the library mapped until the call returns.
async fn close_instance(container: Arc<Container<SourceApi>>, plugin_id: u32, key: &str) {
    info!("Closing source connector with ID: {plugin_id} for plugin: {key}");
    match spawn_blocking(move || (container.iggy_source_close)(plugin_id)).await {
        Ok(0) => info!("Closed source connector with ID: {plugin_id} for plugin: {key}"),
        Ok(close_result) => warn!(
            "Source connector with ID: {plugin_id} for plugin: {key} did not close cleanly, iggy_source_close returned {close_result}"
        ),
        Err(error) => warn!(
            "The close of source connector with ID: {plugin_id} for plugin: {key} did not run to completion: {error}"
        ),
    }
}

async fn load_source_state_until_shutdown(
    key: &str,
    state_storage: &StateStorage,
    context: &RuntimeContext,
) -> Result<Option<ConnectorState>, RuntimeError> {
    let state = tokio::select! {
        biased;
        () = context.shutdown_requested() => return Err(RuntimeError::ShuttingDown),
        state = state_storage.load() => state.map_err(|load_error| {
            if matches!(
                load_error,
                iggy_connector_sdk::Error::TransientState(_)
                    | iggy_connector_sdk::Error::PermanentState(_)
                    | iggy_connector_sdk::Error::StateLatched
            ) {
                RuntimeError::StateLoadFailed {
                    connector_key: key.to_owned(),
                    source: load_error,
                }
            } else {
                RuntimeError::ConnectorSdkError(load_error)
            }
        })?,
    };
    if context.is_shutting_down() {
        return Err(RuntimeError::ShuttingDown);
    }
    Ok(state)
}

#[derive(Debug, Clone)]
pub struct SourceInfo {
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

pub struct SourceDetails {
    pub info: SourceInfo,
    pub config: SourceConfig,
    pub handler_tasks: Vec<JoinHandle<()>>,
    pub container: Option<Arc<Container<SourceApi>>>,
    /// The plugin instance that is open, which a stop takes and closes. `None` once it is
    /// closed, and for a source whose plugin never opened or whose setup closed it again.
    pub instance: Option<u32>,
    pub restart_guard: Arc<Mutex<()>>,
}

impl SourceDetails {
    const fn is_current_instance(&self, plugin_id: u32) -> bool {
        self.info.id == plugin_id
            && !matches!(
                self.info.status,
                ConnectorStatus::Stopping | ConnectorStatus::Stopped
            )
    }

    fn record_error(&mut self, message: &str, metrics: Option<&Arc<Metrics>>) {
        // Update the gauge before storing the error; `apply_status` clears old
        // error text only when entering Running or Stopped.
        self.apply_status(ConnectorStatus::Error, metrics);
        self.info.last_error = Some(ConnectorError::new(message));
    }

    /// Applies a status transition and the gauge move that belongs with it.
    ///
    /// On `&mut self` rather than behind a key, so it can run inside a lock the
    /// caller already holds. `update_status` takes the lock and delegates;
    /// `start_connector` calls it in the same hold as the id record.
    ///
    /// That matters: applied after releasing that lock, the initial `Running`
    /// could land after the forwarding loop had already reported `Running` and
    /// then failed its first batch, overwriting `Error`, clearing `last_error`,
    /// and counting the instance a second time.
    fn apply_status(&mut self, status: ConnectorStatus, metrics: Option<&Arc<Metrics>>) {
        let old_status = self.info.status;
        self.info.status = status;
        if matches!(status, ConnectorStatus::Running | ConnectorStatus::Stopped) {
            self.info.last_error = None;
        }
        let Some(metrics) = metrics else {
            return;
        };
        // Only a real crossing of `Running` moves the gauge, so repeated
        // reports of a status the connector already holds cost nothing.
        if old_status != ConnectorStatus::Running && status == ConnectorStatus::Running {
            metrics.increment_sources_running();
        } else if old_status == ConnectorStatus::Running && status != ConnectorStatus::Running {
            metrics.decrement_sources_running();
        }
    }
}

impl fmt::Debug for SourceDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceDetails")
            .field("info", &self.info)
            .field("config", &self.config)
            .field("container", &self.container.as_ref().map(|_| "..."))
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    clippy::significant_drop_tightening,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use super::*;
    use crate::configs::connectors::local_provider::LocalConnectorsConfigProvider;
    use crate::configs::connectors::{
        ConnectorKey, CreateSourceConfig, SourceConfig, StreamProducerConfig, TransformsConfig,
    };
    use crate::configs::runtime::{ConnectorsRuntimeConfig, HttpStateConfig};
    use crate::context::test_support::test_context;
    use crate::manager::test_support::UnreachableConfigProvider;
    use crate::state::{HttpStateFactory, StateStorageFactory};
    use crate::stream::IggyClients;
    use iggy_connector_sdk::Schema;
    use iggy_connector_sdk::transforms::TransformType;
    use std::str::FromStr;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    fn create_test_source_info(key: &str, id: u32) -> SourceInfo {
        SourceInfo {
            id,
            key: key.to_string(),
            name: format!("{key} source"),
            path: format!("/path/to/{key}"),
            version: "1.0.0".to_string(),
            enabled: true,
            status: ConnectorStatus::Running,
            last_error: None,
            plugin_config_format: None,
        }
    }

    fn create_test_source_details(key: &str, id: u32) -> SourceDetails {
        SourceDetails {
            info: create_test_source_info(key, id),
            config: SourceConfig {
                key: key.to_string(),
                enabled: true,
                version: 1,
                name: format!("{key} source"),
                path: format!("/path/to/{key}"),
                ..Default::default()
            },
            handler_tasks: vec![],
            container: None,
            instance: None,
            restart_guard: Arc::new(Mutex::new(())),
        }
    }

    #[tokio::test]
    async fn should_create_manager_with_sources() {
        let manager = SourceManager::new(vec![
            create_test_source_details("pg", 1),
            create_test_source_details("random", 2),
        ]);

        let all = manager.get_all().await;
        assert_eq!(all.len(), 2);
    }

    #[tokio::test]
    async fn should_get_existing_source() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        let source = manager.get("pg");
        assert!(source.is_some());
        let binding = source.unwrap();
        let details = binding.lock().await;
        assert_eq!(details.info.key, "pg");
        assert_eq!(details.info.id, 1);
    }

    #[tokio::test]
    async fn should_return_none_for_unknown_key() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        assert!(manager.get("nonexistent").is_none());
    }

    #[tokio::test]
    async fn should_get_config() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        let config = manager.get_config("pg").await;
        assert!(config.is_some());
        assert_eq!(config.unwrap().key, "pg");
    }

    #[tokio::test]
    async fn should_return_none_config_for_unknown_key() {
        let manager = SourceManager::new(vec![]);

        assert!(manager.get_config("nonexistent").await.is_none());
    }

    #[tokio::test]
    async fn should_get_all_sources() {
        let manager = SourceManager::new(vec![
            create_test_source_details("pg", 1),
            create_test_source_details("random", 2),
            create_test_source_details("es", 3),
        ]);

        let all = manager.get_all().await;
        assert_eq!(all.len(), 3);
        let keys: Vec<String> = all.iter().map(|s| s.key.clone()).collect();
        assert!(keys.contains(&"pg".to_string()));
        assert!(keys.contains(&"random".to_string()));
        assert!(keys.contains(&"es".to_string()));
    }

    #[tokio::test]
    async fn should_update_status() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        manager
            .update_status("pg", ConnectorStatus::Stopped, None)
            .await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Stopped);
    }

    #[tokio::test]
    async fn should_increment_metrics_when_transitioning_to_running() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);

        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;

        assert_eq!(metrics.get_sources_running(), 1);
    }

    #[tokio::test]
    async fn given_poll_task_exits_when_running_should_report_error_and_decrement_gauge() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);
        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;

        assert_eq!(
            manager
                .report_unexpected_stop("pg", 1, "polling stopped", &metrics)
                .await,
            StopReport::NewError
        );
        let source = manager.get("pg").expect("source exists");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        assert_eq!(metrics.get_sources_running(), 0);
        assert!(source.info.last_error.is_some());
    }

    #[tokio::test]
    async fn given_batch_error_before_stop_should_not_count_a_second_error() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);
        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;
        manager
            .set_error("pg", 1, "batch rejected", Some(&metrics))
            .await;

        assert_eq!(
            manager
                .report_unexpected_stop("pg", 1, "NACK limit reached", &metrics)
                .await,
            StopReport::AlreadyError
        );
        assert_eq!(metrics.get_sources_running(), 0);
        let source = manager.get("pg").expect("source exists");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        assert!(source.info.last_error.is_some());
    }

    #[tokio::test]
    async fn given_user_shutdown_when_poll_task_exits_should_not_report_error() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);
        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;
        manager
            .update_status("pg", ConnectorStatus::Stopping, Some(&metrics))
            .await;

        assert_eq!(
            manager
                .report_unexpected_stop("pg", 1, "polling stopped", &metrics)
                .await,
            StopReport::Ignored
        );
        let source = manager.get("pg").expect("source exists");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Stopping);
        assert!(source.info.last_error.is_none());
    }

    #[tokio::test]
    async fn should_not_double_count_when_an_error_falls_between_two_running_reports() {
        // The interleaving that double counts: the forwarding loop reports
        // `Running`, fails its first batch, and a second `Running` report lands
        // afterwards. That second report crosses into `Running` again, so it
        // increments a gauge the error never gave back, and the instance is
        // counted twice.
        //
        // What the consecutive-`Running` test cannot see: there the second
        // report finds the status already `Running`, so no crossing happens and
        // no arithmetic is exercised. The error in the middle is the whole point.
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);

        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;
        manager
            .set_error("pg", 1, "first batch failed", Some(&metrics))
            .await;
        assert_eq!(
            metrics.get_sources_running(),
            0,
            "an instance that has failed is not running, and the gauge has to say so \
             or nothing later can correct it"
        );

        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;

        assert_eq!(
            metrics.get_sources_running(),
            1,
            "one instance, however many times its status crossed Running"
        );
    }

    #[tokio::test]
    async fn should_keep_the_error_message_when_the_status_becomes_error() {
        // `set_error` routes through a transition that clears `last_error` for
        // some statuses, so its observable contract is worth pinning: the
        // status ends `Error` and the message survives.
        //
        // Worth knowing what this does NOT pin. The message is assigned after
        // the transition, so widening the clear to include `Error` leaves this
        // green; checked, and the mutant survives. The ordering is the
        // mechanism, and no unit test can see an ordering inside one lock hold.
        let metrics = Arc::new(Metrics::init());
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        manager
            .set_error("pg", 1, "producer setup failed", Some(&metrics))
            .await;

        let source = manager.get("pg").expect("source must exist");
        let source = source.lock().await;
        assert_eq!(source.info.status, ConnectorStatus::Error);
        assert_eq!(
            source
                .info
                .last_error
                .as_ref()
                .map(|error| error.message.as_str()),
            Some("producer setup failed"),
            "the transition must not clear the message set right after it"
        );
    }

    #[tokio::test]
    async fn should_increment_metrics_once_when_running_is_reported_twice() {
        // Both a start and the forwarding loop report `Running` for the same
        // instance, so the gauge has to count instances rather than reports.
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);

        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;
        manager
            .update_status("pg", ConnectorStatus::Running, Some(&metrics))
            .await;

        assert_eq!(
            metrics.get_sources_running(),
            1,
            "a second report of a status the connector already has must not move the gauge"
        );
    }

    #[tokio::test]
    async fn should_decrement_metrics_when_leaving_running() {
        let metrics = Arc::new(Metrics::init());
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);
        metrics.increment_sources_running();

        manager
            .update_status("pg", ConnectorStatus::Stopped, Some(&metrics))
            .await;

        assert_eq!(metrics.get_sources_running(), 0);
    }

    #[tokio::test]
    async fn should_clear_error_when_status_becomes_running() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);
        manager.set_error("pg", 1, "some error", None).await;

        manager
            .update_status("pg", ConnectorStatus::Running, None)
            .await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn should_set_error_status_and_message() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        manager.set_error("pg", 1, "connection failed", None).await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Error);
        assert!(details.info.last_error.is_some());
    }

    #[tokio::test]
    async fn recover_from_error_should_not_overwrite_stopping_status() {
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopping;
        let manager = SourceManager::new(vec![details]);

        manager.recover_from_error("pg", 1, None).await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Stopping);
    }

    #[tokio::test]
    async fn recover_from_error_should_restore_running_status_and_clear_error() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);
        manager.set_error("pg", 1, "connection failed", None).await;

        manager.recover_from_error("pg", 1, None).await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Running);
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn stop_should_return_not_found_for_unknown_key() {
        let metrics = Arc::new(Metrics::init());
        let manager = SourceManager::new(vec![]);

        let result = manager.stop_connector("nonexistent", &metrics).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, RuntimeError::SourceNotFound(_)));
    }

    #[tokio::test]
    async fn stop_should_drain_tasks_and_update_status() {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sources_running();
        let handle = tokio::spawn(async {});
        let mut details = create_test_source_details("pg", 1);
        details.handler_tasks = vec![handle];
        let manager = SourceManager::new(vec![details]);

        let result = manager.stop_connector("pg", &metrics).await;
        assert!(result.is_ok());

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Stopped);
        assert!(details.handler_tasks.is_empty());
    }

    #[tokio::test]
    async fn given_a_stopping_source_when_an_error_is_set_should_stay_stopping() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopping;
        let manager = SourceManager::new(vec![details]);

        manager
            .set_error(
                "pg",
                1,
                "a closing plugin refused the result",
                Some(&metrics),
            )
            .await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Stopping);
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn given_a_task_that_reports_running_during_a_stop_when_stopped_should_count_no_running_source()
     {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sources_running();
        let manager = Arc::new(SourceManager::new(vec![create_test_source_details(
            "pg", 1,
        )]));
        let source = manager.get("pg").unwrap();
        let late_running = tokio::spawn({
            let source = Arc::clone(&source);
            let metrics = Arc::clone(&metrics);
            async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                source
                    .lock()
                    .await
                    .apply_status(ConnectorStatus::Running, Some(&metrics));
            }
        });
        source.lock().await.handler_tasks = vec![late_running];

        manager.stop_connector("pg", &metrics).await.unwrap();

        assert_eq!(source.lock().await.info.status, ConnectorStatus::Stopped);
        assert_eq!(metrics.get_sources_running(), 0);
    }

    #[tokio::test]
    async fn given_a_replaced_instance_when_it_reports_should_leave_the_new_instance_alone() {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sources_running();
        let manager = SourceManager::new(vec![create_test_source_details("pg", 2)]);

        manager
            .set_error("pg", 1, "Failed to deliver Ack", Some(&metrics))
            .await;
        manager.record_drained("pg", 1, Some(&metrics)).await;
        let report = manager
            .report_unexpected_stop("pg", 1, "polling stopped", &metrics)
            .await;

        assert_eq!(report, StopReport::Ignored);
        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Running);
        assert!(details.info.last_error.is_none());
        assert_eq!(metrics.get_sources_running(), 1);
    }

    #[tokio::test]
    async fn stop_should_work_without_container() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.container = None;
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);

        let result = manager.stop_connector("pg", &metrics).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn stop_should_decrement_metrics_from_running() {
        let metrics = Arc::new(Metrics::init());
        metrics.increment_sources_running();
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);

        manager.stop_connector("pg", &metrics).await.unwrap();

        assert_eq!(metrics.get_sources_running(), 0);
    }

    #[tokio::test]
    async fn should_clear_error_when_status_becomes_stopped() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);
        manager.set_error("pg", 1, "some error", None).await;

        manager
            .update_status("pg", ConnectorStatus::Stopped, None)
            .await;

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Stopped);
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn stop_should_clear_last_error() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Error;
        details.info.last_error = Some(ConnectorError::new("previous error"));
        let manager = SourceManager::new(vec![details]);

        manager.stop_connector("pg", &metrics).await.unwrap();

        let source = manager.get("pg").unwrap();
        let details = source.lock().await;
        assert!(details.info.last_error.is_none());
    }

    #[tokio::test]
    async fn stop_should_not_decrement_metrics_from_non_running() {
        let metrics = Arc::new(Metrics::init());
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Stopped;
        let manager = SourceManager::new(vec![details]);

        manager.stop_connector("pg", &metrics).await.unwrap();

        assert_eq!(metrics.get_sources_running(), 0);
    }

    #[tokio::test]
    async fn update_status_should_be_noop_for_unknown_key() {
        let manager = SourceManager::new(vec![]);

        manager
            .update_status("nonexistent", ConnectorStatus::Running, None)
            .await;
    }

    #[tokio::test]
    async fn set_error_should_be_noop_for_unknown_key() {
        let manager = SourceManager::new(vec![]);

        manager
            .set_error("nonexistent", 1, "some error", None)
            .await;
    }

    #[tokio::test]
    async fn given_running_connector_when_error_repeats_should_decrement_once() {
        const FAILED_KEY: &str = "failed";
        let metrics = Arc::new(Metrics::init());
        let manager = SourceManager::new(vec![
            create_test_source_details(FAILED_KEY, 1),
            create_test_source_details("healthy", 2),
        ]);
        metrics.increment_sources_running();
        metrics.increment_sources_running();

        manager
            .set_error(FAILED_KEY, 1, "first error", Some(&metrics))
            .await;
        assert_eq!(
            metrics.get_sources_running(),
            1,
            "the healthy connector remains running"
        );

        manager
            .set_error(FAILED_KEY, 1, "repeated error", Some(&metrics))
            .await;
        assert_eq!(
            metrics.get_sources_running(),
            1,
            "repeated errors must not decrement twice"
        );

        manager
            .stop_connector(FAILED_KEY, &metrics)
            .await
            .expect("failed connector should stop");
        assert_eq!(
            metrics.get_sources_running(),
            1,
            "stopping an errored connector must not decrement again"
        );
    }

    fn source_stream(stream: &str, topic: &str) -> StreamProducerConfig {
        StreamProducerConfig {
            stream: stream.to_owned(),
            topic: topic.to_owned(),
            ..Default::default()
        }
    }

    fn source_config(enabled: bool, streams: Vec<StreamProducerConfig>) -> CreateSourceConfig {
        CreateSourceConfig {
            enabled,
            name: "test source".to_owned(),
            path: "/path/to/test".to_owned(),
            streams,
            ..Default::default()
        }
    }

    async fn publish_config(context: &RuntimeContext, key: &str, config: CreateSourceConfig) {
        let key = ConnectorKey::from_str(key).expect("a valid connector key");
        let _: SourceConfig = context
            .config_provider
            .create_source_config(&key, config)
            .await
            .expect("the configuration should be written");
    }

    /// Writes an enabled configuration for the source `key` as its next version.
    async fn publish_enabled_config(context: &RuntimeContext, key: &str) {
        publish_config(
            context,
            key,
            source_config(true, vec![source_stream("test_stream", "test_topic")]),
        )
        .await;
    }

    async fn restart(context: &Arc<RuntimeContext>, key: &str) -> Result<(), RuntimeError> {
        context
            .sources
            .restart_connector(
                key,
                context.config_provider.as_ref(),
                &context.iggy_clients.producer,
                &context.metrics,
                context,
            )
            .await
    }

    #[tokio::test]
    async fn given_a_source_whose_plugin_did_not_load_when_restarted_should_keep_its_error() {
        const LOAD_ERROR: &str = "Failed to resolve plugin path";
        let directory = TempDir::new().expect("a temporary directory");
        let mut details = create_test_source_details("pg", 1);
        details.info.status = ConnectorStatus::Error;
        details.info.last_error = Some(ConnectorError::new(LOAD_ERROR));
        let context = test_context(vec![], vec![details], directory.path()).await;
        publish_enabled_config(&context, "pg").await;

        let result = restart(&context, "pg").await;

        assert!(
            matches!(result, Err(RuntimeError::PluginNotLoaded(_))),
            "got: {result:?}"
        );
        let info = context.sources.get_all().await.remove(0);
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
            vec![],
            vec![create_test_source_details("pg", 1)],
            directory.path(),
        )
        .await;
        let guard = context
            .sources
            .get("pg")
            .expect("the source should exist")
            .lock()
            .await
            .restart_guard
            .clone();
        let _restarting = guard.lock().await;

        let result = restart(&context, "pg").await;

        assert!(
            matches!(result, Err(RuntimeError::RestartInProgress(_))),
            "a restart that does not run should not report success, got: {result:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn given_contended_sender_map_when_stopping_should_not_block_tokio_worker() {
        let plugin_id = u32::MAX - 77;
        let metrics = Arc::new(Metrics::init());
        let manager = SourceManager::new(vec![create_test_source_details("contended", plugin_id)]);
        source::insert_test_sender(plugin_id);

        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let guard = source::SOURCE_SENDERS
                .get(&plugin_id)
                .expect("sender entry should exist");
            locked_tx.send(()).expect("signal shard read lock held");
            let released = release_rx.recv_timeout(Duration::from_secs(1)).is_ok();
            drop(guard);
            released
        });
        locked_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("holder should acquire shard read lock");

        let releaser = tokio::spawn(async move {
            // Runs on the sole tokio worker; if stop_connector blocked that worker on
            // cleanup_sender, this task could not run before the holder's timeout expired.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _released = release_tx.send(());
        });

        let stop_result = tokio::time::timeout(
            Duration::from_secs(2),
            manager.stop_connector("contended", &metrics),
        )
        .await
        .expect("stop_connector must offload cleanup_sender off the tokio worker");
        assert!(stop_result.is_ok(), "{stop_result:?}");
        releaser.await.expect("releaser task should finish");
        let released_by_worker = holder.join().expect("holder thread should finish");
        assert!(
            released_by_worker,
            "the tokio worker stayed blocked during cleanup_sender instead of running sibling tasks"
        );
        assert!(!source::SOURCE_SENDERS.contains_key(&plugin_id));
    }

    #[tokio::test]
    async fn given_a_running_source_when_restarted_with_a_config_that_cannot_start_should_keep_it_running()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let mut details = create_test_source_details("pg", 1);
        details.handler_tasks = vec![tokio::spawn(std::future::pending())];
        let context = test_context(vec![], vec![details], directory.path()).await;
        context.metrics.increment_sources_running();

        let invalid_configs = [
            source_config(true, vec![]),
            source_config(
                true,
                vec![StreamProducerConfig {
                    linger_time: Some("not_a_duration".to_owned()),
                    ..source_stream("test_stream", "test_topic")
                }],
            ),
            source_config(true, vec![source_stream("", "test_topic")]),
            source_config(true, vec![source_stream("test_stream", "")]),
            source_config(
                true,
                vec![StreamProducerConfig {
                    schema: Schema::Avro,
                    avro_schema_json: Some("{invalid avro".to_owned()),
                    ..source_stream("test_stream", "test_topic")
                }],
            ),
            CreateSourceConfig {
                transforms: Some(TransformsConfig {
                    transforms: HashMap::from([(
                        TransformType::AddFields,
                        serde_json::json!({"enabled": "not_a_bool"}),
                    )]),
                }),
                ..source_config(true, vec![source_stream("test_stream", "test_topic")])
            },
        ];

        for invalid in invalid_configs {
            publish_config(&context, "pg", invalid).await;
            let result = restart(&context, "pg").await;

            assert!(
                matches!(result, Err(RuntimeError::InvalidConfiguration(_))),
                "the restart should refuse the configuration before stopping, got: {result:?}"
            );
            let details = context.sources.get("pg").expect("the source should exist");
            let details = details.lock().await;
            assert_eq!(details.info.status, ConnectorStatus::Running);
            assert!(
                details.handler_tasks.iter().all(|task| !task.is_finished()),
                "the running source task should not be stopped"
            );
        }
        assert_eq!(context.metrics.get_sources_running(), 1);
    }

    #[tokio::test]
    async fn given_restart_disabling_source_when_kept_disabled_should_update_name_and_format() {
        let manager = SourceManager::new(vec![create_test_source_details("pg", 1)]);
        let updated = SourceConfig {
            key: "pg".to_owned(),
            enabled: false,
            version: 2,
            name: "Renamed Disabled Source".to_owned(),
            plugin_config_format: Some(ConfigFormat::Toml),
            ..Default::default()
        };

        manager.keep_disabled("pg", updated).await;

        let details = manager.get("pg").expect("source must exist");
        let details = details.lock().await;
        assert!(!details.info.enabled);
        assert_eq!(details.info.name, "Renamed Disabled Source");
        assert_eq!(details.info.plugin_config_format, Some(ConfigFormat::Toml));
    }

    #[tokio::test]
    async fn given_source_with_startup_error_and_no_plugin_when_restarted_enabled_should_preserve_error()
     {
        let dir = TempDir::new().expect("temp dir should be created");
        std::fs::write(
            dir.path().join("source_bad_0.toml"),
            r#"
type = "source"
key = "bad"
enabled = true
version = 0
name = "Bad Source"
path = "unused"

[[streams]]
stream = "events"
topic = "orders"
schema = "json"
"#,
        )
        .expect("write source config");

        let mut details = create_test_source_details("bad", 1);
        details.container = None;
        details.info.status = ConnectorStatus::Error;
        details.info.last_error = Some(ConnectorError::new("incompatible interface version"));
        let context = test_context(vec![], vec![details], dir.path()).await;

        let result = context
            .sources
            .restart_connector(
                "bad",
                context.config_provider.as_ref(),
                &context.iggy_clients.producer,
                &context.metrics,
                &context,
            )
            .await;

        assert!(matches!(result, Err(RuntimeError::PluginNotLoaded(_))));
        let details = context.sources.get("bad").expect("source must exist");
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

    #[tokio::test]
    async fn given_an_unreachable_config_provider_when_restarting_source_should_return_provider_error_unchanged()
     {
        let directory = TempDir::new().expect("a temporary directory");
        let mut details = create_test_source_details("pg", 1);
        details.handler_tasks = vec![tokio::spawn(std::future::pending())];
        let context = test_context(vec![], vec![details], directory.path()).await;
        context.metrics.increment_sources_running();

        let result = context
            .sources
            .restart_connector(
                "pg",
                &UnreachableConfigProvider,
                &context.iggy_clients.producer,
                &context.metrics,
                &context,
            )
            .await;

        let error = result.expect_err("unreachable provider should fail the restart");
        assert!(
            matches!(error, RuntimeError::HttpRequestFailed(_)),
            "provider error must not be wrapped as invalid_configuration, got: {error:?}"
        );
        assert_eq!(error.as_code(), "http_request_failed");
        let details = context.sources.get("pg").expect("source must exist");
        let details = details.lock().await;
        assert_eq!(details.info.status, ConnectorStatus::Running);
        assert!(details.handler_tasks.iter().all(|task| !task.is_finished()));
    }

    #[tokio::test]
    async fn given_hanging_state_load_when_shutdown_begins_should_abort_source_start() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind state server");
        let addr = listener.local_addr().expect("local addr");
        let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.expect("accept request");
            let _sent = accepted_tx.send(());
            let _released = release_rx.await;
        });

        let http_config = HttpStateConfig {
            url: format!("http://{addr}/state"),
            ..Default::default()
        };
        let state_factory: Arc<dyn StateStorageFactory> =
            Arc::new(HttpStateFactory::new(&http_config).expect("http state factory"));
        let state_storage = state_factory.storage_for("pg").expect("storage for source");

        let dir = tempfile::TempDir::new().expect("temp dir should be created");
        let metrics = Arc::new(Metrics::init());
        let context = Arc::new(RuntimeContext {
            sinks: crate::manager::sink::SinkManager::new(vec![]),
            sources: SourceManager::new(vec![]),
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
                config: ConnectorsRuntimeConfig::default().iggy,
            }),
            state_factory,
            shutting_down: watch::Sender::new(false),
        });

        let load_task = {
            let context = Arc::clone(&context);
            tokio::spawn(async move {
                load_source_state_until_shutdown("pg", &state_storage, &context).await
            })
        };

        tokio::time::timeout(Duration::from_secs(2), accepted_rx)
            .await
            .expect("state load should reach the server")
            .expect("server should accept the connection");
        context.begin_shutdown();

        let result = tokio::time::timeout(Duration::from_secs(2), load_task)
            .await
            .expect("shutdown must interrupt a hanging source state load promptly")
            .expect("load task should not panic");
        let _released = release_tx.send(());
        server.await.expect("server task should finish");
        assert!(
            matches!(result, Err(RuntimeError::ShuttingDown)),
            "expected ShuttingDown after begin_shutdown, got {result:?}"
        );
    }
}
