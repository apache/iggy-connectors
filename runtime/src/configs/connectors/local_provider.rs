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

use crate::configs::connectors::{
    ConnectorConfig, ConnectorConfigVersionInfo, ConnectorConfigVersions, ConnectorKey,
    ConnectorsConfig, ConnectorsConfigProvider, CreateSinkConfig, CreateSourceConfig, SinkConfig,
    SourceConfig,
};
use crate::error::RuntimeError;
use ::configs::{ConfigProvider, FileConfigProvider, PLUGIN_CONFIG_ENV_SEGMENT, TypedEnvProvider};
use async_trait::async_trait;
use dashmap::DashMap;
use figment::value::Dict;
use figment::{Metadata, Profile, Provider};
use iggy_common::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

const PLUGIN_CONFIG_FORMAT_ENV_SUFFIX: &str = "FORMAT";

#[derive(Eq, PartialEq, Hash, Clone, Debug)]
struct ConnectorId {
    key: String,
    version: u64,
}

impl ConnectorId {
    fn to_filename_key(&self) -> String {
        format!("{}_{}", self.key, self.version)
    }
}

impl From<&ConnectorConfig> for ConnectorId {
    fn from(value: &ConnectorConfig) -> Self {
        match value {
            ConnectorConfig::Sink(config) => Self {
                key: config.key.clone(),
                version: config.version,
            },
            ConnectorConfig::Source(config) => Self {
                key: config.key.clone(),
                version: config.version,
            },
        }
    }
}

#[derive(Clone)]
struct SinkConfigFile {
    config: SinkConfig,
    #[expect(
        dead_code,
        reason = "The version query exposes file creation time when the provider is inspected"
    )]
    created_at: DateTime<Utc>,
    path: String,
}

#[derive(Clone)]
struct SourceConfigFile {
    config: SourceConfig,
    #[expect(
        dead_code,
        reason = "The version query exposes file creation time when the provider is inspected"
    )]
    created_at: DateTime<Utc>,
    path: String,
}

#[derive(Default)]
struct ImportedConfigurations {
    sinks: DashMap<ConnectorId, SinkConfigFile>,
    sources: DashMap<ConnectorId, SourceConfigFile>,
}

impl ImportedConfigurations {
    const fn sinks(&self) -> &DashMap<ConnectorId, SinkConfigFile> {
        &self.sinks
    }

    fn sinks_grouped_by_key(&self) -> HashMap<String, Vec<SinkConfigFile>> {
        let mut grouped: HashMap<String, Vec<SinkConfigFile>> = HashMap::new();
        for entry in &self.sinks {
            let key = entry.key().key.clone();
            grouped.entry(key).or_default().push(entry.value().clone());
        }
        grouped
    }

    const fn sources(&self) -> &DashMap<ConnectorId, SourceConfigFile> {
        &self.sources
    }

    fn sources_grouped_by_key(&self) -> HashMap<String, Vec<SourceConfigFile>> {
        let mut grouped: HashMap<String, Vec<SourceConfigFile>> = HashMap::new();
        for entry in &self.sources {
            let key = entry.key().key.clone();
            grouped.entry(key).or_default().push(entry.value().clone());
        }
        grouped
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ActiveConfigVersions {
    #[serde(default)]
    sinks: HashMap<String, u64>,
    #[serde(default)]
    sources: HashMap<String, u64>,
}

pub trait ProviderState {}

pub struct Created {}

impl ProviderState for Created {}

#[derive(Default)]
struct InitializedState {
    connectors_config: ImportedConfigurations,
    /// Held by every change of a stored config or of `.active_versions.toml`,
    /// so that two API requests cannot pick the same version, overwrite each
    /// other's file or drop each other's selection. A change takes it before
    /// `spawn_blocking` and moves it into the blocking task, so a queued change
    /// holds no blocking thread and cancelling the async caller cannot split
    /// the disk and cache updates. A read of the active version holds it too,
    /// so it never sees a selection that a failing change is about to restore.
    changes: Arc<Mutex<()>>,
}

#[derive(Default)]
pub struct Initialized {
    inner: Arc<InitializedState>,
}

impl ProviderState for Initialized {}

pub struct LocalConnectorsConfigProvider<S: ProviderState> {
    config_dir: String,
    state: S,
}

impl LocalConnectorsConfigProvider<Created> {
    pub fn new(config_dir: &str) -> Self {
        Self {
            config_dir: config_dir.to_owned(),
            state: Created {},
        }
    }

    pub async fn init(&self) -> Result<LocalConnectorsConfigProvider<Initialized>, RuntimeError> {
        if self.config_dir.is_empty() {
            return Err(RuntimeError::InvalidConfiguration(
                "Connectors configuration directory not provided".to_string(),
            ));
        }
        if !std::fs::exists(&self.config_dir)? {
            warn!(
                "Connectors configuration directory does not exist: {}",
                self.config_dir
            );
            std::fs::create_dir_all(&self.config_dir)?;
            return Ok(LocalConnectorsConfigProvider {
                config_dir: self.config_dir.clone(),
                state: Initialized::default(),
            });
        }

        let sinks: DashMap<ConnectorId, SinkConfigFile> = DashMap::new();
        let sources: DashMap<ConnectorId, SourceConfigFile> = DashMap::new();
        let cwd = std::env::current_dir()
            .map_or_else(|_| "unknown".to_string(), |path| path.display().to_string());
        info!(
            "Loading connectors configuration from: {}, current directory: {cwd}",
            self.config_dir
        );
        let entries = std::fs::read_dir(&self.config_dir)?;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                if path.extension().and_then(|ext| ext.to_str()) != Some("toml") {
                    debug!("Skipping non-TOML file: {}", path.display());
                    continue;
                }

                if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
                    if file_name.starts_with('.') {
                        debug!("Skipping hidden file: {}", path.display());
                        continue;
                    }
                    let file_name_lower = file_name.to_lowercase();
                    if file_name_lower == "cargo.toml" {
                        debug!("Skipping Cargo.toml: {}", path.display());
                        continue;
                    }
                }

                Self::load_file(&entry, &path, &sinks, &sources).await?;
            }
        }
        Ok(LocalConnectorsConfigProvider {
            config_dir: self.config_dir.clone(),
            state: Initialized {
                inner: Arc::new(InitializedState {
                    connectors_config: ImportedConfigurations { sinks, sources },
                    changes: Arc::new(Mutex::new(())),
                }),
            },
        })
    }

    async fn load_file(
        entry: &std::fs::DirEntry,
        path: &Path,
        sinks: &DashMap<ConnectorId, SinkConfigFile>,
        sources: &DashMap<ConnectorId, SourceConfigFile>,
    ) -> Result<(), RuntimeError> {
        info!("Loading connector configuration from: {}", path.display());
        let base_config = Self::read_base_config(path)?;
        debug!("Loaded base configuration: {:?}", base_config);
        let path = path
            .to_str()
            .ok_or_else(|| {
                RuntimeError::InvalidConfiguration(format!(
                    "Non-UTF8 connector config path: {}",
                    path.display()
                ))
            })?
            .to_string();
        let connector_config: ConnectorConfig =
            Self::create_file_config_provider(path.clone(), &base_config)
                .load_config()
                .await
                .map_err(|e| {
                    RuntimeError::InvalidConfiguration(format!(
                        "Failed to load connector configuration from '{path}': {e}"
                    ))
                })?;

        let metadata = entry.metadata()?;
        let created_at: DateTime<Utc> = metadata
            .created()
            .or_else(|_| metadata.modified())
            .map_or_else(
                |_| {
                    warn!(
                        "Could not read created or modified time for '{path}', using current time",
                    );
                    Utc::now()
                },
                Into::into,
            );
        let connector_id: ConnectorId = (&connector_config).into();
        let version = connector_config.version();
        Self::reject_conflicting_identity_overrides(&base_config, version, &path, |name| {
            std::env::var(name).ok()
        })?;

        match connector_config {
            ConnectorConfig::Sink(mut sink_config) => {
                Self::apply_plugin_config_env_overrides(
                    &mut sink_config.plugin_config,
                    &base_config,
                );
                let _: Option<_> = sinks.insert(
                    connector_id,
                    SinkConfigFile {
                        config: sink_config,
                        created_at,
                        path,
                    },
                );
            }
            ConnectorConfig::Source(mut source_config) => {
                Self::apply_plugin_config_env_overrides(
                    &mut source_config.plugin_config,
                    &base_config,
                );
                let _: Option<_> = sources.insert(
                    connector_id,
                    SourceConfigFile {
                        config: source_config,
                        created_at,
                        path,
                    },
                );
            }
        }

        info!(
            "Loaded connector configuration with key: {}, version: {}, created at {}",
            base_config.key(),
            version,
            created_at.to_rfc3339()
        );
        Ok(())
    }
}

impl LocalConnectorsConfigProvider<Initialized> {
    fn active_versions_file_path(&self) -> String {
        active_versions_path_in(&self.config_dir)
    }

    async fn load_active_versions(&self) -> ActiveConfigVersions {
        let path = self.active_versions_file_path();
        match tokio::fs::read(&path).await {
            Ok(data) => toml::from_slice(&data).unwrap_or_else(|err| {
                warn!(
                    "Failed to parse active versions file '{}': {}",
                    path,
                    err.message()
                );
                ActiveConfigVersions::default()
            }),
            Err(err) if err.kind() == ErrorKind::NotFound => ActiveConfigVersions::default(),
            Err(err) => {
                warn!("Failed to read active versions file '{}': {}", path, err);
                ActiveConfigVersions::default()
            }
        }
    }

    /// Runs a serialized storage mutation on the blocking pool so file and
    /// directory syncs never stall a Tokio worker and caller cancellation
    /// cannot split disk and cache updates.
    async fn run_blocking_change<T: Send + 'static>(
        &self,
        change: impl FnOnce(&str, &ImportedConfigurations) -> Result<T, RuntimeError> + Send + 'static,
    ) -> Result<T, RuntimeError> {
        let config_dir = self.config_dir.clone();
        let state = Arc::clone(&self.state.inner);
        let change_guard = Arc::clone(&state.changes).lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let result = change(&config_dir, &state.connectors_config);
            drop(change_guard);
            result
        })
        .await
        .map_err(|err| {
            RuntimeError::IoError(io::Error::other(format!(
                "Connector config storage task failed: {err}"
            )))
        })?
    }

    async fn create_sink_config_with_sync(
        &self,
        key: &ConnectorKey,
        cmd: CreateSinkConfig,
        sync_dir: impl Fn(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<SinkConfig, RuntimeError> {
        let key = key.clone();
        self.run_blocking_change(move |config_dir, connectors_config| {
            let sinks = connectors_config.sinks();
            let next_version = sinks
                .iter()
                .filter(|entry| entry.key().key == key.as_str())
                .max_by_key(|entry| entry.config.version)
                .map_or(0, |entry| entry.config.version + 1);

            let config = cmd.into_sink_config(&key, next_version);
            let connector_config = ConnectorConfig::Sink(config.clone());
            let connector_id: ConnectorId = (&connector_config).into();

            let path = format!("{config_dir}/sink_{}.toml", connector_id.to_filename_key());
            let contents = toml::to_string(&connector_config)
                .map_err(|_| RuntimeError::CannotConvertConfiguration)?;
            write_new_file_without_dir_sync(Path::new(&path), |file| {
                file.write_all(contents.as_bytes())
            })?;
            // The rename has succeeded, so update the cache before syncing the
            // directory to keep in-memory state consistent if the sync fails.
            let _: Option<_> = sinks.insert(
                connector_id,
                SinkConfigFile {
                    config: config.clone(),
                    created_at: Utc::now(),
                    path: path.clone(),
                },
            );
            sync_parent_dir_with(Path::new(&path), &sync_dir, "Saved")?;

            Ok(config)
        })
        .await
    }

    async fn create_source_config_with_sync(
        &self,
        key: &ConnectorKey,
        cmd: CreateSourceConfig,
        sync_dir: impl Fn(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<SourceConfig, RuntimeError> {
        let key = key.clone();
        self.run_blocking_change(move |config_dir, connectors_config| {
            let sources = connectors_config.sources();
            let next_version = sources
                .iter()
                .filter(|entry| entry.key().key == key.as_str())
                .max_by_key(|entry| entry.config.version)
                .map_or(0, |entry| entry.config.version + 1);

            let config = cmd.into_source_config(&key, next_version);
            let connector_config = ConnectorConfig::Source(config.clone());
            let connector_id: ConnectorId = (&connector_config).into();

            let path = format!(
                "{config_dir}/source_{}.toml",
                connector_id.to_filename_key()
            );
            let contents = toml::to_string(&connector_config)
                .map_err(|_| RuntimeError::CannotConvertConfiguration)?;
            write_new_file_without_dir_sync(Path::new(&path), |file| {
                file.write_all(contents.as_bytes())
            })?;
            let _: Option<_> = sources.insert(
                connector_id,
                SourceConfigFile {
                    config: config.clone(),
                    created_at: Utc::now(),
                    path: path.clone(),
                },
            );
            sync_parent_dir_with(Path::new(&path), &sync_dir, "Saved")?;

            Ok(config)
        })
        .await
    }

    async fn set_active_sink_version_with_sync(
        &self,
        key: &str,
        version: u64,
        sync_dir: impl Fn(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<(), RuntimeError> {
        let key = key.to_owned();
        self.run_blocking_change(move |config_dir, connectors_config| {
            let connector_id = ConnectorId {
                key: key.clone(),
                version,
            };
            if connectors_config.sinks().get(&connector_id).is_none() {
                return Err(RuntimeError::SinkConfigNotFound(key, version));
            }
            update_active_versions_blocking(config_dir, &sync_dir, |active_versions| {
                let _: Option<_> = active_versions.sinks.insert(key, version);
            })
        })
        .await
    }

    async fn set_active_source_version_with_sync(
        &self,
        key: &str,
        version: u64,
        sync_dir: impl Fn(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<(), RuntimeError> {
        let key = key.to_owned();
        self.run_blocking_change(move |config_dir, connectors_config| {
            let connector_id = ConnectorId {
                key: key.clone(),
                version,
            };
            if connectors_config.sources().get(&connector_id).is_none() {
                return Err(RuntimeError::SourceConfigNotFound(key, version));
            }
            update_active_versions_blocking(config_dir, &sync_dir, |active_versions| {
                let _: Option<_> = active_versions.sources.insert(key, version);
            })
        })
        .await
    }

    async fn delete_sink_config_with_sync(
        &self,
        key: &str,
        version: Option<u64>,
        sync_dir: impl Fn(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<(), RuntimeError> {
        debug!("Deleting sink config: {}@{:?}", &key, &version);
        let key = key.to_owned();
        self.run_blocking_change(move |config_dir, connectors_config| {
            let sinks = connectors_config.sinks();
            let active_path = PathBuf::from(active_versions_path_in(config_dir));
            let previous_versions = load_active_versions_strict(&active_path)?;

            let version_to_delete = version
                .or_else(|| previous_versions.sinks.get(&key).copied())
                .ok_or_else(|| RuntimeError::SinkConfigNotFound(key.clone(), 0))?;

            let connector_id = ConnectorId {
                key: key.clone(),
                version: version_to_delete,
            };

            let config_file = sinks
                .get(&connector_id)
                .ok_or_else(|| RuntimeError::SinkConfigNotFound(key.clone(), version_to_delete))?
                .value()
                .clone();

            let latest_version = sinks
                .iter()
                .filter(|entry| entry.key().key == key && entry.key().version != version_to_delete)
                .map(|entry| entry.key().version)
                .max();
            let mut updated_versions = previous_versions.clone();
            match latest_version {
                None => {
                    let _: Option<_> = updated_versions.sinks.remove(&key);
                }
                Some(latest)
                    if Some(version_to_delete) == updated_versions.sinks.get(&key).copied() =>
                {
                    let _: Option<_> = updated_versions.sinks.insert(key.clone(), latest);
                }
                Some(_) => {}
            }
            let selection_changed = updated_versions != previous_versions;
            // Saved first, so that a failed save leaves the config in place
            // rather than a selection naming a version that is gone.
            if selection_changed {
                replace_active_versions_blocking(
                    &active_path,
                    &previous_versions,
                    &updated_versions,
                    &sync_dir,
                )?;
            }

            let config_path = Path::new(&config_file.path);
            match std::fs::remove_file(config_path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    debug!(
                        "Sink config file '{}' was already absent during delete; treating as removed.",
                        config_path.display()
                    );
                }
                Err(remove_err) => {
                    if selection_changed {
                        restore_active_versions_blocking(
                            &active_path,
                            &previous_versions,
                            &sync_dir,
                        );
                    }
                    return Err(remove_err.into());
                }
            }

            let _: Option<_> = sinks.remove(&connector_id);
            sync_parent_dir_with(config_path, &sync_dir, "Deleted")?;
            debug!("Deleted sink configuration: {}@{:?}", &key, &version);
            Ok(())
        })
        .await
    }

    async fn delete_source_config_with_sync(
        &self,
        key: &str,
        version: Option<u64>,
        sync_dir: impl Fn(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<(), RuntimeError> {
        debug!("Deleting source config: {}@{:?}", &key, &version);
        let key = key.to_owned();
        self.run_blocking_change(move |config_dir, connectors_config| {
            let sources = connectors_config.sources();
            let active_path = PathBuf::from(active_versions_path_in(config_dir));
            let previous_versions = load_active_versions_strict(&active_path)?;

            let version_to_delete = version
                .or_else(|| previous_versions.sources.get(&key).copied())
                .ok_or_else(|| RuntimeError::SourceConfigNotFound(key.clone(), 0))?;

            let connector_id = ConnectorId {
                key: key.clone(),
                version: version_to_delete,
            };

            let config_file = sources
                .get(&connector_id)
                .ok_or_else(|| RuntimeError::SourceConfigNotFound(key.clone(), version_to_delete))?
                .value()
                .clone();

            let latest_version = sources
                .iter()
                .filter(|entry| entry.key().key == key && entry.key().version != version_to_delete)
                .map(|entry| entry.key().version)
                .max();
            let mut updated_versions = previous_versions.clone();
            match latest_version {
                None => {
                    let _: Option<_> = updated_versions.sources.remove(&key);
                }
                Some(latest)
                    if Some(version_to_delete) == updated_versions.sources.get(&key).copied() =>
                {
                    let _: Option<_> = updated_versions.sources.insert(key.clone(), latest);
                }
                Some(_) => {}
            }
            let selection_changed = updated_versions != previous_versions;
            if selection_changed {
                replace_active_versions_blocking(
                    &active_path,
                    &previous_versions,
                    &updated_versions,
                    &sync_dir,
                )?;
            }

            let config_path = Path::new(&config_file.path);
            match std::fs::remove_file(config_path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    debug!(
                        "Source config file '{}' was already absent during delete; treating as removed.",
                        config_path.display()
                    );
                }
                Err(remove_err) => {
                    if selection_changed {
                        restore_active_versions_blocking(
                            &active_path,
                            &previous_versions,
                            &sync_dir,
                        );
                    }
                    return Err(remove_err.into());
                }
            }

            let _: Option<_> = sources.remove(&connector_id);
            sync_parent_dir_with(config_path, &sync_dir, "Deleted")?;
            debug!("Deleted source configuration: {}@{:?}", &key, &version);
            Ok(())
        })
        .await
    }
}

fn active_versions_path_in(config_dir: &str) -> String {
    format!("{config_dir}/.active_versions.toml")
}

/// Reads `.active_versions.toml` strictly for mutation paths. Starts empty only
/// when the file does not exist, so a read or parse error cannot overwrite and
/// erase other connectors' selections.
fn load_active_versions_strict(path: &Path) -> Result<ActiveConfigVersions, RuntimeError> {
    match std::fs::read(path) {
        Ok(data) => toml::from_slice(&data).map_err(|err| {
            RuntimeError::IoError(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "Failed to parse active versions file '{}': {}",
                    path.display(),
                    err.message()
                ),
            ))
        }),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(ActiveConfigVersions::default()),
        Err(err) => Err(RuntimeError::IoError(err)),
    }
}

fn update_active_versions_blocking(
    config_dir: &str,
    sync_dir: &impl Fn(&Path) -> io::Result<()>,
    update: impl FnOnce(&mut ActiveConfigVersions),
) -> Result<(), RuntimeError> {
    let path = PathBuf::from(active_versions_path_in(config_dir));
    let mut versions = load_active_versions_strict(&path)?;
    update(&mut versions);
    save_active_versions_blocking(&path, &versions, sync_dir)
}

/// Saves `updated` over the selection that holds `previous`, and puts
/// `previous` back if the save fails. The rename can succeed before the
/// directory sync fails, and a delete retried without `version` would then
/// read the fallback as the selection and delete it too.
fn replace_active_versions_blocking(
    path: &Path,
    previous: &ActiveConfigVersions,
    updated: &ActiveConfigVersions,
    sync_dir: &impl Fn(&Path) -> io::Result<()>,
) -> Result<(), RuntimeError> {
    save_active_versions_blocking(path, updated, sync_dir)
        .inspect_err(|_| restore_active_versions_blocking(path, previous, sync_dir))
}

fn restore_active_versions_blocking(
    path: &Path,
    previous: &ActiveConfigVersions,
    sync_dir: &impl Fn(&Path) -> io::Result<()>,
) {
    if let Err(restore_err) = save_active_versions_blocking(path, previous, sync_dir) {
        warn!(
            "Failed to restore active versions in '{}' after a failed delete: {restore_err}",
            path.display()
        );
    }
}

/// Renames a temporary file over the selection, so a concurrent read
/// gets the old or the new file, never a partial one.
fn save_active_versions_blocking(
    path: &Path,
    versions: &ActiveConfigVersions,
    sync_dir: &impl Fn(&Path) -> io::Result<()>,
) -> Result<(), RuntimeError> {
    let content = toml::to_string(versions).map_err(|err| {
        RuntimeError::IoError(io::Error::new(
            ErrorKind::InvalidData,
            format!("Failed to serialize active versions: {err}"),
        ))
    })?;
    write_file_without_dir_sync(path, |file| file.write_all(content.as_bytes()))?;
    sync_parent_dir_with(path, sync_dir, "Saved")?;
    Ok(())
}

impl<S: ProviderState> LocalConnectorsConfigProvider<S> {
    fn create_file_config_provider(
        path: String,
        base_config: &BaseConnectorConfig,
    ) -> FileConfigProvider<ConnectorEnvProvider> {
        FileConfigProvider::new(
            path,
            ConnectorEnvProvider::with_connector_base_config(base_config),
            false,
            None,
        )
    }

    fn read_base_config(path: &Path) -> Result<BaseConnectorConfig, RuntimeError> {
        let config_data = std::fs::read(path)?;
        toml::from_slice(&config_data).map_err(|err| {
            RuntimeError::InvalidConfiguration(format!(
                "parsing TOML file '{}' raised an error: {}",
                path.display(),
                err.message()
            ))
        })
    }

    /// `KEY` and `VERSION` no longer come from the environment. An override that
    /// differs from the file would silently select another checkpoint (sources)
    /// or consumer group (sinks) on upgrade, so fail instead of ignoring it.
    fn reject_conflicting_identity_overrides(
        base_config: &BaseConnectorConfig,
        version: u64,
        path: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<(), RuntimeError> {
        let key = base_config.key();
        let prefix = connector_env_prefix(
            &base_config.connector_type().to_uppercase(),
            &key.to_uppercase(),
        );
        for (suffix, file_value) in [("KEY", key.to_owned()), ("VERSION", version.to_string())] {
            let name = format!("{prefix}{suffix}");
            if let Some(value) = env(&name)
                && value != file_value
            {
                return Err(RuntimeError::InvalidConfiguration(format!(
                    "Environment variable '{name}' is set to '{value}' but '{path}' defines {} '{file_value}'. \
                     Connector key and version can no longer be overridden from the environment: \
                     remove '{name}', or put the value in the config file (a new key or version \
                     starts without the previous state).",
                    suffix.to_lowercase()
                )));
            }
        }
        Ok(())
    }

    fn apply_plugin_config_env_overrides(
        plugin_config: &mut Option<serde_json::Value>,
        base_config: &BaseConnectorConfig,
    ) {
        let connector_type = base_config.connector_type().to_uppercase();
        let key = base_config.key().to_uppercase();
        let prefix = format!(
            "{}{PLUGIN_CONFIG_ENV_SEGMENT}",
            connector_env_prefix(&connector_type, &key)
        );

        for (env_key, env_value) in std::env::vars() {
            let env_key_upper = env_key.to_uppercase();
            if !env_key_upper.starts_with(&prefix) {
                continue;
            }

            let field_path = &env_key_upper[prefix.len()..];
            // ConfigEnv handles plugin_config_format on the connector itself.
            if field_path == PLUGIN_CONFIG_FORMAT_ENV_SUFFIX {
                continue;
            }
            let field_name = field_path.to_lowercase();
            let parsed_value = ::configs::parse_env_value_to_json(&env_value);

            let config = plugin_config.get_or_insert_with(|| serde_json::json!({}));
            if let serde_json::Value::Object(map) = config {
                let _: Option<_> = map.insert(field_name, parsed_value);
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum BaseConnectorConfig {
    Sink { key: String },
    Source { key: String },
}

impl BaseConnectorConfig {
    pub(crate) fn key(&self) -> &str {
        match self {
            Self::Sink { key, .. } | Self::Source { key, .. } => key,
        }
    }

    pub(crate) const fn connector_type(&self) -> &str {
        match self {
            Self::Sink { .. } => "sink",
            Self::Source { .. } => "source",
        }
    }
}

/// Builds the env-var prefix a connector's config and plugin-config overrides
/// are matched against: `IGGY_CONNECTORS_{TYPE}_{KEY}_`. `connector_type` and
/// `key` are expected uppercased, as `BaseConnectorConfig`'s callers already
/// do. Shared by the runtime's actual override lookup here and by
/// `--list-config-env-vars`'s listing in `main.rs` (passing the literal
/// `<KEY>` as the key), so the two can't drift apart on the prefix the
/// connectors runtime actually reads.
pub fn connector_env_prefix(connector_type: &str, key: &str) -> String {
    format!(
        "{}{connector_type}_{key}_",
        crate::configs::runtime::ConnectorsRuntimeConfig::ENV_PREFIX
    )
}

#[async_trait]
impl ConnectorsConfigProvider for LocalConnectorsConfigProvider<Initialized> {
    async fn create_sink_config(
        &self,
        key: &ConnectorKey,
        cmd: CreateSinkConfig,
    ) -> Result<SinkConfig, RuntimeError> {
        self.create_sink_config_with_sync(key, cmd, sync_parent_dir)
            .await
    }

    async fn create_source_config(
        &self,
        key: &ConnectorKey,
        cmd: CreateSourceConfig,
    ) -> Result<SourceConfig, RuntimeError> {
        self.create_source_config_with_sync(key, cmd, sync_parent_dir)
            .await
    }

    async fn get_active_configs(&self) -> Result<ConnectorsConfig, RuntimeError> {
        let all_configs = &self.state.inner.connectors_config;
        let active_versions = self.load_active_versions().await;

        let sinks = all_configs
            .sinks_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sinks.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| (key.clone(), config_file.config.clone()))
            })
            .collect();

        let sources = all_configs
            .sources_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sources.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| (key.clone(), config_file.config.clone()))
            })
            .collect();

        Ok(ConnectorsConfig::new(sinks, sources))
    }

    async fn get_active_configs_versions(&self) -> Result<ConnectorConfigVersions, RuntimeError> {
        let all_configs = &self.state.inner.connectors_config;
        let active_versions = self.load_active_versions().await;

        let sinks = all_configs
            .sinks_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sinks.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| ConnectorConfigVersionInfo {
                    version: config_file.config.version,
                    created_at: config_file.created_at,
                })
                .map(|config| (key.clone(), config))
            })
            .collect();

        let sources = all_configs
            .sources_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sources.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| ConnectorConfigVersionInfo {
                    version: config_file.config.version,
                    created_at: config_file.created_at,
                })
                .map(|config| (key.clone(), config))
            })
            .collect();

        Ok(ConnectorConfigVersions { sinks, sources })
    }

    async fn set_active_sink_version(&self, key: &str, version: u64) -> Result<(), RuntimeError> {
        self.set_active_sink_version_with_sync(key, version, sync_parent_dir)
            .await
    }

    async fn set_active_source_version(&self, key: &str, version: u64) -> Result<(), RuntimeError> {
        self.set_active_source_version_with_sync(key, version, sync_parent_dir)
            .await
    }

    async fn get_sink_configs(&self, key: &str) -> Result<Vec<SinkConfig>, RuntimeError> {
        Ok(self
            .state
            .inner
            .connectors_config
            .sinks_grouped_by_key()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|config_file| config_file.config)
            .collect())
    }

    async fn get_sink_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<Option<SinkConfig>, RuntimeError> {
        let sinks = self.state.inner.connectors_config.sinks();
        let _change_guard = self.state.inner.changes.lock().await;
        let version = match version {
            Some(version) => Some(version),
            None => active_version(
                self.load_active_versions().await.sinks.get(key).copied(),
                sinks
                    .iter()
                    .filter(|entry| entry.key().key == key)
                    .map(|entry| entry.key().version),
            ),
        };
        let Some(version) = version else {
            return Ok(None);
        };
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        Ok(sinks.get(&connector_id).map(|entry| entry.config.clone()))
    }

    async fn get_source_configs(&self, key: &str) -> Result<Vec<SourceConfig>, RuntimeError> {
        Ok(self
            .state
            .inner
            .connectors_config
            .sources_grouped_by_key()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|config_file| config_file.config)
            .collect())
    }

    async fn get_source_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<Option<SourceConfig>, RuntimeError> {
        let sources = self.state.inner.connectors_config.sources();
        let _change_guard = self.state.inner.changes.lock().await;
        let version = match version {
            Some(version) => Some(version),
            None => active_version(
                self.load_active_versions().await.sources.get(key).copied(),
                sources
                    .iter()
                    .filter(|entry| entry.key().key == key)
                    .map(|entry| entry.key().version),
            ),
        };
        let Some(version) = version else {
            return Ok(None);
        };
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        Ok(sources.get(&connector_id).map(|entry| entry.config.clone()))
    }

    async fn delete_sink_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<(), RuntimeError> {
        self.delete_sink_config_with_sync(key, version, sync_parent_dir)
            .await
    }

    async fn delete_source_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<(), RuntimeError> {
        self.delete_source_config_with_sync(key, version, sync_parent_dir)
            .await
    }
}

/// The config file of the active version in one key group, see `active_version`.
fn active_config_file<T>(
    config_files: &[T],
    saved: Option<u64>,
    version_of: impl Fn(&T) -> u64,
) -> Option<&T> {
    let version = active_version(saved, config_files.iter().map(&version_of))?;
    config_files
        .iter()
        .find(|config_file| version_of(config_file) == version)
}

/// The version that a start of the runtime and a connector restart both run:
/// the saved selection, or the highest of `versions` when none is saved.
fn active_version(saved: Option<u64>, versions: impl Iterator<Item = u64>) -> Option<u64> {
    saved.or_else(|| versions.max())
}

/// Writes a new config file without replacing an existing file and leaves the
/// parent directory sync to the caller so the cache can be updated right after
/// the rename.
fn write_new_file_without_dir_sync(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    // The rename below replaces a file, so the check stands in for
    // create-new. Every writer of the directory holds the change lock.
    if path.try_exists()? {
        return Err(io::Error::new(
            ErrorKind::AlreadyExists,
            format!("{} already exists", path.display()),
        ));
    }
    write_file_without_dir_sync(path, write)
}

#[cfg(test)]
fn write_new_file_with(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    write_new_file_without_dir_sync(path, write)?;
    sync_parent_dir(path)
}

/// Writes `path` through a temporary file in the same directory, so that
/// a crash or a failed write leaves the old file or the complete new one.
/// The temporary name is hidden and does not end in `.toml`, so the
/// discovery walk skips a leftover.
fn write_file_without_dir_sync(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let temp_path = temp_path_for(path);
    if let Err(error) = write_and_rename(&temp_path, path, write) {
        if let Err(cleanup_error) = std::fs::remove_file(&temp_path)
            && cleanup_error.kind() != ErrorKind::NotFound
        {
            warn!(
                "Failed to remove temporary file: {}. {cleanup_error}",
                temp_path.display()
            );
        }
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
fn write_file_with(path: &Path, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    write_file_without_dir_sync(path, write)?;
    sync_parent_dir(path)
}

fn sync_parent_dir_with(
    path: &Path,
    sync_dir: &impl Fn(&Path) -> io::Result<()>,
    action: &str,
) -> io::Result<()> {
    sync_dir(path).inspect_err(|error| {
        warn!(
            "{action} {} but could not sync its directory, so the change may not survive a power loss. {error}",
            path.display()
        );
    })
}

fn write_and_rename(
    temp_path: &Path,
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let mut file = File::create(temp_path)?;
    write(&mut file)?;
    file.sync_all()?;
    // Closed first, because Windows cannot rename a file that is open.
    drop(file);
    std::fs::rename(temp_path, path)
}

fn temp_path_for(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .map_or_default(|name| name.to_string_lossy());
    path.with_file_name(format!(".{}.tmp", file_name.trim_start_matches('.')))
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> io::Result<()> {
    match path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        Some(parent) => File::open(parent)?.sync_all(),
        None => Ok(()),
    }
}

#[cfg(not(unix))]
const fn sync_parent_dir(_path: &Path) -> io::Result<()> {
    // Directory fsync is POSIX-only.
    Ok(())
}

#[derive(Debug, Clone)]
pub enum ConnectorEnvProvider {
    Sink {
        connector_name: String,
        provider: TypedEnvProvider<SinkConfig>,
    },
    Source {
        connector_name: String,
        provider: TypedEnvProvider<SourceConfig>,
    },
}

impl ConnectorEnvProvider {
    fn with_connector_base_config(base_config: &BaseConnectorConfig) -> Self {
        let connector_type = base_config.connector_type().to_uppercase();
        let key = base_config.key().to_uppercase();
        let prefix = connector_env_prefix(&connector_type, &key);
        let connector_name = base_config.key().to_owned();

        match base_config {
            BaseConnectorConfig::Sink { .. } => Self::Sink {
                connector_name,
                provider: TypedEnvProvider::with_runtime_prefix(&prefix, &[]),
            },
            BaseConnectorConfig::Source { .. } => Self::Source {
                connector_name,
                provider: TypedEnvProvider::with_runtime_prefix(&prefix, &[]),
            },
        }
    }
}

impl Provider for ConnectorEnvProvider {
    fn metadata(&self) -> Metadata {
        let name = match self {
            Self::Sink { connector_name, .. } | Self::Source { connector_name, .. } => {
                connector_name
            }
        };
        Metadata::named(format!("iggy-connectors-{name}-config"))
    }

    fn data(&self) -> Result<figment::value::Map<Profile, Dict>, figment::Error> {
        match self {
            Self::Sink { provider, .. } => provider
                .deserialize_with_runtime_prefix()
                .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}"))),
            Self::Source { provider, .. } => provider
                .deserialize_with_runtime_prefix()
                .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}"))),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use std::process::Command;
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use tempfile::TempDir;

    use super::*;
    use crate::api::error::ApiError;
    use crate::configs::connectors::ConfigFormat;

    const VERSIONED_KEY: &str = "versioned";

    #[tokio::test]
    async fn given_valid_key_when_creating_source_config_should_write_prefixed_file() {
        let dir = TempDir::new().unwrap();
        let provider = LocalConnectorsConfigProvider::new(dir.path().to_str().unwrap())
            .init()
            .await
            .unwrap();
        let key: ConnectorKey = "random".parse().unwrap();

        let config = provider
            .create_source_config(&key, CreateSourceConfig::default())
            .await
            .unwrap();

        assert_eq!(config.key, "random");
        assert_eq!(config.version, 0);
        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["source_random_0.toml"]);
    }

    #[tokio::test]
    async fn given_older_active_version_when_read_without_version_should_return_active() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1, 2]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(VERSIONED_KEY, 0)
            .await
            .expect("Sink version 0 should be activated");
        provider
            .set_active_source_version(VERSIONED_KEY, 1)
            .await
            .expect("Source version 1 should be activated");

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;
        let active_configs = provider
            .get_active_configs()
            .await
            .expect("Active configs should load");
        let pinned_sink = provider
            .get_sink_config(VERSIONED_KEY, Some(2))
            .await
            .expect("Sink config lookup should succeed");
        let pinned_source = provider
            .get_source_config(VERSIONED_KEY, Some(2))
            .await
            .expect("Source config lookup should succeed");

        assert_eq!(sink.map(|config| config.version), Some(0));
        assert_eq!(source.map(|config| config.version), Some(1));
        assert_eq!(
            active_configs
                .sinks()
                .get(VERSIONED_KEY)
                .map(|config| config.version),
            Some(0)
        );
        assert_eq!(
            active_configs
                .sources()
                .get(VERSIONED_KEY)
                .map(|config| config.version),
            Some(1)
        );
        assert_eq!(pinned_sink.map(|config| config.version), Some(2));
        assert_eq!(pinned_source.map(|config| config.version), Some(2));
    }

    #[tokio::test]
    async fn given_unusable_active_versions_when_read_without_version_should_return_highest() {
        let unparsable = "sinks = 7\n";
        let other_keys_only = "[sinks]\nother = 0\n\n[sources]\nother = 0\n";
        for active_versions in [unparsable, other_keys_only] {
            let dir = TempDir::new().expect("Config directory should be created");
            write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
            std::fs::write(dir.path().join(".active_versions.toml"), active_versions)
                .expect("Active versions should be written");
            let provider = init_provider(dir.path()).await;

            let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

            assert_eq!(
                sink.map(|config| config.version),
                Some(1),
                "{active_versions}"
            );
            assert_eq!(
                source.map(|config| config.version),
                Some(1),
                "{active_versions}"
            );
        }
    }

    #[tokio::test]
    async fn given_active_version_when_higher_version_created_should_keep_active() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(VERSIONED_KEY, 0)
            .await
            .expect("Sink version 0 should be activated");
        provider
            .set_active_source_version(VERSIONED_KEY, 0)
            .await
            .expect("Source version 0 should be activated");
        let key: ConnectorKey = VERSIONED_KEY.parse().expect("Key should be valid");
        let created_sink = provider
            .create_sink_config(&key, CreateSinkConfig::default())
            .await
            .expect("Sink config should be created");
        let created_source = provider
            .create_source_config(&key, CreateSourceConfig::default())
            .await
            .expect("Source config should be created");

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

        assert_eq!(created_sink.version, 1);
        assert_eq!(created_source.version, 1);
        assert_eq!(sink.map(|config| config.version), Some(0));
        assert_eq!(source.map(|config| config.version), Some(0));
    }

    #[tokio::test]
    async fn given_deleted_active_version_when_read_without_version_should_return_highest() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1, 2]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(VERSIONED_KEY, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(VERSIONED_KEY, 1)
            .await
            .expect("Source version 1 should be activated");
        provider
            .delete_sink_config(VERSIONED_KEY, Some(1))
            .await
            .expect("Sink version 1 should be deleted");
        provider
            .delete_source_config(VERSIONED_KEY, Some(1))
            .await
            .expect("Source version 1 should be deleted");

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

        assert_eq!(sink.map(|config| config.version), Some(2));
        assert_eq!(source.map(|config| config.version), Some(2));
    }

    #[tokio::test]
    async fn given_no_active_version_when_read_without_version_should_return_highest() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        let provider = init_provider(dir.path()).await;

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

        assert_eq!(sink.map(|config| config.version), Some(1));
        assert_eq!(source.map(|config| config.version), Some(1));
    }

    #[tokio::test]
    async fn given_missing_active_version_when_read_without_version_should_return_none() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        std::fs::write(
            dir.path().join(".active_versions.toml"),
            format!("[sinks]\n{VERSIONED_KEY} = 5\n\n[sources]\n{VERSIONED_KEY} = 5\n"),
        )
        .expect("Active versions should be written");
        let provider = init_provider(dir.path()).await;

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;
        let active_configs = provider
            .get_active_configs()
            .await
            .expect("Active configs should load");

        assert!(sink.is_none(), "{sink:?}");
        assert!(source.is_none(), "{source:?}");
        assert!(active_configs.sinks().is_empty());
        assert!(active_configs.sources().is_empty());
    }

    #[tokio::test]
    async fn given_concurrent_selections_when_saved_should_keep_each() {
        let dir = TempDir::new().expect("Config directory should be created");
        let keys: Vec<String> = (0..8)
            .map(|index| format!("{VERSIONED_KEY}_{index}"))
            .collect();
        for key in &keys {
            write_connector_versions(dir.path(), key, &[0, 1]);
        }
        let provider = init_provider(dir.path()).await;

        let selections = keys
            .iter()
            .map(|key| provider.set_active_sink_version(key, 0));
        for result in futures::future::join_all(selections).await {
            result.expect("Sink version 0 should be activated");
        }

        for key in &keys {
            let sink = provider
                .get_sink_config(key, None)
                .await
                .expect("Sink config lookup should succeed");
            assert_eq!(sink.map(|config| config.version), Some(0), "{key}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn given_selection_rewritten_when_read_concurrently_should_return_saved_version() {
        const OTHER_KEY: &str = "other";
        const REWRITES: u64 = 100;
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        write_connector_versions(dir.path(), OTHER_KEY, &[0, 1]);
        let provider = Arc::new(init_provider(dir.path()).await);
        provider
            .set_active_sink_version(VERSIONED_KEY, 0)
            .await
            .expect("Sink version 0 should be activated");

        let writer = {
            let provider = Arc::clone(&provider);
            tokio::spawn(async move {
                for round in 0..REWRITES {
                    provider
                        .set_active_sink_version(OTHER_KEY, round % 2)
                        .await
                        .expect("Other sink version should be activated");
                }
            })
        };
        while !writer.is_finished() {
            let sink = provider
                .get_sink_config(VERSIONED_KEY, None)
                .await
                .expect("Sink config lookup should succeed");
            assert_eq!(sink.map(|config| config.version), Some(0));
        }
        writer.await.expect("Writer should finish");
    }

    #[test]
    fn given_identity_env_overrides_when_checked_should_reject_only_conflicts() {
        let base_config = BaseConnectorConfig::Source {
            key: "stdout".to_owned(),
        };
        let check = |env: &[(&str, &str)]| {
            LocalConnectorsConfigProvider::<Initialized>::reject_conflicting_identity_overrides(
                &base_config,
                2,
                "source_stdout_2.toml",
                |name| {
                    env.iter()
                        .find(|(env_name, _)| *env_name == name)
                        .map(|(_, value)| (*value).to_owned())
                },
            )
        };

        assert!(check(&[]).is_ok());
        assert!(
            check(&[
                ("IGGY_CONNECTORS_SOURCE_STDOUT_KEY", "stdout"),
                ("IGGY_CONNECTORS_SOURCE_STDOUT_VERSION", "2"),
            ])
            .is_ok()
        );
        let key_error = check(&[("IGGY_CONNECTORS_SOURCE_STDOUT_KEY", "other")])
            .unwrap_err()
            .to_string();
        assert!(
            key_error.contains("IGGY_CONNECTORS_SOURCE_STDOUT_KEY"),
            "{key_error}"
        );
        assert!(key_error.contains("remove"), "{key_error}");
        assert!(check(&[("IGGY_CONNECTORS_SOURCE_STDOUT_VERSION", "3")]).is_err());
    }

    const CONCURRENT_WRITERS: usize = 8;
    const CONCURRENT_ROUNDS: usize = 30;

    #[test]
    fn given_concurrent_creates_for_one_key_when_saved_should_give_each_its_own_version() {
        let runtime = tokio::runtime::Runtime::new().expect("Test runtime should be created");
        let key: ConnectorKey = "contended".parse().expect("Key should be valid");
        for round in 0..CONCURRENT_ROUNDS {
            let dir = TempDir::new().expect("Config directory should be created");
            let provider = runtime.block_on(init_provider(dir.path()));
            let barrier = Barrier::new(CONCURRENT_WRITERS * 2);
            let (sinks, sources) = std::thread::scope(|scope| {
                let sinks: Vec<_> = (0..CONCURRENT_WRITERS)
                    .map(|writer| {
                        let (barrier, provider, key, handle) =
                            (&barrier, &provider, &key, runtime.handle());
                        scope.spawn(move || {
                            let cmd = CreateSinkConfig {
                                name: format!("writer {writer}"),
                                ..CreateSinkConfig::default()
                            };
                            barrier.wait();
                            handle
                                .block_on(provider.create_sink_config(key, cmd))
                                .expect("Sink config should be created")
                        })
                    })
                    .collect();
                let sources: Vec<_> = (0..CONCURRENT_WRITERS)
                    .map(|writer| {
                        let (barrier, provider, key, handle) =
                            (&barrier, &provider, &key, runtime.handle());
                        scope.spawn(move || {
                            let cmd = CreateSourceConfig {
                                name: format!("writer {writer}"),
                                ..CreateSourceConfig::default()
                            };
                            barrier.wait();
                            handle
                                .block_on(provider.create_source_config(key, cmd))
                                .expect("Source config should be created")
                        })
                    })
                    .collect();
                (
                    sinks
                        .into_iter()
                        .map(|writer| writer.join().expect("Sink writer should finish"))
                        .map(|config| (config.version, config.name))
                        .collect::<Vec<_>>(),
                    sources
                        .into_iter()
                        .map(|writer| writer.join().expect("Source writer should finish"))
                        .map(|config| (config.version, config.name))
                        .collect::<Vec<_>>(),
                )
            });

            for (connector_type, created) in [("sink", sinks), ("source", sources)] {
                let mut versions: Vec<u64> = created.iter().map(|(version, _)| *version).collect();
                versions.sort_unstable();
                let expected: Vec<u64> = (0..CONCURRENT_WRITERS as u64).collect();
                assert_eq!(
                    versions, expected,
                    "round {round}: {connector_type} versions"
                );
                for (version, name) in &created {
                    let stored = match connector_type {
                        "sink" => runtime
                            .block_on(provider.get_sink_config(key.as_str(), Some(*version)))
                            .expect("Sink config lookup should succeed")
                            .map(|config| config.name),
                        _ => runtime
                            .block_on(provider.get_source_config(key.as_str(), Some(*version)))
                            .expect("Source config lookup should succeed")
                            .map(|config| config.name),
                    };
                    assert_eq!(
                        stored.as_ref(),
                        Some(name),
                        "round {round}: {connector_type}"
                    );
                    let file = std::fs::read_to_string(
                        dir.path()
                            .join(format!("{connector_type}_{}_{version}.toml", key.as_str())),
                    )
                    .expect("Config file should be readable");
                    assert!(
                        file.contains(&format!("name = \"{name}\"")),
                        "round {round}: {connector_type} file of version {version} holds another body:\n{file}"
                    );
                }
            }
        }
    }

    #[test]
    fn given_concurrent_selections_for_many_keys_when_saved_should_keep_every_selection() {
        let runtime = tokio::runtime::Runtime::new().expect("Test runtime should be created");
        let dir = TempDir::new().expect("Config directory should be created");
        let keys: Vec<String> = (0..CONCURRENT_WRITERS)
            .map(|index| format!("selected_{index}"))
            .collect();
        for key in &keys {
            write_connector_versions(dir.path(), key, &[0, 1]);
        }
        let provider = runtime.block_on(init_provider(dir.path()));
        for round in 0..CONCURRENT_ROUNDS {
            let version = (round % 2) as u64;
            let barrier = Barrier::new(keys.len() * 2);
            std::thread::scope(|scope| {
                for key in &keys {
                    let (barrier, provider, handle) = (&barrier, &provider, runtime.handle());
                    scope.spawn(move || {
                        barrier.wait();
                        handle
                            .block_on(provider.set_active_sink_version(key, version))
                            .expect("Sink version should be selected");
                    });
                    scope.spawn(move || {
                        barrier.wait();
                        handle
                            .block_on(provider.set_active_source_version(key, version))
                            .expect("Source version should be selected");
                    });
                }
            });

            let active_versions = runtime.block_on(provider.load_active_versions());
            for key in &keys {
                assert_eq!(
                    active_versions.sinks.get(key),
                    Some(&version),
                    "round {round}: sink {key}"
                );
                assert_eq!(
                    active_versions.sources.get(key),
                    Some(&version),
                    "round {round}: source {key}"
                );
            }
        }
    }

    #[test]
    fn given_concurrent_deletes_of_active_version_when_done_should_select_a_remaining_version() {
        let runtime = tokio::runtime::Runtime::new().expect("Test runtime should be created");
        let key = "deleted";
        for round in 0..CONCURRENT_ROUNDS {
            let dir = TempDir::new().expect("Config directory should be created");
            write_connector_versions(dir.path(), key, &[0, 1, 2]);
            let provider = runtime.block_on(init_provider(dir.path()));
            runtime
                .block_on(provider.set_active_sink_version(key, 2))
                .expect("Sink version should be selected");
            runtime
                .block_on(provider.set_active_source_version(key, 2))
                .expect("Source version should be selected");
            let barrier = Barrier::new(4);
            std::thread::scope(|scope| {
                for version in [1, 2] {
                    let (barrier, provider, handle) = (&barrier, &provider, runtime.handle());
                    scope.spawn(move || {
                        barrier.wait();
                        handle
                            .block_on(provider.delete_sink_config(key, Some(version)))
                            .expect("Sink version should be deleted");
                    });
                    scope.spawn(move || {
                        barrier.wait();
                        handle
                            .block_on(provider.delete_source_config(key, Some(version)))
                            .expect("Source version should be deleted");
                    });
                }
            });

            let active_versions = runtime.block_on(provider.load_active_versions());
            assert_eq!(active_versions.sinks.get(key), Some(&0), "round {round}");
            assert_eq!(active_versions.sources.get(key), Some(&0), "round {round}");
        }
    }

    #[tokio::test]
    async fn given_unwritable_selection_file_when_deleting_config_should_keep_the_config() {
        let dir = TempDir::new().expect("Config directory should be created");
        let key = "kept";
        write_connector_versions(dir.path(), key, &[0, 1]);
        let provider = init_provider(dir.path()).await;
        std::fs::create_dir(dir.path().join(".active_versions.toml"))
            .expect("Selection path should be blocked");

        let sink_result = provider.delete_sink_config(key, Some(1)).await;
        let source_result = provider.delete_source_config(key, Some(1)).await;

        assert!(sink_result.is_err(), "{sink_result:?}");
        assert!(source_result.is_err(), "{source_result:?}");
        for connector_type in ["sink", "source"] {
            assert!(
                dir.path()
                    .join(format!("{connector_type}_{key}_1.toml"))
                    .exists(),
                "a failed {connector_type} delete must keep the config file"
            );
        }
        let sink = provider
            .get_sink_config(key, Some(1))
            .await
            .expect("Sink config lookup should succeed");
        let source = provider
            .get_source_config(key, Some(1))
            .await
            .expect("Source config lookup should succeed");
        assert!(sink.is_some(), "a failed sink delete must keep the config");
        assert!(
            source.is_some(),
            "a failed source delete must keep the config"
        );
    }

    #[tokio::test]
    async fn given_unknown_file_at_next_version_when_creating_config_should_not_replace_it() {
        let dir = TempDir::new().expect("Config directory should be created");
        let provider = init_provider(dir.path()).await;
        let key: ConnectorKey = "unknown".parse().expect("Key should be valid");
        let foreign = dir.path().join("sink_unknown_0.toml");
        std::fs::write(&foreign, "written by hand").expect("Foreign file should be written");

        let result = provider
            .create_sink_config(&key, CreateSinkConfig::default())
            .await;

        assert!(result.is_err(), "{result:?}");
        assert_eq!(
            std::fs::read_to_string(&foreign).expect("Foreign file should be readable"),
            "written by hand"
        );
        assert!(
            provider
                .get_sink_configs(key.as_str())
                .await
                .expect("Sink configs should be listed")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn given_config_save_that_fails_midway_when_configs_load_should_load_the_others() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), "kept", &[0]);
        let path = dir.path().join("sink_cut_0.toml");
        let contents = "type = \"sink\"\nkey = \"cut\"\nenabled = true\nversion = 0\n\
                        name = \"cut\"\npath = \"unused\"\nstreams = []\n";
        std::fs::write(
            temp_path_for(&dir.path().join("sink_cut_1.toml")),
            "type = \"si",
        )
        .expect("Leftover of an interrupted save should be written");

        let result = write_new_file_with(&path, |file| {
            file.write_all(&contents.as_bytes()[..contents.len() / 2])?;
            Err(std::io::Error::other("no space left on device"))
        });

        assert!(result.is_err(), "{result:?}");
        assert!(
            !temp_path_for(&path).exists(),
            "a failed save should clean up"
        );
        let mut loaded_names: Vec<String> = std::fs::read_dir(dir.path())
            .expect("Config directory should be listed")
            .map(|entry| {
                entry
                    .expect("Config directory entry should be readable")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| {
                !name.starts_with('.')
                    && Path::new(name)
                        .extension()
                        .is_some_and(|extension| extension == "toml")
            })
            .collect();
        loaded_names.sort_unstable();
        assert_eq!(loaded_names, ["sink_kept_0.toml", "source_kept_0.toml"]);
        let provider = init_provider(dir.path()).await;
        let kept = provider
            .get_sink_config("kept", Some(0))
            .await
            .expect("Sink config lookup should succeed");
        assert!(kept.is_some(), "the saved config should load");
    }

    #[tokio::test]
    async fn given_selection_save_that_fails_midway_when_loaded_should_keep_the_previous() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), "selected", &[0, 1]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version("selected", 0)
            .await
            .expect("Sink version should be selected");
        let path = Path::new(&provider.active_versions_file_path()).to_path_buf();

        let result = write_file_with(&path, |file| {
            file.write_all(b"[sinks]\nsel")?;
            Err(std::io::Error::other("no space left on device"))
        });

        assert!(result.is_err(), "{result:?}");
        assert_eq!(
            provider.load_active_versions().await.sinks.get("selected"),
            Some(&0)
        );
    }

    const CHILD_PROCESS_ENV: &str = "IGGY_CONNECTORS_FORMAT_OVERRIDE_TEST";
    const CONNECTOR_KEY: &str = "format_override_test";
    const FORMAT_ONLY_KEY: &str = "format_only_test";

    fn run_override_test_in_child() {
        let mut command =
            Command::new(std::env::current_exe().expect("Test binary path should be available"));
        command
            .arg("--exact")
            .arg(
                std::thread::current()
                    .name()
                    .expect("Test thread should have a name"),
            )
            .env_clear()
            .env(CHILD_PROCESS_ENV, "1");
        for connector_type in ["SINK", "SOURCE"] {
            let prefix = format!(
                "IGGY_CONNECTORS_{connector_type}_{}_PLUGIN_CONFIG_",
                CONNECTOR_KEY.to_uppercase()
            );
            command
                .env(format!("{prefix}FORMAT"), "yaml")
                .env(format!("{prefix}URL"), "http://overridden.test")
                .env(format!("{prefix}FORMAT_OPTIONS"), r#"["compact","json"]"#)
                .env(
                    format!(
                        "IGGY_CONNECTORS_{connector_type}_{}_PLUGIN_CONFIG_FORMAT",
                        FORMAT_ONLY_KEY.to_uppercase()
                    ),
                    "yaml",
                );
        }
        let output = command.output().expect("Config override test should run");
        assert!(
            output.status.success(),
            "Config override test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn given_runtime_format_env_when_loading_configs_should_preserve_plugin_overrides() {
        if std::env::var_os(CHILD_PROCESS_ENV).is_none() {
            // Environment overrides stay in a child process to avoid racing other tests.
            run_override_test_in_child();
            return;
        }

        let dir = TempDir::new().expect("Config directory should be created");
        for connector_type in ["sink", "source"] {
            for key in [CONNECTOR_KEY, FORMAT_ONLY_KEY] {
                let mut config = format!(
                    r#"
type = "{connector_type}"
key = "{key}"
enabled = true
version = 0
name = "format override test"
path = "unused"
streams = []
plugin_config_format = "json"
"#
                );
                if key == CONNECTOR_KEY {
                    config.push_str(
                        r#"
[plugin_config]
url = "http://original.test"
format_options = ["original"]
[plugin_config.headers]
content_type = "application/json"
"#,
                    );
                }
                std::fs::write(
                    dir.path().join(format!("{connector_type}_{key}.toml")),
                    config,
                )
                .expect("Connector config should be written");
            }
        }

        let runtime = tokio::runtime::Runtime::new().expect("Test runtime should be created");
        runtime.block_on(async {
            let provider = LocalConnectorsConfigProvider::new(
                dir.path()
                    .to_str()
                    .expect("Config directory should be UTF-8"),
            )
            .init()
            .await
            .expect("Connector configs should load");

            for key in [CONNECTOR_KEY, FORMAT_ONLY_KEY] {
                let sink = provider
                    .get_sink_config(key, None)
                    .await
                    .expect("Sink config should be available")
                    .expect("Sink config should exist");
                let source = provider
                    .get_source_config(key, None)
                    .await
                    .expect("Source config should be available")
                    .expect("Source config should exist");
                let expected_plugin_config = (key == CONNECTOR_KEY).then(|| {
                    serde_json::json!({
                        "url": "http://overridden.test",
                        "headers": {"content_type": "application/json"},
                        "format_options": ["compact", "json"]
                    })
                });
                for (connector_type, format, plugin_config) in [
                    ("sink", sink.plugin_config_format, sink.plugin_config),
                    ("source", source.plugin_config_format, source.plugin_config),
                ] {
                    assert_eq!(format, Some(ConfigFormat::Yaml), "{connector_type} {key}");
                    assert_eq!(
                        plugin_config, expected_plugin_config,
                        "{connector_type} {key}"
                    );
                }
            }
        });
    }

    async fn init_provider(dir: &Path) -> LocalConnectorsConfigProvider<Initialized> {
        LocalConnectorsConfigProvider::new(dir.to_str().expect("Config directory should be UTF-8"))
            .init()
            .await
            .expect("Connector configs should load")
    }

    /// Writes a sink and a source config file under `key` for each version.
    fn write_connector_versions(dir: &Path, key: &str, versions: &[u64]) {
        for connector_type in ["sink", "source"] {
            for version in versions {
                std::fs::write(
                    dir.join(format!("{connector_type}_{key}_{version}.toml")),
                    format!(
                        r#"
type = "{connector_type}"
key = "{key}"
enabled = true
version = {version}
name = "{key} v{version}"
path = "unused"
streams = []
"#
                    ),
                )
                .expect("Connector config should be written");
            }
        }
    }

    async fn configs_without_version(
        provider: &LocalConnectorsConfigProvider<Initialized>,
        key: &str,
    ) -> (Option<SinkConfig>, Option<SourceConfig>) {
        let sink = provider
            .get_sink_config(key, None)
            .await
            .expect("Sink config lookup should succeed");
        let source = provider
            .get_source_config(key, None)
            .await
            .expect("Source config lookup should succeed");
        (sink, source)
    }

    #[tokio::test]
    async fn given_missing_config_file_when_deleting_should_treat_as_removed() {
        let dir = TempDir::new().expect("Config directory should be created");
        let key = "hand_removed";
        write_connector_versions(dir.path(), key, &[0, 1]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(key, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(key, 1)
            .await
            .expect("Source version 1 should be activated");
        std::fs::remove_file(dir.path().join(format!("sink_{key}_1.toml")))
            .expect("Sink file should be removed by hand");
        std::fs::remove_file(dir.path().join(format!("source_{key}_1.toml")))
            .expect("Source file should be removed by hand");

        provider
            .delete_sink_config(key, None)
            .await
            .expect("Deleting already-missing sink file should succeed");
        provider
            .delete_source_config(key, None)
            .await
            .expect("Deleting already-missing source file should succeed");

        let (sink, source) = configs_without_version(&provider, key).await;
        assert_eq!(sink.map(|config| config.version), Some(0));
        assert_eq!(source.map(|config| config.version), Some(0));
        assert!(
            provider
                .get_sink_config(key, Some(1))
                .await
                .expect("Lookup should succeed")
                .is_none()
        );
        assert!(
            provider
                .get_source_config(key, Some(1))
                .await
                .expect("Lookup should succeed")
                .is_none()
        );
    }

    #[tokio::test]
    async fn given_unremovable_config_file_when_deleting_should_restore_active_selection() {
        let dir = TempDir::new().expect("Config directory should be created");
        let key = "blocked_remove";
        write_connector_versions(dir.path(), key, &[0, 1]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(key, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(key, 1)
            .await
            .expect("Source version 1 should be activated");
        for connector_type in ["sink", "source"] {
            let path = dir.path().join(format!("{connector_type}_{key}_1.toml"));
            std::fs::remove_file(&path).expect("Config file should be replaced with a directory");
            std::fs::create_dir(&path).expect("Directory should block remove_file");
        }

        // First delete fails on remove_file; selection must be restored so a
        // repeated delete without version does not delete the healthy version 0.
        assert!(provider.delete_sink_config(key, None).await.is_err());
        assert!(provider.delete_source_config(key, None).await.is_err());
        let versions = provider.load_active_versions().await;
        assert_eq!(versions.sinks.get(key), Some(&1));
        assert_eq!(versions.sources.get(key), Some(&1));

        assert!(provider.delete_sink_config(key, None).await.is_err());
        assert!(provider.delete_source_config(key, None).await.is_err());
        assert!(dir.path().join(format!("sink_{key}_0.toml")).exists());
        assert!(dir.path().join(format!("source_{key}_0.toml")).exists());
        assert!(
            provider
                .get_sink_config(key, Some(0))
                .await
                .expect("Lookup should succeed")
                .is_some()
        );
        assert!(
            provider
                .get_source_config(key, Some(0))
                .await
                .expect("Lookup should succeed")
                .is_some()
        );
    }

    #[tokio::test]
    async fn given_malformed_active_versions_when_mutating_should_fail_without_overwriting() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), "other", &[0, 1]);
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        let malformed = "[sinks]\nother = 0\nmalformed = [[\n";
        let active_path = dir.path().join(".active_versions.toml");
        std::fs::write(&active_path, malformed).expect("Malformed file should be written");
        let provider = init_provider(dir.path()).await;

        assert!(
            provider
                .set_active_sink_version(VERSIONED_KEY, 0)
                .await
                .is_err()
        );
        assert!(
            provider
                .set_active_source_version(VERSIONED_KEY, 0)
                .await
                .is_err()
        );
        assert!(
            provider
                .delete_sink_config(VERSIONED_KEY, Some(1))
                .await
                .is_err()
        );
        assert!(
            provider
                .delete_source_config(VERSIONED_KEY, Some(1))
                .await
                .is_err()
        );

        assert_eq!(
            std::fs::read_to_string(&active_path).expect("Malformed file should remain untouched"),
            malformed
        );
        assert!(
            dir.path()
                .join(format!("sink_{VERSIONED_KEY}_1.toml"))
                .exists()
        );
        assert!(
            dir.path()
                .join(format!("source_{VERSIONED_KEY}_1.toml"))
                .exists()
        );
    }

    #[tokio::test]
    async fn given_malformed_active_versions_when_mutating_should_map_to_internal_server_error() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        std::fs::write(dir.path().join(".active_versions.toml"), "malformed = [[\n")
            .expect("Malformed file should be written");
        let provider = init_provider(dir.path()).await;

        let errors = [
            provider
                .set_active_sink_version(VERSIONED_KEY, 0)
                .await
                .expect_err("PUT active sink version should fail"),
            provider
                .set_active_source_version(VERSIONED_KEY, 0)
                .await
                .expect_err("PUT active source version should fail"),
            provider
                .delete_sink_config(VERSIONED_KEY, Some(1))
                .await
                .expect_err("DELETE sink config should fail"),
            provider
                .delete_source_config(VERSIONED_KEY, Some(1))
                .await
                .expect_err("DELETE source config should fail"),
        ];

        for error in errors {
            let response = ApiError::from(error).into_response();
            assert_eq!(
                response.status(),
                StatusCode::INTERNAL_SERVER_ERROR,
                "corrupt .active_versions.toml is a server fault and must map to 500"
            );
        }
    }

    #[tokio::test]
    async fn given_failing_directory_sync_when_saving_or_deleting_should_report_error_and_keep_cache_consistent()
     {
        let dir = TempDir::new().expect("Config directory should be created");
        let provider = init_provider(dir.path()).await;
        let key: ConnectorKey = "sync_fail".parse().expect("Key should be valid");
        let fail_sync = |_: &Path| Err(io::Error::other("injected dir sync failure"));

        assert!(
            provider
                .create_sink_config_with_sync(&key, CreateSinkConfig::default(), fail_sync)
                .await
                .is_err()
        );
        assert!(
            provider
                .create_source_config_with_sync(&key, CreateSourceConfig::default(), fail_sync)
                .await
                .is_err()
        );
        // The renames succeeded before dir sync failed, so the cache must see both configs.
        assert!(
            provider
                .get_sink_config(key.as_str(), Some(0))
                .await
                .expect("Lookup should succeed")
                .is_some()
        );
        assert!(
            provider
                .get_source_config(key.as_str(), Some(0))
                .await
                .expect("Lookup should succeed")
                .is_some()
        );

        assert!(
            provider
                .set_active_sink_version_with_sync(key.as_str(), 0, fail_sync)
                .await
                .is_err()
        );
        assert!(
            provider
                .set_active_source_version_with_sync(key.as_str(), 0, fail_sync)
                .await
                .is_err()
        );

        // Delete with a second version so `.active_versions.toml` does not need a rewrite
        // before remove_file, isolating the post-removal directory sync failure.
        let _sink1 = provider
            .create_sink_config(&key, CreateSinkConfig::default())
            .await
            .expect("Second sink version should be created");
        let _source1 = provider
            .create_source_config(&key, CreateSourceConfig::default())
            .await
            .expect("Second source version should be created");

        assert!(
            provider
                .delete_sink_config_with_sync(key.as_str(), Some(1), fail_sync)
                .await
                .is_err()
        );
        assert!(
            provider
                .delete_source_config_with_sync(key.as_str(), Some(1), fail_sync)
                .await
                .is_err()
        );
        assert!(
            provider
                .get_sink_config(key.as_str(), Some(1))
                .await
                .expect("Lookup should succeed")
                .is_none()
        );
        assert!(
            provider
                .get_source_config(key.as_str(), Some(1))
                .await
                .expect("Lookup should succeed")
                .is_none()
        );
    }

    #[tokio::test]
    async fn given_delete_config_when_removed_should_sync_directory_after_file_removal() {
        let dir = TempDir::new().expect("Config directory should be created");
        let key = "sync_after_delete";
        write_connector_versions(dir.path(), key, &[0, 1]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(key, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(key, 1)
            .await
            .expect("Source version 1 should be activated");

        for connector_type in ["sink", "source"] {
            let removed_path = dir.path().join(format!("{connector_type}_{key}_1.toml"));
            let synced_after_removal = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let recorded = Arc::clone(&synced_after_removal);
            let target = removed_path.clone();
            let sync_check = move |path: &Path| {
                if path == target {
                    assert!(
                        !target.exists(),
                        "directory sync for {connector_type} must happen after file removal"
                    );
                    recorded.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                Ok(())
            };
            if connector_type == "sink" {
                provider
                    .delete_sink_config_with_sync(key, Some(1), sync_check)
                    .await
                    .expect("Sink delete should succeed");
            } else {
                provider
                    .delete_source_config_with_sync(key, Some(1), sync_check)
                    .await
                    .expect("Source delete should succeed");
            }
            assert!(
                synced_after_removal.load(std::sync::atomic::Ordering::SeqCst),
                "directory sync must run after removing {connector_type} config file"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn given_single_worker_runtime_when_writing_config_should_not_block_worker() {
        let dir = TempDir::new().expect("Config directory should be created");
        let provider = Arc::new(init_provider(dir.path()).await);
        let key: ConnectorKey = "non_blocking".parse().expect("Key should be valid");
        let worker_thread = tokio::spawn(async { std::thread::current().id() })
            .await
            .expect("worker probe should finish");
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let create_task = {
            let provider = Arc::clone(&provider);
            let key = key.clone();
            tokio::spawn(async move {
                provider
                    .create_sink_config_with_sync(&key, CreateSinkConfig::default(), move |_| {
                        let sync_thread = std::thread::current().id();
                        let _sent = started_tx.send(sync_thread);
                        let _released = release_rx.recv_timeout(std::time::Duration::from_secs(10));
                        Ok(())
                    })
                    .await
            })
        };

        let sync_thread = tokio::task::spawn_blocking(move || {
            started_rx.recv_timeout(std::time::Duration::from_secs(2))
        })
        .await
        .expect("Sync wait task should finish")
        .expect("Sync should start before timeout");
        assert_ne!(
            sync_thread, worker_thread,
            "sync must run on the blocking pool, not on the Tokio worker"
        );

        let peer_ran = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            tokio::spawn(async { true }),
        )
        .await
        .expect("Tokio worker must stay responsive while sync runs")
        .expect("Peer task should finish");
        assert!(peer_ran);

        let _released = release_tx.send(());
        create_task
            .await
            .expect("Create task should not panic")
            .expect("Create should succeed");
    }

    #[tokio::test]
    async fn given_failing_selection_sync_when_deleting_active_version_should_delete_it_on_retry() {
        let dir = TempDir::new().expect("Config directory should be created");
        let key = "selection_sync_fail";
        write_connector_versions(dir.path(), key, &[0, 1]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(key, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(key, 1)
            .await
            .expect("Source version 1 should be activated");
        let fail_sync = |_: &Path| Err(io::Error::other("injected dir sync failure"));

        assert!(
            provider
                .delete_sink_config_with_sync(key, None, fail_sync)
                .await
                .is_err()
        );
        assert!(
            provider
                .delete_source_config_with_sync(key, None, fail_sync)
                .await
                .is_err()
        );
        let versions = provider.load_active_versions().await;
        assert_eq!(versions.sinks.get(key), Some(&1));
        assert_eq!(versions.sources.get(key), Some(&1));

        provider
            .delete_sink_config(key, None)
            .await
            .expect("Retried sink delete should succeed");
        provider
            .delete_source_config(key, None)
            .await
            .expect("Retried source delete should succeed");
        let (sink, source) = configs_without_version(&provider, key).await;
        assert_eq!(
            sink.map(|config| config.version),
            Some(0),
            "the retry must delete the selected version, not its fallback"
        );
        assert_eq!(source.map(|config| config.version), Some(0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn given_delete_whose_selection_sync_fails_when_read_meanwhile_should_return_the_restored_version()
     {
        let dir = TempDir::new().expect("Config directory should be created");
        let key = "restored_selection";
        write_connector_versions(dir.path(), key, &[0, 1]);
        let provider = Arc::new(init_provider(dir.path()).await);
        provider
            .set_active_sink_version(key, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(key, 1)
            .await
            .expect("Source version 1 should be activated");

        let (sink_sync, sink_entered, sink_release) = first_sync_blocks_then_fails();
        let sink_delete = tokio::spawn({
            let provider = Arc::clone(&provider);
            async move {
                provider
                    .delete_sink_config_with_sync(key, None, sink_sync)
                    .await
            }
        });
        wait_for_blocked_sync(sink_entered).await;
        let sink_read = tokio::spawn({
            let provider = Arc::clone(&provider);
            async move { provider.get_sink_config(key, None).await }
        });
        let sink = read_after_release(sink_read, sink_release).await;
        assert!(
            sink_delete
                .await
                .expect("Delete task should finish")
                .is_err()
        );
        assert_eq!(
            sink.expect("Sink lookup should succeed")
                .map(|config| config.version),
            Some(1),
            "a read during a failing delete must not see the fallback"
        );

        let (source_sync, source_entered, source_release) = first_sync_blocks_then_fails();
        let source_delete = tokio::spawn({
            let provider = Arc::clone(&provider);
            async move {
                provider
                    .delete_source_config_with_sync(key, None, source_sync)
                    .await
            }
        });
        wait_for_blocked_sync(source_entered).await;
        let source_read = tokio::spawn({
            let provider = Arc::clone(&provider);
            async move { provider.get_source_config(key, None).await }
        });
        let source = read_after_release(source_read, source_release).await;
        assert!(
            source_delete
                .await
                .expect("Delete task should finish")
                .is_err()
        );
        assert_eq!(
            source
                .expect("Source lookup should succeed")
                .map(|config| config.version),
            Some(1),
            "a read during a failing delete must not see the fallback"
        );
    }

    #[test]
    fn given_queued_config_changes_when_storage_is_slow_should_leave_blocking_threads_free() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .enable_all()
            .build()
            .expect("Test runtime should be created");
        runtime.block_on(async {
            let dir = TempDir::new().expect("Config directory should be created");
            let provider = Arc::new(init_provider(dir.path()).await);
            let key: ConnectorKey = "queued".parse().expect("Key should be valid");
            let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();

            let slow = tokio::spawn({
                let provider = Arc::clone(&provider);
                let key = key.clone();
                async move {
                    provider
                        .create_sink_config_with_sync(
                            &key,
                            CreateSinkConfig::default(),
                            move |_| {
                                let _sent = entered_tx.send(());
                                let _released = release_rx.recv_timeout(Duration::from_secs(10));
                                Ok(())
                            },
                        )
                        .await
                }
            });
            entered_rx
                .recv()
                .await
                .expect("The slow change should start");
            let queued = tokio::spawn({
                let provider = Arc::clone(&provider);
                let key = key.clone();
                async move {
                    provider
                        .create_sink_config(&key, CreateSinkConfig::default())
                        .await
                }
            });
            // Gives the queued change the time to reach the change lock.
            tokio::time::sleep(Duration::from_millis(200)).await;

            let unrelated =
                tokio::time::timeout(Duration::from_secs(2), tokio::task::spawn_blocking(|| true))
                    .await;
            let _released = release_tx.send(());
            assert!(
                matches!(unrelated, Ok(Ok(true))),
                "an unrelated blocking call must not wait behind a queued config change"
            );
            slow.await
                .expect("Slow change task should finish")
                .expect("Slow change should succeed");
            queued
                .await
                .expect("Queued change task should finish")
                .expect("Queued change should succeed");
        });
    }

    type BlockingSync = Box<dyn Fn(&Path) -> io::Result<()> + Send + Sync + 'static>;

    /// A directory sync that blocks on its first call until released and fails every call, so a
    /// test can act while a change holds the lock.
    fn first_sync_blocks_then_fails() -> (
        BlockingSync,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = std::sync::Mutex::new(release_rx);
        let blocked = std::sync::atomic::AtomicBool::new(false);
        let sync = move |_: &Path| {
            if !blocked.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let _sent = entered_tx.send(());
                let _released = release_rx
                    .lock()
                    .expect("Release receiver should lock")
                    .recv_timeout(Duration::from_secs(10));
            }
            Err(io::Error::other("injected dir sync failure"))
        };
        (Box::new(sync), entered_rx, release_tx)
    }

    async fn wait_for_blocked_sync(entered: std::sync::mpsc::Receiver<()>) {
        tokio::task::spawn_blocking(move || entered.recv_timeout(Duration::from_secs(5)))
            .await
            .expect("Sync wait task should finish")
            .expect("The directory sync should start");
    }

    /// Lets `read` finish early if it does not wait for the change, then releases the change and
    /// returns what `read` got.
    async fn read_after_release<T>(
        mut read: tokio::task::JoinHandle<T>,
        release: std::sync::mpsc::Sender<()>,
    ) -> T {
        let early = tokio::time::timeout(Duration::from_millis(200), &mut read).await;
        let _released = release.send(());
        match early {
            Ok(result) => result,
            Err(_) => read.await,
        }
        .expect("Read task should finish")
    }
}
