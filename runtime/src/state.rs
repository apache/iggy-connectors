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

mod http;

use crate::configs::runtime::{StateConfig, StateStorageKind};
use crate::error::RuntimeError;
use dashmap::DashMap;
use iggy_connector_sdk::{ConnectorState, Error};
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use strum::Display;
use tokio::fs;
use tokio::sync::Mutex;
use tokio::task::spawn_blocking;
use tracing::{debug, error, info, warn};

pub use http::{HttpStateFactory, HttpStateProvider};

pub trait StateProvider {
    async fn load(&self) -> Result<Option<ConnectorState>, Error>;
    async fn save(&self, state: ConnectorState) -> Result<(), Error>;
}

#[non_exhaustive]
#[derive(Debug, Display)]
pub enum StateStorage {
    #[strum(to_string = "file")]
    File(FileStateProvider),
    #[strum(to_string = "http")]
    Http(Box<HttpStateProvider>),
}

impl StateStorage {
    pub async fn load(&self) -> Result<Option<ConnectorState>, Error> {
        match self {
            Self::File(provider) => provider.load().await,
            Self::Http(provider) => provider.load().await,
        }
    }

    pub async fn save(&self, state: ConnectorState) -> Result<(), Error> {
        match self {
            Self::File(provider) => provider.save(state).await,
            Self::Http(provider) => provider.save(state).await,
        }
    }

    pub async fn resolve_pending(&self) -> Result<(), Error> {
        match self {
            Self::File(_) => Ok(()),
            Self::Http(provider) => provider.resolve_pending().await,
        }
    }

    pub fn is_latched(&self) -> bool {
        match self {
            Self::File(_) => false,
            Self::Http(provider) => provider.is_latched(),
        }
    }
}

/// Builds the configured [`StateStorageFactory`]. The only backend-selection
/// point in the runtime: a bad backend configuration fails here, at boot.
pub fn factory_from_config(
    config: &StateConfig,
) -> Result<Arc<dyn StateStorageFactory>, RuntimeError> {
    match config.storage {
        StateStorageKind::File => {
            std::fs::create_dir_all(&config.path).map_err(|create_error| {
                RuntimeError::InvalidConfiguration(format!(
                    "Failed to create state directory '{}': {create_error}",
                    config.path
                ))
            })?;
            info!("State will be stored in: {}", config.path);
            Ok(Arc::new(FileStateFactory::new(config.path.clone())))
        }
        StateStorageKind::Http => {
            let factory = HttpStateFactory::new(&config.http)?;
            info!("State will be stored via HTTP: {}", config.http);
            Ok(Arc::new(factory))
        }
    }
}

/// Builds the per-connector [`StateStorage`]. Resolved once at startup and
/// shared via the runtime context, so API-driven restarts get their storage
/// from the same place as the initial start. Fallible because a storage
/// backend may have per-connector prerequisites, even though the file backend
/// never fails.
pub trait StateStorageFactory: Send + Sync {
    fn storage_for(&self, connector_key: &str) -> Result<StateStorage, RuntimeError>;
}

#[derive(Debug)]
pub struct FileStateFactory {
    path: String,
}

impl FileStateFactory {
    pub const fn new(path: String) -> Self {
        Self { path }
    }
}

impl StateStorageFactory for FileStateFactory {
    fn storage_for(&self, connector_key: &str) -> Result<StateStorage, RuntimeError> {
        let path = format!("{}/source_{connector_key}.state", self.path);
        Ok(StateStorage::File(FileStateProvider::new(path)))
    }
}

/// One lock for each state file in the process. Every start of a source builds a new provider,
/// and the save of a stopped instance may still run when its successor loads or saves.
static STATE_FILE_LOCKS: LazyLock<DashMap<PathBuf, Arc<Mutex<()>>>> = LazyLock::new(DashMap::new);

#[derive(Debug)]
pub struct FileStateProvider {
    path: PathBuf,
    tmp_path: PathBuf,
    file_lock: Arc<Mutex<()>>,
}

impl FileStateProvider {
    pub fn new(path: String) -> Self {
        let path = PathBuf::from(path);
        debug_assert!(
            path.file_name().is_some(),
            "state path must end in a file name, got {}",
            path.display()
        );
        let tmp_path = tmp_path_for(&path);
        let file_lock = Arc::clone(&STATE_FILE_LOCKS.entry(path.clone()).or_default());
        Self {
            path,
            tmp_path,
            file_lock,
        }
    }
}

impl StateProvider for FileStateProvider {
    async fn load(&self) -> Result<Option<ConnectorState>, Error> {
        let _file_guard = self.file_lock.lock().await;
        // Orphan tmps are reclaimed by the next save's truncate.
        match fs::read(&self.path).await {
            Ok(buffer) if buffer.is_empty() => {
                info!("State file is empty: {}", self.path.display());
                Ok(None)
            }
            Ok(buffer) => {
                info!("Loaded state file: {}", self.path.display());
                Ok(Some(ConnectorState(buffer)))
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                // Missing parent dir = broken config, not a fresh start.
                if let Some(parent) = self.path.parent()
                    && !parent.as_os_str().is_empty()
                    && fs::metadata(parent).await.is_err()
                {
                    error!("State file parent directory missing: {}", parent.display());
                    return Err(Error::CannotOpenStateFile);
                }
                info!(
                    "State file not found, starting fresh: {}",
                    self.path.display()
                );
                Ok(None)
            }
            Err(error) => {
                error!("Cannot read state file: {}. {error}.", self.path.display());
                Err(Error::CannotReadStateFile)
            }
        }
    }

    async fn save(&self, state: ConnectorState) -> Result<(), Error> {
        // The guard moves into the blocking task, so a save whose caller is cancelled keeps the
        // file to itself until its last file operation ends.
        let file_guard = Arc::clone(&self.file_lock).lock_owned().await;
        let path = self.path.clone();
        let tmp_path = self.tmp_path.clone();
        spawn_blocking(move || {
            let _file_guard = file_guard;
            write_state_file(&path, &tmp_path, &state.0)
        })
        .await
        .unwrap_or_else(|error| {
            error!(
                "The save of state file: {} did not run to its end. {error}.",
                self.path.display()
            );
            Err(Error::CannotWriteStateFile)
        })
    }
}

/// Writes the state to the tmp file and renames it over the state file.
fn write_state_file(path: &Path, tmp_path: &Path, bytes: &[u8]) -> Result<(), Error> {
    write_tmp(tmp_path, bytes)?;

    #[cfg(test)]
    tests::pause_before_rename(path);

    if let Err(error) = std::fs::rename(tmp_path, path) {
        error!(
            "Cannot rename {} -> {}. {error}.",
            tmp_path.display(),
            path.display()
        );
        cleanup_tmp(tmp_path);
        return Err(Error::CannotWriteStateFile);
    }

    // Make the rename durable. A failure here means the new dentry may not
    // survive a power loss, so surface it rather than silently succeeding.
    sync_parent_dir(path)?;

    debug!("Saved state file: {}", path.display());
    Ok(())
}

/// Writes + fdatasyncs the tmp file, cleaning it up on its own failures.
fn write_tmp(tmp_path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let result = open_options_for_state()
        .open(tmp_path)
        .and_then(|tmp| write_and_sync(tmp, bytes));
    if let Err(error) = result {
        error!(
            "Cannot persist temp state file: {}. {error}.",
            tmp_path.display()
        );
        cleanup_tmp(tmp_path);
        return Err(Error::CannotWriteStateFile);
    }
    Ok(())
}

fn write_and_sync(mut tmp: File, bytes: &[u8]) -> std::io::Result<()> {
    tmp.write_all(bytes)?;
    tmp.sync_data()
}

fn tmp_path_for(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map_or_default(std::ffi::OsStr::to_os_string);
    name.push(".tmp");
    path.with_file_name(name)
}

fn open_options_for_state() -> OpenOptions {
    let mut options = OpenOptions::new();
    let _: &mut _ = options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    let _: &mut _ = options.mode(0o600); // owner-only: state may carry cursors / tokens
    options
}

fn cleanup_tmp(tmp_path: &Path) {
    if let Err(error) = std::fs::remove_file(tmp_path)
        && error.kind() != ErrorKind::NotFound
    {
        warn!(
            "Failed to remove stale temp state file: {}. {error}.",
            tmp_path.display()
        );
    }
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> Result<(), Error> {
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(());
    };
    let dir = File::open(parent).map_err(|error| {
        error!(
            "Failed to open state directory for fsync: {}. {error}.",
            parent.display()
        );
        Error::CannotWriteStateFile
    })?;
    dir.sync_all().map_err(|error| {
        error!(
            "Failed to fsync state directory: {}. {error}.",
            parent.display()
        );
        Error::CannotWriteStateFile
    })
}

#[cfg(not(unix))]
const fn sync_parent_dir(_path: &Path) -> Result<(), Error> {
    // Directory fsync is POSIX-only.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Mutex as StdMutex, PoisonError, mpsc as std_mpsc};
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::sync::oneshot;

    const LARGE_STATE: usize = 8 << 20;

    struct BeforeRenamePause {
        entered: oneshot::Sender<()>,
        release: std_mpsc::Receiver<()>,
    }

    static BEFORE_RENAME: LazyLock<StdMutex<HashMap<PathBuf, BeforeRenamePause>>> =
        LazyLock::new(|| StdMutex::new(HashMap::new()));

    pub(super) fn pause_before_rename(path: &Path) {
        let pause = BEFORE_RENAME
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path);
        if let Some(pause) = pause {
            let _entered = pause.entered.send(());
            let _released = pause.release.recv_timeout(Duration::from_secs(5));
        }
    }

    struct RenameBarrier {
        path: PathBuf,
        entered: Option<oneshot::Receiver<()>>,
        release: Option<std_mpsc::Sender<()>>,
    }

    impl RenameBarrier {
        fn arm(path: PathBuf) -> Self {
            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = std_mpsc::channel();
            let _: Option<_> = BEFORE_RENAME
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(
                    path.clone(),
                    BeforeRenamePause {
                        entered: entered_tx,
                        release: release_rx,
                    },
                );
            Self {
                path,
                entered: Some(entered_rx),
                release: Some(release_tx),
            }
        }

        async fn wait_until_paused(&mut self, budget: Duration) {
            let entered = self.entered.take().expect("barrier wait called once");
            tokio::time::timeout(budget, entered)
                .await
                .expect("writer should reach the rename barrier within the wait budget")
                .expect("writer should signal before exiting");
        }

        fn release(mut self) {
            if let Some(release) = self.release.take() {
                let _released = release.send(());
            }
        }
    }

    impl Drop for RenameBarrier {
        fn drop(&mut self) {
            let _: Option<_> = BEFORE_RENAME
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.path);
            if let Some(release) = self.release.take() {
                let _released = release.send(());
            }
        }
    }

    fn provider_in(dir: &TempDir, name: &str) -> FileStateProvider {
        FileStateProvider::new(dir.path().join(name).to_string_lossy().to_string())
    }

    #[tokio::test]
    async fn given_read_only_file_when_last_write_fails_should_report_the_error() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("checkpoint");
        fs::write(&path, b"previous").await.unwrap();
        let read_only = File::open(&path).unwrap();
        assert!(
            write_and_sync(read_only, b"next").is_err(),
            "sync_data alone can succeed after a failed write"
        );
        assert_eq!(fs::read(path).await.unwrap(), b"previous");
    }

    #[tokio::test]
    async fn given_file_factory_when_storage_built_should_round_trip_state() {
        let dir = TempDir::new().unwrap();
        let factory = FileStateFactory::new(dir.path().to_string_lossy().to_string());
        let storage = factory.storage_for("test").unwrap();
        storage.save(ConnectorState(vec![1, 2, 3])).await.unwrap();
        let loaded = storage.load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![1, 2, 3]);
        assert!(dir.path().join("source_test.state").is_file());
    }

    #[tokio::test]
    async fn given_no_existing_file_when_loaded_should_return_none() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        assert!(provider.load().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn given_missing_parent_dir_when_loaded_should_error() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "missing_subdir/source_test.state");
        let result = provider.load().await;
        assert!(
            matches!(result, Err(Error::CannotOpenStateFile)),
            "expected CannotOpenStateFile, got {result:?}"
        );
    }

    #[tokio::test]
    async fn given_empty_file_when_loaded_should_return_none() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("source_test.state");
        fs::write(&path, b"").await.unwrap();
        let provider = FileStateProvider::new(path.to_string_lossy().to_string());
        assert!(provider.load().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn given_state_when_saved_then_loaded_should_round_trip() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        provider
            .save(ConnectorState(vec![1, 2, 3, 4, 5]))
            .await
            .unwrap();
        let loaded = provider.load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn given_multiple_saves_when_loaded_should_return_latest_bytes() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        provider.save(ConnectorState(vec![0; 16])).await.unwrap();
        provider.save(ConnectorState(vec![9; 4])).await.unwrap();
        let loaded = provider.load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![9; 4]);
    }

    #[tokio::test]
    async fn given_successful_save_when_inspected_should_leave_no_tmp_artifact() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        provider.save(ConnectorState(vec![42])).await.unwrap();
        assert!(!provider.tmp_path.exists());
        assert!(provider.path.exists());
    }

    #[tokio::test]
    async fn given_orphaned_tmp_when_loaded_should_ignore_it() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        // Simulate a prior-crash leftover (real state + orphan tmp). load()
        // must read the real file and never confuse it with the tmp.
        fs::write(&provider.path, vec![1, 2, 3]).await.unwrap();
        fs::write(&provider.tmp_path, vec![9, 9, 9]).await.unwrap();
        let loaded = provider.load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn given_stale_tmp_when_save_called_should_overwrite_and_succeed() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        fs::write(&provider.tmp_path, vec![0xFF; 32]).await.unwrap();
        provider.save(ConnectorState(vec![1])).await.unwrap();
        let loaded = provider.load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![1]);
        assert!(!provider.tmp_path.exists());
    }

    #[tokio::test]
    async fn given_state_saved_when_provider_recreated_should_resume_from_disk() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("source_test.state");
        let path_str = path.to_string_lossy().to_string();
        FileStateProvider::new(path_str.clone())
            .save(ConnectorState(vec![7, 7, 7]))
            .await
            .unwrap();
        let resumed = FileStateProvider::new(path_str)
            .load()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.0, vec![7, 7, 7]);
    }

    #[tokio::test]
    async fn given_concurrent_saves_when_completed_should_yield_untorn_state() {
        use std::sync::Arc;
        let dir = TempDir::new().unwrap();
        let provider = Arc::new(provider_in(&dir, "source_test.state"));
        let mut handles = Vec::new();
        for byte in 0u8..16 {
            let provider = provider.clone();
            handles.push(tokio::spawn(async move {
                provider.save(ConnectorState(vec![byte; 64])).await
            }));
        }
        for handle in handles {
            handle.await.unwrap().unwrap();
        }
        let loaded = provider.load().await.unwrap().unwrap();
        assert_eq!(loaded.0.len(), 64);
        assert!(loaded.0.iter().all(|byte| *byte == loaded.0[0]));
        assert!(!provider.tmp_path.exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn given_two_providers_of_one_path_when_saving_at_once_should_keep_one_whole_state() {
        for _ in 0..20 {
            let dir = TempDir::new().unwrap();
            let older = Arc::new(provider_in(&dir, "source_test.state"));
            let newer = Arc::new(provider_in(&dir, "source_test.state"));

            let older_save = tokio::spawn({
                let older = Arc::clone(&older);
                async move { older.save(ConnectorState(vec![1; LARGE_STATE])).await }
            });
            let newer_save = tokio::spawn({
                let newer = Arc::clone(&newer);
                async move { newer.save(ConnectorState(vec![2; LARGE_STATE])).await }
            });
            let older_saved = older_save.await.unwrap();
            let newer_saved = newer_save.await.unwrap();

            assert!(older_saved.is_ok(), "{older_saved:?}");
            assert!(newer_saved.is_ok(), "{newer_saved:?}");
            let loaded = newer.load().await.unwrap().unwrap();
            assert_eq!(loaded.0.len(), LARGE_STATE);
            assert!(
                loaded.0.iter().all(|byte| *byte == loaded.0[0]),
                "the state must be the bytes of one save"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn given_an_aborted_save_when_a_new_provider_saves_should_keep_the_new_state() {
        const WAIT_BUDGET: Duration = Duration::from_secs(5);
        for round in 0..10 {
            let dir = TempDir::new().unwrap();
            let older = Arc::new(provider_in(&dir, "source_test.state"));
            let newer = Arc::new(provider_in(&dir, "source_test.state"));
            let mut barrier = RenameBarrier::arm(older.path.clone());

            let older_save = tokio::spawn({
                let older = Arc::clone(&older);
                async move { older.save(ConnectorState(vec![1; 64])).await }
            });
            // Pause the older save after writing its tmp file and before renaming it.
            barrier.wait_until_paused(WAIT_BUDGET).await;
            older_save.abort();

            let newer_save = tokio::spawn({
                let newer = Arc::clone(&newer);
                async move { newer.save(ConnectorState(vec![2; 64])).await }
            });
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(
                !newer_save.is_finished(),
                "round {round}: the newer save must wait for the aborted save's file operations"
            );
            barrier.release();

            tokio::time::timeout(WAIT_BUDGET, newer_save)
                .await
                .expect("the newer save should finish once the aborted save completes")
                .unwrap()
                .unwrap();

            let loaded = newer.load().await.unwrap().unwrap();
            assert_eq!(
                loaded.0,
                vec![2; 64],
                "round {round}: the aborted save must not reach the newer state"
            );
        }
    }

    #[tokio::test]
    async fn given_empty_state_when_saved_then_loaded_should_return_none() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        provider.save(ConnectorState(Vec::new())).await.unwrap();
        assert!(provider.load().await.unwrap().is_none());
    }

    #[test]
    fn given_path_with_filename_when_tmp_path_built_should_append_tmp_suffix() {
        let p = PathBuf::from("/tmp/state/source_x.state");
        assert_eq!(
            tmp_path_for(&p),
            PathBuf::from("/tmp/state/source_x.state.tmp")
        );
    }

    #[test]
    fn given_path_without_filename_when_tmp_path_built_should_yield_bare_tmp() {
        let p = PathBuf::from("/");
        assert_eq!(tmp_path_for(&p).file_name().unwrap(), ".tmp");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn given_saved_state_when_inspected_on_unix_should_have_mode_0o600() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        provider.save(ConnectorState(vec![1, 2, 3])).await.unwrap();
        let mode = std::fs::metadata(&provider.path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "state file should be owner-only");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn given_unreadable_file_when_loaded_should_return_read_error() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        provider.save(ConnectorState(vec![7])).await.unwrap();
        let mut perms = std::fs::metadata(&provider.path).unwrap().permissions();
        perms.set_mode(0o000);
        std::fs::set_permissions(&provider.path, perms.clone()).unwrap();
        let result = provider.load().await;
        // restore so TempDir can clean up
        perms.set_mode(0o600);
        std::fs::set_permissions(&provider.path, perms).unwrap();
        assert!(
            matches!(result, Err(Error::CannotReadStateFile)),
            "expected CannotReadStateFile, got {result:?}"
        );
    }

    #[test]
    fn given_default_config_when_factory_built_should_use_file_backend() {
        let dir = TempDir::new().unwrap();
        let config = StateConfig {
            path: dir.path().join("state").to_string_lossy().to_string(),
            ..StateConfig::default()
        };
        let factory = factory_from_config(&config).expect("file factory should build");
        assert!(
            matches!(factory.storage_for("test"), Ok(StateStorage::File(_))),
            "default storage must remain the file backend"
        );
        assert!(
            dir.path().join("state").is_dir(),
            "the file arm still creates the state directory at boot"
        );
    }

    #[test]
    fn given_http_storage_without_url_when_factory_built_should_fail() {
        let config = StateConfig {
            storage: StateStorageKind::Http,
            ..StateConfig::default()
        };
        let result = factory_from_config(&config);
        assert!(
            matches!(result, Err(RuntimeError::InvalidConfiguration(ref message)) if message.contains("state.http.url")),
            "http storage without a url must fail boot"
        );
    }

    #[test]
    fn given_http_storage_with_url_when_factory_built_should_use_http_backend() {
        let mut config = StateConfig {
            storage: StateStorageKind::Http,
            ..StateConfig::default()
        };
        config.http.url = "http://localhost:1/state".to_string();
        let factory = factory_from_config(&config).expect("http factory should build");
        assert!(matches!(
            factory.storage_for("test"),
            Ok(StateStorage::Http(_))
        ));
    }

    #[tokio::test]
    async fn given_target_path_is_directory_when_save_called_should_fail() {
        let dir = TempDir::new().unwrap();
        let provider = provider_in(&dir, "source_test.state");
        // Pre-create the target path as a non-empty directory so rename fails.
        std::fs::create_dir(&provider.path).unwrap();
        std::fs::write(provider.path.join("blocker"), b"x").unwrap();
        let result = provider.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(result, Err(Error::CannotWriteStateFile)),
            "expected CannotWriteStateFile, got {result:?}"
        );
        assert!(!provider.tmp_path.exists(), "tmp should be cleaned up");
    }
}
