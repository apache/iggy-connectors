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

//! The HTTP API of a runtime that a test started itself on a copy of a configuration directory.

use std::ffi::OsStr;
use std::path::Path;
use std::time::Duration;

use integration::harness::TestHarness;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};

use crate::runtime_process::{API_STARTED, RuntimeProcess};

const STATUS_BUDGET: Duration = Duration::from_secs(30);
const STATUS_INTERVAL: Duration = Duration::from_millis(200);

/// Starts the runtime of `config_path` on a copy of `config_dir`, which it returns with it, so a
/// test can change the configurations without touching the checked-in ones.
pub async fn start_runtime_on_copy(
    harness: &TestHarness,
    config_path: &str,
    config_dir: impl AsRef<Path>,
    envs: &[(&str, &str)],
) -> (RuntimeProcess, TempDir) {
    let copy = TempDir::new().expect("create the configuration directory");
    for entry in std::fs::read_dir(config_dir).expect("list the configurations") {
        let path = entry.expect("read a configuration entry").path();
        let name = path.file_name().expect("a file name");
        std::fs::copy(&path, copy.path().join(name)).expect("copy a configuration");
    }
    let mut all_envs: Vec<(&str, &OsStr)> = envs
        .iter()
        .map(|(name, value)| (*name, OsStr::new(*value)))
        .collect();
    all_envs.push((
        "IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR",
        copy.path().as_os_str(),
    ));
    let runtime = RuntimeProcess::start(harness, config_path, &all_envs);
    runtime.wait_for_log(API_STARTED).await;
    (runtime, copy)
}

pub struct RuntimeApi {
    pub client: Client,
    pub url: String,
}

impl RuntimeApi {
    pub async fn new(runtime: &RuntimeProcess) -> Self {
        Self {
            client: Client::new(),
            url: runtime.http_url().await,
        }
    }

    pub async fn connector(&self, kind: &str, key: &str) -> Value {
        let response = self
            .client
            .get(format!("{}/{kind}/{key}", self.url))
            .send()
            .await
            .expect("connector request should complete");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{kind}/{key} should be listed"
        );
        response.json().await.expect("connector details")
    }

    pub async fn wait_for_status(&self, kind: &str, key: &str, status: &str) {
        let deadline = Instant::now() + STATUS_BUDGET;
        loop {
            let connector = self.connector(kind, key).await;
            if connector["status"] == status {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{kind}/{key} should become {status}: {connector}"
            );
            sleep(STATUS_INTERVAL).await;
        }
    }

    pub async fn active_config(&self, kind: &str, key: &str) -> Value {
        self.client
            .get(format!("{}/{kind}/{key}/configs/active", self.url))
            .send()
            .await
            .expect("active config request should complete")
            .json()
            .await
            .expect("active config")
    }

    /// Publishes `config` as the newest version and selects it, so a restart reads it whether
    /// it starts from the newest or from the active version.
    pub async fn publish_config(&self, kind: &str, key: &str, config: &Value) {
        let response = self
            .client
            .post(format!("{}/{kind}/{key}/configs", self.url))
            .json(config)
            .send()
            .await
            .expect("create config request should complete");
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(
            status,
            StatusCode::OK,
            "{kind}/{key} config {config}: {body}"
        );
        let created: Value = serde_json::from_str(&body).expect("created config");
        let version = created["version"].clone();
        let selected = self
            .client
            .put(format!("{}/{kind}/{key}/configs/active", self.url))
            .json(&serde_json::json!({ "version": version }))
            .send()
            .await
            .expect("activate request should complete");
        assert!(
            selected.status().is_success(),
            "{kind}/{key} version {version} should become active"
        );
    }

    /// Publishes the active configuration again with `edit` applied, like
    /// [`RuntimeApi::publish_config`].
    pub async fn publish_active_config_with(
        &self,
        kind: &str,
        key: &str,
        edit: impl FnOnce(&mut Value),
    ) {
        let mut config = self.active_config(kind, key).await;
        edit(&mut config);
        self.publish_config(kind, key, &config).await;
    }

    pub async fn restart(&self, kind: &str, key: &str) -> (StatusCode, String) {
        let response = self
            .client
            .post(format!("{}/{kind}/{key}/restart", self.url))
            .send()
            .await
            .expect("restart request should complete");
        let status = response.status();
        (status, response.text().await.unwrap_or_default())
    }
}
