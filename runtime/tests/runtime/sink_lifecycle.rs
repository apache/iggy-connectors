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

//! Restarts of a sink and a source in a runtime that the test starts itself, on a copy of the
//! configuration directory that the test may change.

use std::ffi::OsStr;
use std::time::Duration;

use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};

use crate::runtime_process::{API_STARTED, RuntimeProcess};

const CONFIG_PATH: &str = "tests/runtime/sink_lifecycle.toml";
const CONFIG_DIR: &str = "tests/runtime/sink_lifecycle_config";
const SINK_KEY: &str = "faulty_lifecycle";
const SOURCE_KEY: &str = "random_lifecycle";
const SINK_OPENED: &str = "Opened faulty sink connector with ID: ";
const SINK_CLOSED: &str = "is closed.";
const RESTART_BEGAN: &str = "Restarting sink connector: faulty_lifecycle";
/// Well under the 3 s that the sink takes to close and to open, so a request that waits for
/// either one fails.
const HEALTH_TIMEOUT: Duration = Duration::from_secs(1);
const HEALTH_INTERVAL: Duration = Duration::from_millis(200);
const STATUS_BUDGET: Duration = Duration::from_secs(30);

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_one_worker_when_a_restart_closes_and_opens_a_slow_sink_should_keep_answering(
    harness: &TestHarness,
) {
    let (runtime, _config_dir) = start_runtime(harness, &[("TOKIO_WORKER_THREADS", "1")]).await;
    let api = Api::new(&runtime).await;
    api.wait_for_status("sinks", SINK_KEY, "running").await;

    let restart = tokio::spawn({
        let client = api.client.clone();
        let url = format!("{}/sinks/{SINK_KEY}/restart", api.url);
        async move { client.post(url).send().await }
    });
    runtime.wait_for_log(RESTART_BEGAN).await;
    let (overlap_status, overlap_body) = api.restart("sinks", SINK_KEY).await;
    assert_eq!(
        overlap_status,
        StatusCode::CONFLICT,
        "a restart that overlaps a running one should be refused: {overlap_body}"
    );
    let overlap: Value = serde_json::from_str(&overlap_body).expect("error response JSON");
    assert_eq!(overlap["code"], "restart_in_progress", "{overlap_body}");
    assert!(
        !restart.is_finished(),
        "the slow restart should still run when the overlapping one is refused"
    );
    while !restart.is_finished() {
        let started = Instant::now();
        let health = api
            .client
            .get(format!("{}/health", api.url))
            .timeout(HEALTH_TIMEOUT)
            .send()
            .await;
        assert!(
            health.is_ok_and(|response| response.status().is_success()),
            "the API should answer while the plugin closes or opens, waited {:?}",
            started.elapsed()
        );
        sleep(HEALTH_INTERVAL).await;
    }
    let response = restart
        .await
        .expect("the restart request should run")
        .expect("the restart request should complete");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let logs = runtime.logs();
    assert_eq!(
        logs.matches(SINK_OPENED).count(),
        2,
        "the restart should open a second instance: {logs}"
    );
    assert!(
        logs.contains(SINK_CLOSED),
        "the restart should close the first instance: {logs}"
    );
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_a_source_whose_restart_fails_when_listed_should_show_the_error(
    harness: &TestHarness,
) {
    let (runtime, _config_dir) = start_runtime(harness, &[]).await;
    let api = Api::new(&runtime).await;
    api.wait_for_status("sources", SOURCE_KEY, "running").await;
    let mut config = api.active_config("sources", SOURCE_KEY).await;
    config["plugin_config"]["max_count"] = Value::from("not a count");
    api.publish_config("sources", SOURCE_KEY, &config).await;

    let (status, body) = api.restart("sources", SOURCE_KEY).await;

    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "a start that fails after the stop should answer 500, got: {body}"
    );
    let reply: Value = serde_json::from_str(&body).expect("error response JSON");
    assert_eq!(
        reply["code"], "connector_start_failed",
        "a post-stop start failure must not reuse invalid_configuration: {body}"
    );
    let source = api.connector("sources", SOURCE_KEY).await;
    assert_eq!(source["status"], "error", "{source}");
    assert!(
        source["last_error"]["message"].is_string(),
        "the failed restart should leave its reason: {source}"
    );
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_a_sink_whose_open_fails_on_restart_should_answer_connector_start_failed(
    harness: &TestHarness,
) {
    let (runtime, _config_dir) = start_runtime(harness, &[]).await;
    let api = Api::new(&runtime).await;
    api.wait_for_status("sinks", SINK_KEY, "running").await;
    let mut config = api.active_config("sinks", SINK_KEY).await;
    config["plugin_config"]["open_delay_ms"] = Value::from("not a delay");
    api.publish_config("sinks", SINK_KEY, &config).await;

    let (status, body) = api.restart("sinks", SINK_KEY).await;

    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "a sink start that fails after the stop should answer 500, got: {body}"
    );
    let reply: Value = serde_json::from_str(&body).expect("error response JSON");
    assert_eq!(
        reply["code"], "connector_start_failed",
        "a post-stop sink start failure must not reuse invalid_configuration: {body}"
    );
    let sink = api.connector("sinks", SINK_KEY).await;
    assert_eq!(sink["status"], "error", "{sink}");
    assert!(
        sink["last_error"]["message"].is_string(),
        "the failed sink restart should leave its reason: {sink}"
    );
}

/// Starts the runtime on a copy of the configuration directory, which it returns with it.
async fn start_runtime(harness: &TestHarness, envs: &[(&str, &str)]) -> (RuntimeProcess, TempDir) {
    let config_dir = TempDir::new().expect("create the configuration directory");
    for entry in std::fs::read_dir(CONFIG_DIR).expect("list the configurations") {
        let path = entry.expect("read a configuration entry").path();
        let name = path.file_name().expect("a file name");
        std::fs::copy(&path, config_dir.path().join(name)).expect("copy a configuration");
    }
    let mut all_envs: Vec<(&str, &OsStr)> = envs
        .iter()
        .map(|(name, value)| (*name, OsStr::new(*value)))
        .collect();
    all_envs.push((
        "IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR",
        config_dir.path().as_os_str(),
    ));
    let runtime = RuntimeProcess::start(harness, CONFIG_PATH, &all_envs);
    runtime.wait_for_log(API_STARTED).await;
    (runtime, config_dir)
}

struct Api {
    client: Client,
    url: String,
}

impl Api {
    async fn new(runtime: &RuntimeProcess) -> Self {
        Self {
            client: Client::new(),
            url: runtime.http_url().await,
        }
    }

    async fn connector(&self, kind: &str, key: &str) -> Value {
        self.client
            .get(format!("{}/{kind}/{key}", self.url))
            .send()
            .await
            .expect("connector request should complete")
            .error_for_status()
            .expect("the connector should be listed")
            .json()
            .await
            .expect("connector details")
    }

    async fn wait_for_status(&self, kind: &str, key: &str, status: &str) {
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
            sleep(HEALTH_INTERVAL).await;
        }
    }

    async fn active_config(&self, kind: &str, key: &str) -> Value {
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
    async fn publish_config(&self, kind: &str, key: &str, config: &Value) {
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
        let selected = self
            .client
            .put(format!("{}/{kind}/{key}/configs/active", self.url))
            .json(&serde_json::json!({ "version": created["version"] }))
            .send()
            .await
            .expect("activate request should complete");
        assert!(
            selected.status().is_success(),
            "{kind}/{key} should select the new version"
        );
    }

    async fn restart(&self, kind: &str, key: &str) -> (StatusCode, String) {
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
