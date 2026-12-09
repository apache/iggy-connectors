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

//! A restart through the API runs the same configuration version as a start
//! of the runtime process. Each connector in `config_versions_config/` has
//! versions 0 and 1, and its `.active_versions.toml` keeps version 0 active,
//! as after a rollback with `PUT .../configs/active`.

use iggy_connector_sdk::api::ConnectorStatus;
use integration::harness::seeds;
use integration::iggy_harness;
use reqwest::Client;
use serde::Deserialize;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const SINK_KEY: &str = "stdout_versioned";
const SOURCE_KEY: &str = "random_versioned";
const ACTIVE_VERSION: u64 = 0;
const STATUS_BUDGET: Duration = Duration::from_secs(30);
const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Deserialize)]
struct ConfigVersion {
    version: u64,
}

#[derive(Debug, Deserialize)]
struct ConnectorInfo {
    status: ConnectorStatus,
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/config_versions.toml")),
    seed = seeds::connector_stream
)]
async fn given_sink_rolled_back_to_older_version_when_restarted_through_api_should_run_active_version(
    harness: &TestHarness,
) {
    let api_url = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();

    assert_restart_runs_active_version(&api_url, "sinks", SINK_KEY).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/config_versions.toml")),
    seed = seeds::connector_stream
)]
async fn given_source_rolled_back_to_older_version_when_restarted_through_api_should_run_active_version(
    harness: &TestHarness,
) {
    let api_url = harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url();

    assert_restart_runs_active_version(&api_url, "sources", SOURCE_KEY).await;
}

/// `connectors` is the path segment of the connector type, `sinks` or
/// `sources`.
async fn assert_restart_runs_active_version(api_url: &str, connectors: &str, key: &str) {
    let http = Client::new();
    wait_for_running(&http, api_url, connectors, key).await;
    assert_eq!(
        running_version(&http, api_url, connectors, key).await,
        ACTIVE_VERSION,
        "the runtime start should run the active version of {connectors}/{key}"
    );

    let response = http
        .post(format!("{api_url}/{connectors}/{key}/restart"))
        .send()
        .await
        .expect("restart request should complete");
    assert_eq!(response.status().as_u16(), 204, "restart should succeed");

    wait_for_running(&http, api_url, connectors, key).await;
    assert_eq!(
        running_version(&http, api_url, connectors, key).await,
        ACTIVE_VERSION,
        "the restart should run the active version of {connectors}/{key}, not the highest"
    );
}

/// The version of the configuration that the connector runs, which
/// `GET .../configs/active` reads from the running connector.
async fn running_version(http: &Client, api_url: &str, connectors: &str, key: &str) -> u64 {
    http.get(format!("{api_url}/{connectors}/{key}/configs/active"))
        .send()
        .await
        .expect("active config request should complete")
        .error_for_status()
        .expect("active config endpoint should succeed")
        .json::<ConfigVersion>()
        .await
        .expect("active config response should decode")
        .version
}

async fn wait_for_running(http: &Client, api_url: &str, connectors: &str, key: &str) {
    let deadline = Instant::now() + STATUS_BUDGET;
    loop {
        let info: ConnectorInfo = http
            .get(format!("{api_url}/{connectors}/{key}"))
            .send()
            .await
            .expect("connector request should complete")
            .error_for_status()
            .expect("connector endpoint should succeed")
            .json()
            .await
            .expect("connector response should decode");
        if info.status == ConnectorStatus::Running {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{connectors}/{key} should be running within {STATUS_BUDGET:?}, last status: {:?}",
            info.status
        );
        sleep(STATUS_POLL_INTERVAL).await;
    }
}
