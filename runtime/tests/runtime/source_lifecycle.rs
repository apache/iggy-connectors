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

//! Restarts of a source whose plugin takes its time to open and to close, in a runtime that the
//! test starts itself.

use std::ffi::OsStr;
use std::time::Duration;

use integration::harness::seeds;
use integration::iggy_harness;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use tokio::time::{Instant, sleep};

use crate::runtime_process::{API_STARTED, RuntimeProcess};

const CONFIG_PATH: &str = "tests/runtime/source_lifecycle.toml";
const SOURCE_KEY: &str = "slow_lifecycle";
const SOURCE_OPENED: &str = "Opened slow source connector with ID: ";
const SOURCE_CLOSED: &str = "is closed. Delivered: ";
/// Well under the 3 s that the source takes to close and to open, so a request that waits for
/// either one fails.
const HEALTH_TIMEOUT: Duration = Duration::from_secs(1);
const HEALTH_INTERVAL: Duration = Duration::from_millis(200);
const STATUS_BUDGET: Duration = Duration::from_secs(30);

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_one_worker_when_a_restart_closes_and_opens_a_slow_source_should_keep_answering(
    harness: &TestHarness,
) {
    let runtime = RuntimeProcess::start(
        harness,
        CONFIG_PATH,
        &[("TOKIO_WORKER_THREADS", OsStr::new("1"))],
    );
    runtime.wait_for_log(API_STARTED).await;
    let http_url = runtime.http_url().await;
    let client = Client::new();
    wait_for_running(&client, &http_url).await;

    let restart = tokio::spawn({
        let client = client.clone();
        let url = format!("{http_url}/sources/{SOURCE_KEY}/restart");
        async move { client.post(url).send().await }
    });
    while !restart.is_finished() {
        let started = Instant::now();
        let health = client
            .get(format!("{http_url}/health"))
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
        logs.matches(SOURCE_OPENED).count(),
        2,
        "the restart should open a second instance: {logs}"
    );
    assert!(
        logs.contains(SOURCE_CLOSED),
        "the restart should close the first instance: {logs}"
    );
}

async fn wait_for_running(client: &Client, url: &str) {
    let deadline = Instant::now() + STATUS_BUDGET;
    loop {
        let source: Value = client
            .get(format!("{url}/sources/{SOURCE_KEY}"))
            .send()
            .await
            .expect("source request should complete")
            .json()
            .await
            .expect("source details");
        if source["status"] == "running" {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{SOURCE_KEY} should become running: {source}"
        );
        sleep(HEALTH_INTERVAL).await;
    }
}
