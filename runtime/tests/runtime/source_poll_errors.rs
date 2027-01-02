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

//! Counts the errors that a source returns from `poll()`, in a runtime that the test starts
//! itself.

use std::time::Duration;

use iggy_connector_sdk::api::{ConnectorRuntimeStats, ConnectorStats, ConnectorStatus};
use integration::harness::seeds;
use integration::iggy_harness;
use reqwest::{Client, StatusCode};
use tokio::time::{Instant, sleep};

use crate::runtime_process::RuntimeProcess;

const CONFIG_PATH: &str = "tests/runtime/source_poll_errors.toml";
const SOURCE_KEY: &str = "failing_polls";
/// `failing_polls` in the plugin configuration. Every instance fails that many polls first.
const FAILING_POLLS: u64 = 3;
/// Part of the warnings about a source without the poll error callback.
const NOT_COUNTED: &str = "poll errors are not counted";
const DELIVERY_BUDGET: Duration = Duration::from_secs(30);
const STATS_INTERVAL: Duration = Duration::from_millis(100);

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_a_source_whose_polls_fail_when_it_recovers_should_have_counted_each_error_once(
    harness: &TestHarness,
) {
    let runtime = RuntimeProcess::start(harness, CONFIG_PATH, &[]);
    let http_url = runtime.http_url().await;
    let client = Client::new();

    let source = wait_for_delivery(&client, &http_url, 0).await;
    assert_poll_errors(&client, &http_url, &source, FAILING_POLLS).await;

    let response = client
        .post(format!("{http_url}/sources/{SOURCE_KEY}/restart"))
        .send()
        .await
        .expect("the restart request should complete");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let sent = source_stats(&client, &http_url).await.messages_sent;
    let source = wait_for_delivery(&client, &http_url, sent.unwrap_or_default()).await;
    assert_poll_errors(&client, &http_url, &source, 2 * FAILING_POLLS).await;
    let logs = runtime.logs();
    assert!(
        !logs.contains(NOT_COUNTED),
        "a source that accepts the callback should start without a warning: {logs}"
    );
}

/// Waits until the source sent more than `sent` messages, so the failing polls are over.
async fn wait_for_delivery(client: &Client, http_url: &str, sent: u64) -> ConnectorStats {
    let deadline = Instant::now() + DELIVERY_BUDGET;
    loop {
        let source = source_stats(client, http_url).await;
        if source.messages_sent.is_some_and(|count| count > sent) {
            return source;
        }
        assert!(
            Instant::now() < deadline,
            "{SOURCE_KEY} should deliver after its failed polls: {source:?}"
        );
        sleep(STATS_INTERVAL).await;
    }
}

async fn source_stats(client: &Client, http_url: &str) -> ConnectorStats {
    let stats: ConnectorRuntimeStats = client
        .get(format!("{http_url}/stats"))
        .send()
        .await
        .expect("the stats request should complete")
        .json()
        .await
        .expect("runtime stats");
    stats
        .connectors
        .into_iter()
        .find(|connector| connector.key == SOURCE_KEY)
        .expect("the source should be in the stats")
}

async fn assert_poll_errors(
    client: &Client,
    http_url: &str,
    source: &ConnectorStats,
    expected: u64,
) {
    assert_eq!(source.errors, expected);
    assert_eq!(source.status, ConnectorStatus::Running);
    let metrics = client
        .get(format!("{http_url}/metrics"))
        .send()
        .await
        .expect("the metrics request should complete")
        .text()
        .await
        .expect("runtime metrics");
    let sample = metrics
        .lines()
        .find(|line| line.starts_with("iggy_connector_errors_total{") && line.contains(SOURCE_KEY))
        .unwrap_or_else(|| panic!("the source should have an errors series: {metrics}"));
    assert!(
        sample.ends_with(&format!(" {expected}")),
        "expected {expected} errors: {sample}"
    );
}
