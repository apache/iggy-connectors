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

//! Signals sent to a runtime process that the test starts itself. The runtime opens a random
//! source and then a sink that opens and closes slowly, which holds its startup and its shutdown
//! open long enough to send a signal or a request in between.

use std::time::Duration;

use integration::harness::{TestBinary, seeds};
use integration::iggy_harness;
use reqwest::{Client, StatusCode};
use tempfile::TempDir;
use tokio::time::{Instant, sleep, timeout};

use crate::runtime_process::{API_STARTED, RuntimeProcess};

const CONFIG_PATH: &str = "tests/runtime/shutdown.toml";
const SOURCE_KEY: &str = "random_shutdown";
const SOURCE_OPENED: &str = "Opened random source connector with ID: ";
const SOURCE_CLOSED: &str = "Random source connector with ID: ";
const SINK_OPENED: &str = "Opened faulty sink connector with ID: ";
const SINK_CLOSING: &str = "Closing faulty sink connector with ID: ";
const SINK_CLOSED: &str = "Faulty sink connector with ID: ";
/// Longer than the 8 s that the slow sink takes to close, so the runtime exits within it only
/// once its shutdown is complete.
const EXIT_BUDGET: Duration = Duration::from_secs(30);
/// Much shorter than the close of the slow sink, so only an exit that skips it passes.
const FORCED_EXIT_BUDGET: Duration = Duration::from_secs(3);
const FORCED_EXIT_CODE: i32 = 130;

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_signal_while_plugins_open_when_runtime_stops_should_close_every_opened_plugin(
    harness: &TestHarness,
) {
    let mut runtime = RuntimeProcess::start(harness, CONFIG_PATH, &[]);
    runtime.wait_for_log(SOURCE_OPENED).await;

    runtime.signal("TERM").await;

    let status = runtime.wait_for_exit(EXIT_BUDGET).await;
    let logs = runtime.logs();
    assert!(
        status.success(),
        "the runtime should stop cleanly, got {status:?}: {logs}"
    );
    assert_eq!(
        count_closes(&logs, SOURCE_CLOSED),
        1,
        "the opened source should be closed: {logs}"
    );
    assert_eq!(
        logs.matches(SINK_OPENED).count(),
        count_closes(&logs, SINK_CLOSED),
        "every opened sink should be closed: {logs}"
    );
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_stopped_source_when_restarted_during_shutdown_should_refuse_the_restart(
    harness: &TestHarness,
) {
    let mut runtime = RuntimeProcess::start(harness, CONFIG_PATH, &[]);
    runtime.wait_for_log(API_STARTED).await;
    runtime.signal("TERM").await;
    // Sources and sinks stop together, so the fast source closes while the slow sink still closes.
    runtime
        .wait_for_log("Closed source connector with ID: ")
        .await;
    runtime.wait_for_log(SINK_CLOSING).await;

    let response = Client::new()
        .post(format!(
            "{}/sources/{SOURCE_KEY}/restart",
            runtime.http_url().await
        ))
        .send()
        .await
        .expect("restart request should complete");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();

    let exit = runtime.wait_for_exit(EXIT_BUDGET).await;
    let logs = runtime.logs();
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a restart during the shutdown should be refused, got: {body}"
    );
    assert!(body.contains("shutting_down"), "unexpected reply: {body}");
    assert_eq!(
        logs.matches(SOURCE_OPENED).count(),
        count_closes(&logs, SOURCE_CLOSED),
        "every opened source should be closed: {logs}"
    );
    assert!(
        exit.success(),
        "the runtime should stop cleanly, got {exit:?}: {logs}"
    );
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_hanging_shutdown_when_interrupted_again_should_exit_at_once(harness: &TestHarness) {
    let mut runtime = RuntimeProcess::start(harness, CONFIG_PATH, &[]);
    runtime.wait_for_log(API_STARTED).await;
    runtime.signal("TERM").await;
    runtime.wait_for_log(SINK_CLOSING).await;

    runtime.signal("INT").await;

    let status = runtime.wait_for_exit(FORCED_EXIT_BUDGET).await;
    assert_eq!(
        status.code(),
        Some(FORCED_EXIT_CODE),
        "a second SIGINT should end the runtime at once, got {status:?}: {}",
        runtime.logs()
    );
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_hanging_shutdown_when_terminated_again_should_finish_the_shutdown(
    harness: &TestHarness,
) {
    let mut runtime = RuntimeProcess::start(harness, CONFIG_PATH, &[]);
    runtime.wait_for_log(API_STARTED).await;
    runtime.signal("TERM").await;
    runtime.wait_for_log(SINK_CLOSING).await;

    runtime.signal("TERM").await;

    let status = runtime.wait_for_exit(EXIT_BUDGET).await;
    let logs = runtime.logs();
    assert!(
        status.success(),
        "a repeated SIGTERM should not cut the shutdown short, got {status:?}: {logs}"
    );
    assert!(
        logs.contains("Received SIGTERM again"),
        "the repeated SIGTERM should be logged: {logs}"
    );
    assert_eq!(count_closes(&logs, SINK_CLOSED), 1, "{logs}");
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_sink_restart_retrying_unreachable_server_when_terminated_should_shut_down_promptly(
    harness: &mut TestHarness,
) {
    let config_dir = TempDir::new().expect("create config dir");
    std::fs::write(
        config_dir.path().join("sink_fast_0.toml"),
        r#"
type = "sink"
key = "fast_sink"
enabled = true
version = 0
name = "Fast sink"
path = "libiggy_connector_test_plugin"

[[streams]]
stream = "test_stream"
topics = ["test_topic"]
schema = "json"
batch_length = 100
max_wait = "200ms"
consumer_group = "fast_sink_connector"

[plugin_config]
"#,
    )
    .expect("write sink config");

    let mut runtime = RuntimeProcess::start(
        harness,
        CONFIG_PATH,
        &[(
            "IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR",
            config_dir.path().as_os_str(),
        )],
    );
    let http_url = runtime.http_url().await;

    // Make Iggy unreachable so the sink restart's default client connect retries without a limit.
    harness.server_mut().stop().expect("stop iggy server");

    let restart = tokio::spawn({
        let http_url = http_url.clone();
        async move {
            Client::new()
                .post(format!("{http_url}/sinks/fast_sink/restart"))
                .send()
                .await
        }
    });

    // Wait until stop_connector has closed the old sink and start_connector has entered connect.
    let closed_marker = "Closed sink connector with ID: ";
    runtime.wait_for_log(closed_marker).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let logs = runtime.logs();
        let entered_connect = logs
            .rsplit_once(closed_marker)
            .is_some_and(|(_, after)| after.contains("for Iggy authentication"));
        if entered_connect {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restart did not reach sink client connect in time: {logs}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    runtime.signal("TERM").await;

    let response = timeout(Duration::from_secs(10), restart)
        .await
        .expect("shutdown should interrupt the sink restart connect promptly")
        .expect("restart task should not panic")
        .expect("restart request should receive a response");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let exit = runtime.wait_for_exit(Duration::from_secs(10)).await;
    let logs = runtime.logs();
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "interrupted restart should report shutting_down, got: {body}"
    );
    assert!(body.contains("shutting_down"), "unexpected reply: {body}");
    assert!(
        exit.success(),
        "the runtime should stop cleanly after interrupting the connect, got {exit:?}: {logs}"
    );
}

/// Counts the close lines of the plugin whose lines start with `prefix`.
fn count_closes(logs: &str, prefix: &str) -> usize {
    logs.lines()
        .filter(|line| line.contains(prefix) && line.contains("closed."))
        .count()
}
