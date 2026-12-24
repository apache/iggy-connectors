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

use std::net::TcpListener;
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use reqwest::{Client, StatusCode};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, timeout};

const CONFIG_PATH: &str = "tests/runtime/shutdown.toml";
const SOURCE_KEY: &str = "random_shutdown";
const SOURCE_OPENED: &str = "Opened random source connector with ID: ";
const SOURCE_CLOSED: &str = "Random source connector with ID: ";
const SINK_OPENED: &str = "Opened faulty sink connector with ID: ";
const SINK_CLOSING: &str = "Closing faulty sink connector with ID: ";
const SINK_CLOSED: &str = "Faulty sink connector with ID: ";
const API_STARTED: &str = "Started iggy-connectors HTTP API on: ";
const LOG_BUDGET: Duration = Duration::from_secs(60);
const LOG_POLL_INTERVAL: Duration = Duration::from_millis(50);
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
    let mut runtime = RuntimeProcess::start(harness);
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
    let mut runtime = RuntimeProcess::start(harness);
    runtime.wait_for_log(API_STARTED).await;
    runtime.signal("TERM").await;
    // Sources stop before sinks, so the source is stopped while the sink still closes.
    runtime.wait_for_log(SINK_CLOSING).await;

    let response = Client::new()
        .post(format!("{}/sources/{SOURCE_KEY}/restart", runtime.http_url))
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
    let mut runtime = RuntimeProcess::start(harness);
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
    let mut runtime = RuntimeProcess::start(harness);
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

/// Counts the close lines of the plugin whose lines start with `prefix`.
fn count_closes(logs: &str, prefix: &str) -> usize {
    logs.lines()
        .filter(|line| line.contains(prefix) && line.contains("closed."))
        .count()
}

/// A runtime process with its output collected as it arrives.
struct RuntimeProcess {
    child: Child,
    http_url: String,
    logs: Arc<Mutex<String>>,
    _state_dir: TempDir,
}

impl RuntimeProcess {
    fn start(harness: &TestHarness) -> Self {
        let address = TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("reserve the HTTP address")
            .to_string();
        let server = harness.server().tcp_addr().expect("server TCP address");
        let state_dir = TempDir::new().expect("create the state directory");
        let mut child = Command::new(env!("CARGO_BIN_EXE_iggy-connectors"))
            .env("IGGY_CONNECTORS_CONFIG_PATH", CONFIG_PATH)
            .env("IGGY_CONNECTORS_STATE_PATH", state_dir.path())
            .env("IGGY_CONNECTORS_IGGY_ADDRESS", server.to_string())
            .env("IGGY_CONNECTORS_HTTP_ADDRESS", &address)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn iggy-connectors");
        let logs = Arc::new(Mutex::new(String::new()));
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        for output in [
            Box::new(stdout) as Box<dyn tokio::io::AsyncRead + Unpin + Send>,
            Box::new(stderr),
        ] {
            let logs = logs.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(output).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let mut logs = logs.lock().unwrap();
                    logs.push_str(&line);
                    logs.push('\n');
                }
            });
        }
        Self {
            child,
            http_url: format!("http://{address}"),
            logs,
            _state_dir: state_dir,
        }
    }

    fn logs(&self) -> String {
        self.logs.lock().unwrap().clone()
    }

    async fn wait_for_log(&self, expected: &str) {
        let deadline = Instant::now() + LOG_BUDGET;
        while !self.logs().contains(expected) {
            assert!(
                Instant::now() < deadline,
                "the runtime should log {expected:?}: {}",
                self.logs()
            );
            sleep(LOG_POLL_INTERVAL).await;
        }
    }

    async fn signal(&self, name: &str) {
        let pid = self.child.id().expect("the runtime should still run");
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(pid.to_string())
            .status()
            .await
            .expect("run kill");
        assert!(status.success(), "kill -{name} {pid} failed");
    }

    async fn wait_for_exit(&mut self, budget: Duration) -> ExitStatus {
        let status = timeout(budget, self.child.wait())
            .await
            .unwrap_or_else(|_| {
                panic!("the runtime should exit within {budget:?}: {}", self.logs())
            })
            .expect("wait for the runtime");
        // The readers may still hold the last lines.
        sleep(LOG_POLL_INTERVAL).await;
        if let Some(signal) = status.signal() {
            println!("The runtime ended by signal {signal}");
        }
        status
    }
}
