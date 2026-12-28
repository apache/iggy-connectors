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

//! A runtime process that a test starts itself, for what the harness cannot do with its own:
//! send it signals, or give it a configuration directory that the test may change.

use std::ffi::OsStr;
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use integration::harness::TestHarness;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

pub const API_STARTED: &str = "Started iggy-connectors HTTP API on: ";
const LOG_BUDGET: Duration = Duration::from_secs(60);
const LOG_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// A runtime process with its output collected as it arrives.
pub struct RuntimeProcess {
    child: Child,
    logs: Arc<Mutex<String>>,
    log_tasks: Vec<JoinHandle<()>>,
    _state_dir: TempDir,
}

impl RuntimeProcess {
    /// Starts the runtime with the runtime configuration at `config_path`, the state in a
    /// directory of its own and `envs` on top.
    ///
    /// The runtime binds a port of its own choice, since a port that the test reserved and
    /// released first can be taken by a parallel test before the runtime binds it. It logs at
    /// `info` unless `envs` says otherwise, because the tests wait for its `info` events.
    pub fn start(harness: &TestHarness, config_path: &str, envs: &[(&str, &OsStr)]) -> Self {
        let server = harness.server().tcp_addr().expect("server TCP address");
        let state_dir = TempDir::new().expect("create the state directory");
        let mut child = Command::new(env!("CARGO_BIN_EXE_iggy-connectors"))
            .env("IGGY_CONNECTORS_CONFIG_PATH", config_path)
            .env("IGGY_CONNECTORS_STATE_PATH", state_dir.path())
            .env("IGGY_CONNECTORS_IGGY_ADDRESS", server.to_string())
            .env("IGGY_CONNECTORS_HTTP_ADDRESS", "127.0.0.1:0")
            .env("RUST_LOG", "info")
            .envs(envs.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn iggy-connectors");
        let logs = Arc::new(Mutex::new(String::new()));
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let mut log_tasks = Vec::with_capacity(2);
        for output in [
            Box::new(stdout) as Box<dyn tokio::io::AsyncRead + Unpin + Send>,
            Box::new(stderr),
        ] {
            let logs = logs.clone();
            log_tasks.push(tokio::spawn(async move {
                let mut lines = BufReader::new(output).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let mut logs = logs.lock().unwrap();
                    logs.push_str(&line);
                    logs.push('\n');
                }
            }));
        }
        Self {
            child,
            logs,
            log_tasks,
            _state_dir: state_dir,
        }
    }

    pub fn logs(&self) -> String {
        self.logs.lock().unwrap().clone()
    }

    /// The URL of the HTTP API, from the address that the runtime logs once it listens.
    pub async fn http_url(&self) -> String {
        self.wait_for_log(API_STARTED).await;
        let logs = self.logs();
        let address = logs
            .split_once(API_STARTED)
            .and_then(|(_, rest)| {
                rest.split(|character: char| character.is_whitespace() || character == '\u{1b}')
                    .next()
            })
            .filter(|address| !address.is_empty())
            .unwrap_or_else(|| panic!("the runtime should log its HTTP address: {logs}"));
        format!("http://{address}")
    }

    pub async fn wait_for_log(&self, expected: &str) {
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

    #[cfg(unix)]
    pub async fn signal(&self, name: &str) {
        let pid = self.child.id().expect("the runtime should still run");
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(pid.to_string())
            .status()
            .await
            .expect("run kill");
        assert!(status.success(), "kill -{name} {pid} failed");
    }

    pub async fn stop(&mut self, budget: Duration) {
        #[cfg(unix)]
        {
            self.signal("TERM").await;
            let status = self.wait_for_exit(budget).await;
            assert!(
                status.success(),
                "the runtime should stop cleanly, got {status:?}: {}",
                self.logs()
            );
        }
        #[cfg(not(unix))]
        {
            self.child.kill().await.expect("kill the runtime");
            let _ = self.wait_for_exit(budget).await;
        }
    }

    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "Used directly by unix signal tests")
    )]
    pub async fn wait_for_exit(&mut self, budget: Duration) -> ExitStatus {
        let status = timeout(budget, self.child.wait())
            .await
            .unwrap_or_else(|_| {
                panic!("the runtime should exit within {budget:?}: {}", self.logs())
            })
            .expect("wait for the runtime");
        for task in self.log_tasks.drain(..) {
            timeout(LOG_BUDGET, task)
                .await
                .expect("log reader should finish after the runtime exits")
                .expect("log reader should not panic");
        }
        status
    }
}
