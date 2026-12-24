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

//! Restarts of a source while a save of its state is slow, against an HTTP state server that
//! keeps the conditional-write contract: a write that arrives while another one runs waits for
//! it, and a repeat of a running write answers 409.

use async_trait::async_trait;
use iggy_connector_sdk::api::{ConnectorRuntimeStats, ConnectorStatus, SourceInfoResponse};
use integration::harness::{TestBinaryError, TestFixture, TestHarness, seeds};
use integration::iggy_harness;
use reqwest::header::{ETAG, HeaderName, IF_MATCH, IF_NONE_MATCH};
use reqwest::{Client, Method, StatusCode};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::time::sleep;
use wiremock::matchers::path;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const SOURCE_KEY: &str = "random_http_state";
const RESOURCE_PATH: &str = "/source_random_http_state";
const IDEMPOTENCY_KEY_HEADER: HeaderName = HeaderName::from_static("idempotency-key");
const WAIT_DEADLINE: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(20);
const CLOSED_COUNT: &str = "closed. Total messages produced: ";
const RESTORED_COUNT: &str = ". Messages produced: ";
/// Longer than the 2 s timeout of a save, so the runtime gives up on the save before the state
/// server stores it.
const LATE_COMMIT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct SlowState {
    version: u64,
    body: Vec<u8>,
    committed: HashMap<String, (Vec<u8>, u64)>,
    running: Option<RunningWrite>,
    answer_delay: Duration,
    defer_next_commit: Option<Duration>,
    /// When the answer to the last write leaves.
    answered_at: Option<Instant>,
}

struct RunningWrite {
    key: String,
    body: Vec<u8>,
    commits_at: Instant,
}

impl SlowState {
    fn commit(&mut self, key: String, body: Vec<u8>) -> u64 {
        self.version += 1;
        self.body.clone_from(&body);
        self.committed.insert(key, (body, self.version));
        self.version
    }

    fn finish_running_write(&mut self) {
        if self
            .running
            .as_ref()
            .is_some_and(|running| Instant::now() >= running.commits_at)
            && let Some(running) = self.running.take()
        {
            self.commit(running.key, running.body);
        }
    }
}

#[derive(Default)]
struct SlowStateStore {
    state: Mutex<SlowState>,
    refused_writes: AtomicU64,
}

impl SlowStateStore {
    fn lock(&self) -> MutexGuard<'_, SlowState> {
        self.state.lock().expect("state store lock")
    }

    fn version(&self) -> u64 {
        let mut state = self.lock();
        state.finish_running_write();
        state.version
    }

    fn answer_writes_after(&self, delay: Duration) {
        self.lock().answer_delay = delay;
    }

    fn defer_next_commit(&self, delay: Duration) {
        self.lock().defer_next_commit = Some(delay);
    }

    /// Whether a write waits for its answer, with time to spare for a restart request.
    fn write_runs(&self) -> bool {
        let state = self.lock();
        state.running.is_some()
            || state
                .answered_at
                .is_some_and(|answered| answered > Instant::now() + Duration::from_millis(200))
    }

    fn reply(&self, request: &Request) -> ResponseTemplate {
        let mut state = self.lock();
        state.finish_running_write();
        if request.method == Method::GET {
            if state.version == 0 {
                return ResponseTemplate::new(404);
            }
            return ResponseTemplate::new(200)
                .insert_header(ETAG, etag_of(state.version).as_str())
                .set_body_bytes(state.body.clone());
        }
        let Some(key) = request
            .headers
            .get(&IDEMPOTENCY_KEY_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
        else {
            return ResponseTemplate::new(400);
        };
        if let Some(running) = &state.running {
            if running.key == key {
                return ResponseTemplate::new(409);
            }
            // The write waits for the running one, after which its condition no longer holds.
            let wait = running.commits_at.saturating_duration_since(Instant::now());
            self.refused_writes.fetch_add(1, Ordering::SeqCst);
            return ResponseTemplate::new(412).set_delay(wait);
        }
        if let Some((body, version)) = state.committed.get(&key) {
            if *body != request.body {
                return ResponseTemplate::new(409);
            }
            return ResponseTemplate::new(200).insert_header(ETAG, etag_of(*version).as_str());
        }
        let condition_holds = if state.version == 0 {
            request
                .headers
                .get(IF_NONE_MATCH)
                .is_some_and(|value| value.as_bytes() == b"*")
        } else {
            request
                .headers
                .get(IF_MATCH)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value == etag_of(state.version))
        };
        if !condition_holds {
            self.refused_writes.fetch_add(1, Ordering::SeqCst);
            return ResponseTemplate::new(412);
        }
        if let Some(delay) = state.defer_next_commit.take() {
            let version = state.version + 1;
            state.running = Some(RunningWrite {
                key,
                body: request.body.clone(),
                commits_at: Instant::now() + delay,
            });
            return ResponseTemplate::new(200)
                .insert_header(ETAG, etag_of(version).as_str())
                .set_delay(delay);
        }
        let version = state.commit(key, request.body.clone());
        state.answered_at = Some(Instant::now() + state.answer_delay);
        ResponseTemplate::new(200)
            .insert_header(ETAG, etag_of(version).as_str())
            .set_delay(state.answer_delay)
    }
}

fn etag_of(version: u64) -> String {
    format!("\"v{version}\"")
}

struct SlowStateResponder(Arc<SlowStateStore>);

impl Respond for SlowStateResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        self.0.reply(request)
    }
}

pub struct SlowStateFixture {
    server: MockServer,
    store: Arc<SlowStateStore>,
}

#[async_trait]
impl TestFixture for SlowStateFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let server = MockServer::start().await;
        let store = Arc::new(SlowStateStore::default());
        Mock::given(path(RESOURCE_PATH))
            .respond_with(SlowStateResponder(Arc::clone(&store)))
            .mount(&server)
            .await;
        Ok(Self { server, store })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([(
            "IGGY_CONNECTORS_STATE_HTTP_URL".to_string(),
            self.server.uri(),
        )])
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/http_state.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_slow_save_when_the_source_restarts_should_close_the_plugin_with_its_result(
    harness: &TestHarness,
    fixture: SlowStateFixture,
) {
    let api = Api::new(harness);
    wait_until("the first checkpoint", || fixture.store.version() > 0).await;
    fixture
        .store
        .answer_writes_after(Duration::from_millis(400));
    wait_until("a save in flight", || fixture.store.write_runs()).await;

    let status = api.restart().await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    let logs = wait_for_log(harness, RESTORED_COUNT).await;
    let closed = last_count(&logs, CLOSED_COUNT).expect("the first instance logs its count");
    let restored = last_count(&logs, RESTORED_COUNT).expect("the next instance logs its count");
    assert_eq!(
        closed, restored,
        "the closed plugin should know of every batch that its checkpoint holds"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/http_state.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_restart_request_dropped_during_a_slow_save_should_leave_the_source_running(
    harness: &TestHarness,
    fixture: SlowStateFixture,
) {
    let api = Api::new(harness);
    wait_until("the first checkpoint", || fixture.store.version() > 0).await;
    fixture
        .store
        .answer_writes_after(Duration::from_millis(1_200));
    wait_until("a save in flight", || fixture.store.write_runs()).await;

    let dropped = api
        .client
        .post(api.restart_url())
        .timeout(Duration::from_millis(300))
        .send()
        .await;
    assert!(
        dropped.is_err(),
        "the first request gives up during the stop"
    );
    let second = api.restart().await;
    assert!(
        matches!(second, StatusCode::NO_CONTENT | StatusCode::CONFLICT),
        "the second restart should run or wait for the first, got {second}"
    );
    fixture.store.answer_writes_after(Duration::ZERO);
    api.wait_for_status(ConnectorStatus::Running).await;
    // The first instance's save ends by now, and its task with it.
    sleep(Duration::from_millis(2_500)).await;

    let source = api.source().await;
    assert_eq!(source.status, ConnectorStatus::Running, "{source:?}");
    assert!(source.last_error.is_none(), "{source:?}");
    assert_eq!(api.stats().await.sources_running, 1);
    assert_eq!(fixture.store.refused_writes.load(Ordering::SeqCst), 0);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/http_state.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_save_that_commits_after_the_restart_should_keep_the_source_running(
    harness: &TestHarness,
    fixture: SlowStateFixture,
) {
    let api = Api::new(harness);
    wait_until("the first checkpoint", || fixture.store.version() > 0).await;
    fixture.store.defer_next_commit(LATE_COMMIT);
    wait_until("a save in flight", || fixture.store.write_runs()).await;
    let late_version = fixture.store.version() + 1;

    let status = api.restart().await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    wait_until("a checkpoint after the late one", || {
        fixture.store.version() > late_version
    })
    .await;
    let source = api.source().await;
    assert_eq!(source.status, ConnectorStatus::Running, "{source:?}");
    assert!(source.last_error.is_none(), "{source:?}");
    assert_eq!(fixture.store.refused_writes.load(Ordering::SeqCst), 0);
}

async fn wait_until<F: Fn() -> bool>(what: &str, condition: F) {
    let deadline = Instant::now() + WAIT_DEADLINE;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "timed out after {WAIT_DEADLINE:?} waiting for {what}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_log(harness: &TestHarness, expected: &str) -> String {
    let runtime = harness
        .connectors_runtime()
        .expect("connectors runtime handle should be available");
    let deadline = Instant::now() + WAIT_DEADLINE;
    loop {
        let (stdout, stderr) = runtime.collect_logs();
        let logs = format!("{stdout}\n{stderr}");
        if logs.contains(expected) {
            return logs;
        }
        assert!(
            Instant::now() < deadline,
            "timed out after {WAIT_DEADLINE:?} waiting for {expected:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The count that the last line holding `marker` names right after it.
fn last_count(logs: &str, marker: &str) -> Option<u64> {
    let (_, after) = logs.rsplit_once(marker)?;
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

struct Api {
    client: Client,
    url: String,
}

impl Api {
    fn new(harness: &TestHarness) -> Self {
        Self {
            client: Client::new(),
            url: harness
                .connectors_runtime()
                .expect("connectors runtime handle should be available")
                .http_url(),
        }
    }

    fn restart_url(&self) -> String {
        format!("{}/sources/{SOURCE_KEY}/restart", self.url)
    }

    async fn restart(&self) -> StatusCode {
        self.client
            .post(self.restart_url())
            .send()
            .await
            .expect("restart request should complete")
            .status()
    }

    async fn source(&self) -> SourceInfoResponse {
        self.client
            .get(format!("{}/sources/{SOURCE_KEY}", self.url))
            .send()
            .await
            .expect("source request should complete")
            .json()
            .await
            .expect("source details")
    }

    async fn stats(&self) -> ConnectorRuntimeStats {
        self.client
            .get(format!("{}/stats", self.url))
            .send()
            .await
            .expect("stats request should complete")
            .json()
            .await
            .expect("stats")
    }

    async fn wait_for_status(&self, expected: ConnectorStatus) {
        let deadline = Instant::now() + WAIT_DEADLINE;
        loop {
            let source = self.source().await;
            if source.status == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected:?}, last seen {source:?}"
            );
            sleep(POLL_INTERVAL).await;
        }
    }
}
