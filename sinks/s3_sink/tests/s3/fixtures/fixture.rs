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

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use integration::harness::seeds;
use integration::harness::{TestBinaryError, TestFixture};
use s3::Bucket;
use tracing::info;
use wiremock::matchers::{method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use iggy_connector_testing::{
    floci::{self, ACCESS_KEY, FlociContainer, REGION, SECRET_KEY},
    unique_container_name,
};

const TEST_BUCKET: &str = "iggy-s3-test";
const PROBE_UPLOAD_ID: &str = "probe-upload-id";

const ENV_SINK_PATH: &str = "IGGY_CONNECTORS_SINK_S3_PATH";
const ENV_SINK_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SINK_S3_STREAMS_0_STREAM";
const ENV_SINK_STREAMS_0_TOPICS: &str = "IGGY_CONNECTORS_SINK_S3_STREAMS_0_TOPICS";
const ENV_SINK_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SINK_S3_STREAMS_0_SCHEMA";
const ENV_SINK_PLUGIN_BUCKET: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_BUCKET";
const ENV_SINK_PLUGIN_REGION: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_REGION";
const ENV_SINK_PLUGIN_ENDPOINT: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_ENDPOINT";
const ENV_SINK_PLUGIN_PREFIX: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_PREFIX";
const ENV_SINK_PLUGIN_ACCESS_KEY: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_ACCESS_KEY_ID";
const ENV_SINK_PLUGIN_SECRET_KEY: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_SECRET_ACCESS_KEY";
const ENV_SINK_PLUGIN_FILE_ROTATION: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_FILE_ROTATION";
const ENV_SINK_PLUGIN_MAX_MESSAGES: &str =
    "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_MAX_MESSAGES_PER_FILE";
const ENV_SINK_PLUGIN_COMPRESSION: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_COMPRESSION";
const ENV_SINK_DELIVERY_GUARANTEE: &str = "IGGY_CONNECTORS_SINK_S3_DELIVERY_GUARANTEE";
const ENV_SINK_DELIVERY_FLUSH_INTERVAL: &str = "IGGY_CONNECTORS_SINK_S3_DELIVERY_FLUSH_INTERVAL";
const ENV_SINK_DELIVERY_FLUSH_MAX_MESSAGES: &str =
    "IGGY_CONNECTORS_SINK_S3_DELIVERY_FLUSH_MAX_MESSAGES";
const ENV_SINK_DELIVERY_RETRY_INITIAL_BACKOFF: &str =
    "IGGY_CONNECTORS_SINK_S3_DELIVERY_RETRY_INITIAL_BACKOFF";
const ENV_SINK_DELIVERY_RETRY_MAX_BACKOFF: &str =
    "IGGY_CONNECTORS_SINK_S3_DELIVERY_RETRY_MAX_BACKOFF";
const ENV_SINK_PLUGIN_MAX_ATTEMPTS: &str = "IGGY_CONNECTORS_SINK_S3_PLUGIN_CONFIG_MAX_ATTEMPTS";

pub const DEFAULT_MAX_MESSAGES_PER_FILE: usize = 5;
/// More messages than a delivery test sends, so that only a flush uploads a file.
const NO_ROTATION_MAX_MESSAGES_PER_FILE: usize = 1000;
/// The unflushed messages of a partition that make the runtime flush at once.
pub const DEFERRED_FLUSH_MAX_MESSAGES: usize = 6;
/// Longer than a test runs, so a held upload is never answered.
const HELD_UPLOAD_DELAY: Duration = Duration::from_secs(600);
/// Where the mock S3 API sends a redirected upload. It answers every request there with 200,
/// so an upload that follows the redirect reads as accepted.
const REDIRECT_TARGET_PATH: &str = "/redirected";
const POLL_ATTEMPTS: usize = 30;
const POLL_INTERVAL_MS: u64 = 500;

pub trait S3SinkOps: Sync {
    fn bucket(&self) -> &Bucket;

    fn list_objects(
        &self,
        prefix: &str,
    ) -> impl std::future::Future<Output = Result<Vec<String>, TestBinaryError>> + Send {
        async move {
            let results = self
                .bucket()
                .list(prefix.to_string(), None)
                .await
                .map_err(|e| TestBinaryError::InvalidState {
                    message: format!("Failed to list objects: {e}"),
                })?;

            let keys: Vec<String> = results
                .iter()
                .flat_map(|r| r.contents.iter().map(|o| o.key.clone()))
                .collect();
            Ok(keys)
        }
    }

    fn get_object(
        &self,
        key: &str,
    ) -> impl std::future::Future<Output = Result<Vec<u8>, TestBinaryError>> + Send {
        async move {
            let response =
                self.bucket()
                    .get_object(key)
                    .await
                    .map_err(|e| TestBinaryError::InvalidState {
                        message: format!("Failed to get object '{key}': {e}"),
                    })?;
            Ok(response.to_vec())
        }
    }

    fn wait_for_objects(
        &self,
        prefix: &str,
        min_objects: usize,
    ) -> impl std::future::Future<Output = Result<Vec<String>, TestBinaryError>> + Send {
        async move {
            for _ in 0..POLL_ATTEMPTS {
                let keys = self.list_objects(prefix).await?;
                if keys.len() >= min_objects {
                    info!(
                        "Found {} objects under prefix '{}' (required: {})",
                        keys.len(),
                        prefix,
                        min_objects
                    );
                    return Ok(keys);
                }
                tokio::time::sleep(std::time::Duration::from_millis(POLL_INTERVAL_MS)).await;
            }

            let keys = self.list_objects(prefix).await?;
            Err(TestBinaryError::InvalidState {
                message: format!(
                    "Expected at least {min_objects} objects under '{prefix}', found {} after {POLL_ATTEMPTS} attempts",
                    keys.len()
                ),
            })
        }
    }
}

pub struct S3SinkFixture {
    _floci: FlociContainer,
    bucket: Box<Bucket>,
    endpoint: String,
}

impl S3SinkOps for S3SinkFixture {
    fn bucket(&self) -> &Bucket {
        &self.bucket
    }
}

#[async_trait]
impl TestFixture for S3SinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let floci = FlociContainer::start(None, &unique_container_name("floci-s3")).await?;
        let endpoint = floci.endpoint.clone();
        let bucket = floci::create_bucket(&endpoint, TEST_BUCKET).await?;

        Ok(Self {
            _floci: floci,
            bucket,
            endpoint,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        sink_envs(&self.endpoint)
    }
}

/// The settings of a sink that writes to the S3 API at `endpoint` and rotates a file every
/// `DEFAULT_MAX_MESSAGES_PER_FILE` messages.
fn sink_envs(endpoint: &str) -> HashMap<String, String> {
    let mut envs = HashMap::new();
    envs.insert(
        ENV_SINK_PATH.to_string(),
        "libiggy_connector_s3_sink".to_string(),
    );
    envs.insert(
        ENV_SINK_STREAMS_0_STREAM.to_string(),
        seeds::names::STREAM.to_string(),
    );
    envs.insert(
        ENV_SINK_STREAMS_0_TOPICS.to_string(),
        format!("[{}]", seeds::names::TOPIC),
    );
    envs.insert(ENV_SINK_STREAMS_0_SCHEMA.to_string(), "json".to_string());
    envs.insert(ENV_SINK_PLUGIN_BUCKET.to_string(), TEST_BUCKET.to_string());
    envs.insert(ENV_SINK_PLUGIN_REGION.to_string(), REGION.to_string());
    envs.insert(ENV_SINK_PLUGIN_ENDPOINT.to_string(), endpoint.to_string());
    envs.insert(ENV_SINK_PLUGIN_PREFIX.to_string(), String::new());
    envs.insert(
        ENV_SINK_PLUGIN_ACCESS_KEY.to_string(),
        ACCESS_KEY.to_string(),
    );
    envs.insert(
        ENV_SINK_PLUGIN_SECRET_KEY.to_string(),
        SECRET_KEY.to_string(),
    );
    envs.insert(
        ENV_SINK_PLUGIN_FILE_ROTATION.to_string(),
        "messages".to_string(),
    );
    envs.insert(
        ENV_SINK_PLUGIN_MAX_MESSAGES.to_string(),
        DEFAULT_MAX_MESSAGES_PER_FILE.to_string(),
    );
    envs
}

pub struct S3SinkRotationFixture {
    inner: S3SinkFixture,
}

impl S3SinkOps for S3SinkRotationFixture {
    fn bucket(&self) -> &Bucket {
        self.inner.bucket()
    }
}

#[async_trait]
impl TestFixture for S3SinkRotationFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let inner = S3SinkFixture::setup().await?;
        Ok(Self { inner })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_PLUGIN_FILE_ROTATION.to_string(),
            "messages".to_string(),
        );
        envs.insert(ENV_SINK_PLUGIN_MAX_MESSAGES.to_string(), "10".to_string());
        envs
    }
}

pub struct S3SinkGzipFixture {
    inner: S3SinkFixture,
}

impl S3SinkOps for S3SinkGzipFixture {
    fn bucket(&self) -> &Bucket {
        self.inner.bucket()
    }
}

#[async_trait]
impl TestFixture for S3SinkGzipFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(ENV_SINK_PLUGIN_COMPRESSION.to_string(), "gzip".to_string());
        envs
    }
}

pub struct S3SinkZstdFixture {
    inner: S3SinkFixture,
}

impl S3SinkOps for S3SinkZstdFixture {
    fn bucket(&self) -> &Bucket {
        self.inner.bucket()
    }
}

#[async_trait]
impl TestFixture for S3SinkZstdFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(ENV_SINK_PLUGIN_COMPRESSION.to_string(), "zstd".to_string());
        envs
    }
}

/// Delivers at least once, flushes after every batch and rotates a file every
/// `DEFAULT_MAX_MESSAGES_PER_FILE` messages.
pub struct S3SinkAtLeastOnceRotationFixture {
    inner: S3SinkFixture,
}

impl S3SinkOps for S3SinkAtLeastOnceRotationFixture {
    fn bucket(&self) -> &Bucket {
        self.inner.bucket()
    }
}

#[async_trait]
impl TestFixture for S3SinkAtLeastOnceRotationFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_DELIVERY_GUARANTEE.to_string(),
            "at_least_once".to_string(),
        );
        envs
    }
}

/// Delivers at least once and flushes after every batch. Its files never rotate.
pub struct S3SinkAtLeastOnceFixture {
    inner: S3SinkFixture,
}

impl S3SinkOps for S3SinkAtLeastOnceFixture {
    fn bucket(&self) -> &Bucket {
        self.inner.bucket()
    }
}

#[async_trait]
impl TestFixture for S3SinkAtLeastOnceFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_DELIVERY_GUARANTEE.to_string(),
            "at_least_once".to_string(),
        );
        envs.insert(
            ENV_SINK_PLUGIN_MAX_MESSAGES.to_string(),
            NO_ROTATION_MAX_MESSAGES_PER_FILE.to_string(),
        );
        envs
    }
}

/// Delivers at least once and flushes only once a partition holds
/// `DEFERRED_FLUSH_MAX_MESSAGES` unflushed messages.
pub struct S3SinkDeferredFlushFixture {
    inner: S3SinkAtLeastOnceFixture,
}

impl S3SinkOps for S3SinkDeferredFlushFixture {
    fn bucket(&self) -> &Bucket {
        self.inner.bucket()
    }
}

#[async_trait]
impl TestFixture for S3SinkDeferredFlushFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkAtLeastOnceFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_DELIVERY_FLUSH_INTERVAL.to_string(),
            "1h".to_string(),
        );
        envs.insert(
            ENV_SINK_DELIVERY_FLUSH_MAX_MESSAGES.to_string(),
            DEFERRED_FLUSH_MAX_MESSAGES.to_string(),
        );
        envs
    }
}

/// An upload that the mock S3 API received.
pub struct Upload {
    pub key: String,
    pub body: Vec<u8>,
}

/// Delivers at least once to a mock S3 API, which can fail an upload on demand. The sink makes
/// one attempt per upload, so every failure reaches the runtime, and its files never rotate.
pub struct S3SinkMockFixture {
    server: MockServer,
    failing_partition: Arc<AtomicBool>,
}

/// Answers an upload with `status` while `failing` is set, and accepts it afterwards.
struct PartitionUploads {
    failing: Arc<AtomicBool>,
    status: u16,
}

impl Respond for PartitionUploads {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        if self.failing.load(Ordering::Relaxed) {
            ResponseTemplate::new(self.status)
        } else {
            ResponseTemplate::new(200)
        }
    }
}

impl S3SinkMockFixture {
    /// Answers the uploads of `partition_id` with `status` until `accept_partition_uploads`.
    /// Mount it before `accept_uploads`. No answer is unmounted to end the failures, so an
    /// upload in flight never meets a server without one.
    pub async fn fail_partition_uploads(&self, partition_id: u32, status: u16) {
        self.failing_partition.store(true, Ordering::Relaxed);
        Mock::given(method("PUT"))
            .and(path_regex(format!(
                r"/{partition_id:05}-\d{{20}}-\d{{20}}\."
            )))
            .respond_with(PartitionUploads {
                failing: Arc::clone(&self.failing_partition),
                status,
            })
            .mount(&self.server)
            .await;
    }

    pub fn accept_partition_uploads(&self) {
        self.failing_partition.store(false, Ordering::Relaxed);
    }

    /// Receives every upload and never answers it.
    pub async fn hold_uploads(&self) {
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200).set_delay(HELD_UPLOAD_DELAY))
            .mount(&self.server)
            .await;
    }

    /// Answers the next `times` uploads with `status`. Mount it before `accept_uploads`: the
    /// mock that was mounted first answers while it still has answers left.
    pub async fn fail_uploads(&self, status: u16, times: u64) {
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(status))
            .up_to_n_times(times)
            .mount(&self.server)
            .await;
    }

    /// Answers every upload with the redirect `status` to a path that answers 200.
    pub async fn redirect_uploads(&self, status: u16) {
        // Mounted first, so a redirect that keeps the method is not redirected again.
        Mock::given(path(REDIRECT_TARGET_PATH))
            .respond_with(ResponseTemplate::new(200))
            .mount(&self.server)
            .await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(status).insert_header(
                "Location",
                format!("{}{REDIRECT_TARGET_PATH}", self.server.uri()),
            ))
            .mount(&self.server)
            .await;
    }

    /// The requests that followed a redirect of `redirect_uploads`.
    pub async fn followed_redirects(&self) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|request| request.url.path() == REDIRECT_TARGET_PATH)
            .count()
    }

    pub async fn accept_uploads(&self) {
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&self.server)
            .await;
    }

    /// Forgets every upload and every mounted answer, then accepts the startup probe again.
    pub async fn reset(&self) {
        self.server.reset().await;
        mount_write_probe(&self.server).await;
    }

    /// Every upload received so far, in order, whatever its answer was.
    pub async fn uploads(&self) -> Vec<Upload> {
        let bucket_path = format!("/{TEST_BUCKET}/");
        self.server
            .received_requests()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|request| request.method == "PUT")
            .map(|request| Upload {
                key: request
                    .url
                    .path()
                    .trim_start_matches(&bucket_path)
                    .to_string(),
                body: request.body,
            })
            .collect()
    }
}

#[async_trait]
impl TestFixture for S3SinkMockFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let server = MockServer::start().await;
        mount_write_probe(&server).await;
        Ok(Self {
            server,
            failing_partition: Arc::new(AtomicBool::new(false)),
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = sink_envs(&self.server.uri());
        envs.insert(
            ENV_SINK_DELIVERY_GUARANTEE.to_string(),
            "at_least_once".to_string(),
        );
        envs.insert(
            ENV_SINK_DELIVERY_RETRY_INITIAL_BACKOFF.to_string(),
            "100ms".to_string(),
        );
        envs.insert(
            ENV_SINK_DELIVERY_RETRY_MAX_BACKOFF.to_string(),
            "500ms".to_string(),
        );
        envs.insert(ENV_SINK_PLUGIN_MAX_ATTEMPTS.to_string(), "1".to_string());
        envs.insert(
            ENV_SINK_PLUGIN_MAX_MESSAGES.to_string(),
            NO_ROTATION_MAX_MESSAGES_PER_FILE.to_string(),
        );
        envs
    }
}

/// The mock S3 API with a sink that flushes only once a partition holds
/// `DEFERRED_FLUSH_MAX_MESSAGES` unflushed messages, so one flush can list several partitions.
pub struct S3SinkMockDeferredFlushFixture {
    inner: S3SinkMockFixture,
}

impl Deref for S3SinkMockDeferredFlushFixture {
    type Target = S3SinkMockFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for S3SinkMockDeferredFlushFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkMockFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_DELIVERY_FLUSH_INTERVAL.to_string(),
            "1h".to_string(),
        );
        envs.insert(
            ENV_SINK_DELIVERY_FLUSH_MAX_MESSAGES.to_string(),
            DEFERRED_FLUSH_MAX_MESSAGES.to_string(),
        );
        envs
    }
}

/// The mock S3 API with a sink that flushes only once a partition holds
/// `DEFERRED_FLUSH_MAX_MESSAGES` unflushed messages and rotates a file every
/// `DEFAULT_MAX_MESSAGES_PER_FILE` messages, so a rotation uploads inside `consume` while
/// earlier messages are still unflushed.
pub struct S3SinkMockRotationFixture {
    inner: S3SinkMockDeferredFlushFixture,
}

impl Deref for S3SinkMockRotationFixture {
    type Target = S3SinkMockFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for S3SinkMockRotationFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: S3SinkMockDeferredFlushFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_PLUGIN_MAX_MESSAGES.to_string(),
            DEFAULT_MAX_MESSAGES_PER_FILE.to_string(),
        );
        envs
    }
}

/// Answers the multipart upload that the sink initiates and aborts at every start.
async fn mount_write_probe(server: &MockServer) {
    Mock::given(method("POST"))
        .and(query_param("uploads", ""))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "<InitiateMultipartUploadResult><Bucket>{TEST_BUCKET}</Bucket><Key>.iggy-sink-probe</Key><UploadId>{PROBE_UPLOAD_ID}</UploadId></InitiateMultipartUploadResult>"
        )))
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .and(query_param("uploadId", PROBE_UPLOAD_ID))
        .respond_with(ResponseTemplate::new(204))
        .mount(server)
        .await;
}
