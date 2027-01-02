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

use crate::buffer::FileBuffer;
use crate::formatter;
use crate::path::{PathContext, render_s3_key};
use crate::{BufferKey, OutputFormat, S3Sink};
use async_trait::async_trait;
use iggy_connector_sdk::retry::{RetryPolicy, retry_async, retry_backoff};
use iggy_connector_sdk::{
    ConsumedMessage, Error, FlushPartition, MessagesMetadata, Sink, TopicMetadata,
};
use s3::command::Command;
use s3::error::S3Error;
use s3::request::Request;
use s3::request::tokio_backend::ReqwestRequest;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

const MAX_BACKOFF: Duration = Duration::from_secs(60);
const PROBE_KEY: &str = ".iggy-sink-probe";
const PROBE_CONTENT_TYPE: &str = "application/octet-stream";
const OBJECT_CONTENT_TYPE: &str = "application/octet-stream";
/// The S3 error codes of an HTTP 400 that the same upload gets past when it is sent again.
/// `RequestTimeout` answers a request body that stalls. `ExpiredToken` answers temporary
/// credentials that ran out, which the next request refreshes when their source can.
/// Only at-least-once delivery retries them, see `S3Sink::upload_with_retry`.
const RETRIABLE_BAD_REQUEST_CODES: [&str; 2] = ["RequestTimeout", "ExpiredToken"];
/// The S3 error codes of an HTTP 307, which S3 sends while the DNS record of a bucket is
/// updated. The upload goes to the same URL again, never to the one that the answer names.
/// Only at-least-once delivery retries them, see `S3Sink::upload_with_retry`.
const RETRIABLE_REDIRECT_CODES: [&str; 2] = ["Redirect", "TemporaryRedirect"];

struct FlushPayload {
    data: Vec<u8>,
    s3_key: String,
    msg_count: u64,
    first_offset: u64,
    last_offset: u64,
}

#[async_trait]
impl Sink for S3Sink {
    async fn open(&mut self) -> Result<(), Error> {
        info!("Opening S3 sink connector with ID: {}", self.id);

        self.validate_and_parse_config()?;

        let bucket = crate::client::create_bucket(&self.config)?;
        self.check_write_access(&bucket).await?;
        self.bucket = Some(bucket);
        self.upload_client = Some(crate::client::create_upload_client()?);

        info!(
            "S3 sink ID: {} opened. format={}, compression={}, rotation={}, max_file_size={}, template='{}'",
            self.id,
            self.config.output_format,
            self.config.compression,
            self.config.file_rotation,
            self.config.max_file_size,
            self.config.path_template,
        );

        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let bucket = self
            .bucket
            .as_ref()
            .ok_or_else(|| Error::InitError("S3 client not initialized".to_string()))?;

        let key = BufferKey {
            stream: topic_metadata.stream.clone(),
            topic: topic_metadata.topic.clone(),
            partition_id: messages_metadata.partition_id,
        };

        let batch_size = messages.len() as u64;

        {
            let mut state = self.state.lock().await;
            state.received += batch_size;
        }

        let mut processed = 0u64;
        let result = self
            .process_messages_inner(
                bucket,
                &key,
                topic_metadata,
                &messages_metadata,
                messages,
                &mut processed,
            )
            .await;

        if result.is_err() && self.at_least_once {
            // The runtime reads this partition again from its last flushed offset, so what the
            // buffer still holds would be written twice into one file.
            self.discard_buffer(&key).await;
        } else if let Err(ref e) = result {
            let lost = batch_size - processed;
            if lost > 0 {
                let mut state = self.state.lock().await;
                state.lost += lost;
                error!(
                    "S3 sink ID: {} lost {lost} messages from batch of {batch_size} for {}/{}/{}: {e}",
                    self.id,
                    topic_metadata.stream,
                    topic_metadata.topic,
                    messages_metadata.partition_id,
                );
                drop(state);
            }
        }

        // At least once a failed call discarded the buffer. At most once this line also follows
        // a failed call, whose error line states the loss.
        if result.is_ok() || !self.at_least_once {
            debug!(
                "S3 sink ID: {} buffered {} messages for {}/{}/{}",
                self.id,
                batch_size,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
            );
        }

        result
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        if !self.records_carry_offsets() {
            warn!(
                "S3 sink ID: {} delivers at least once without metadata in its records (include_metadata = false or output_format = raw), so records carry no offset and a reader cannot tell a redelivered copy from the first one",
                self.id
            );
        }
        self.at_least_once = true;
        Ok(())
    }

    async fn flush(
        &self,
        topic_metadata: &TopicMetadata,
        partitions: &[FlushPartition],
    ) -> Result<(), Error> {
        let bucket = self
            .bucket
            .as_ref()
            .ok_or_else(|| Error::InitError("S3 client not initialized".to_string()))?;

        let mut failure = None;
        let mut key = BufferKey {
            stream: topic_metadata.stream.clone(),
            topic: topic_metadata.topic.clone(),
            partition_id: 0,
        };
        for partition in partitions {
            key.partition_id = partition.partition_id;
            if failure.is_none() {
                match self.upload_buffer(bucket, &key).await {
                    Ok(()) => continue,
                    Err(error) => failure = Some(error),
                }
            }
            // A failed flush hands every listed partition over again, including the ones
            // that were not uploaded yet.
            self.discard_buffer(&key).await;
        }
        failure.map_or(Ok(()), Err)
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!("Closing S3 sink connector with ID: {}", self.id);

        if self.at_least_once {
            // The runtime flushed before this call. What is still buffered has no stored
            // offset, so whichever runtime reads the partition next delivers it again, and
            // an upload here would only leave a file for that delivery to overlap.
            let pending = self.buffered_messages();
            if pending > 0 {
                info!(
                    "S3 sink ID: {} closing with {pending} buffered messages that no flush covered, their offsets are not stored",
                    self.id,
                );
            }
        } else if let Some(bucket) = &self.bucket {
            for entry in &self.buffers {
                let key = entry.key().clone();
                let buffer_arc = entry.value().clone();
                let flush_payload = {
                    let mut buffer = buffer_arc.lock().await;
                    if buffer.is_empty() {
                        None
                    } else {
                        Some(self.extract_flush_payload(&key, &mut buffer))
                    }
                };
                if let Some(Ok(payload)) = flush_payload {
                    if let Err(e) = self.do_upload(bucket, payload).await {
                        error!(
                            "S3 sink ID: {} failed to flush on close for {}/{}/{}: {e}",
                            self.id, key.stream, key.topic, key.partition_id
                        );
                    }
                } else if let Some(Err(e)) = flush_payload {
                    error!(
                        "S3 sink ID: {} failed to prepare flush on close for {}/{}/{}: {e}",
                        self.id, key.stream, key.topic, key.partition_id
                    );
                }
            }
        } else {
            let pending = self.buffered_messages();
            if pending > 0 {
                warn!(
                    "S3 sink ID: {} closing without S3 client — {pending} buffered messages will be lost",
                    self.id,
                );
            }
        }

        let state = self.state.lock().await;
        if self.at_least_once {
            info!(
                "S3 sink ID: {} closed. received={}, uploaded={} (a redelivered message counts again in both)",
                self.id, state.received, state.uploaded,
            );
        } else {
            info!(
                "S3 sink ID: {} closed. received={}, uploaded={}, lost={}",
                self.id, state.received, state.uploaded, state.lost,
            );
        }
        drop(state);

        Ok(())
    }
}

impl S3Sink {
    async fn check_write_access(&self, bucket: &s3::Bucket) -> Result<(), Error> {
        let prefix = self
            .config
            .prefix
            .as_deref()
            .unwrap_or_default()
            .trim_matches('/');
        let probe_key = if prefix.is_empty() {
            PROBE_KEY.to_string()
        } else {
            format!("{prefix}/{PROBE_KEY}")
        };
        let resolved = self.resolved();
        let policy = RetryPolicy {
            max_attempts: resolved.max_attempts,
            base_delay: resolved.retry_delay,
            max_delay: MAX_BACKOFF,
        };

        // Initiation checks PutObject without publishing an object. A transport
        // failure can lose the upload ID, so do not retry that ambiguous result.
        let upload = retry_async(
            policy,
            &format!("S3 sink ID: {} initiate write probe", self.id),
            |error| matches!(error, S3Error::HttpFailWithBody(status, _) if is_retriable_status(*status)),
            || bucket.initiate_multipart_upload(&probe_key, PROBE_CONTENT_TYPE),
        )
        .await
        .map_err(|error| Error::InitError(format!(
            "S3 bucket '{}' write probe at '{probe_key}' failed: {error}", bucket.name
        )))?;

        if upload.upload_id.is_empty() {
            return Err(Error::InitError(format!(
                "S3 bucket '{}' write probe at '{probe_key}' returned an empty upload ID",
                bucket.name
            )));
        }

        retry_async(
            policy,
            &format!("S3 sink ID: {} abort write probe", self.id),
            |error| matches!(error, S3Error::Reqwest(_)) || matches!(error,S3Error::HttpFailWithBody(status, _) if is_retriable_status(*status)),
            || bucket.abort_upload(&probe_key, &upload.upload_id),
        )
        .await
        .map_err(|error| Error::InitError(format!(
            "S3 bucket '{}' could not abort write probe at '{probe_key}' (upload ID '{}'); s3:AbortMultipartUpload permission is required: {error}",
            bucket.name, upload.upload_id
        )))
    }

    async fn process_messages_inner(
        &self,
        bucket: &s3::Bucket,
        key: &BufferKey,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        messages: Vec<ConsumedMessage>,
        processed: &mut u64,
    ) -> Result<(), Error> {
        let buffer_arc = self
            .buffers
            .entry(key.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(FileBuffer::new())))
            .clone();

        if self.at_least_once
            && let Some(first) = messages.first()
        {
            // The runtime also reads a partition again without a failed call, for example
            // after a read that the server refused. Appending would put the first copy and
            // the second one into the same file.
            let mut buffer = buffer_arc.lock().await;
            if !buffer.is_empty() && first.offset <= buffer.last_offset() {
                info!(
                    "S3 sink ID: {} dropping the {} buffered messages of {}/{}/{} from offset {}, the runtime reads the partition again from offset {}",
                    self.id,
                    buffer.message_count(),
                    key.stream,
                    key.topic,
                    key.partition_id,
                    buffer.first_offset(),
                    first.offset,
                );
                buffer.reset();
            }
        }

        for message in messages {
            let resolved = self.resolved();
            let (offset, timestamp) = (message.offset, message.timestamp);
            let formatted = formatter::format_message(
                message,
                topic_metadata,
                messages_metadata,
                self.config.include_metadata,
                self.config.include_headers,
                resolved.output_format,
            )?;

            let flush_payload = {
                let mut buffer = buffer_arc.lock().await;
                buffer.append(&formatted, offset, timestamp);

                if buffer.should_rotate(
                    self.config.file_rotation,
                    resolved.max_file_size_bytes,
                    resolved.max_messages,
                ) {
                    Some(self.extract_flush_payload(key, &mut buffer)?)
                } else {
                    None
                }
            };

            *processed += 1;

            if let Some(payload) = flush_payload {
                self.do_upload(bucket, payload).await?;
            }
        }
        Ok(())
    }

    async fn upload_buffer(&self, bucket: &s3::Bucket, key: &BufferKey) -> Result<(), Error> {
        let Some(buffer_arc) = self.buffers.get(key).map(|entry| entry.value().clone()) else {
            return Ok(());
        };
        let mut buffer = buffer_arc.lock().await;
        if buffer.is_empty() {
            return Ok(());
        }
        let payload = self.extract_flush_payload(key, &mut buffer);
        drop(buffer);
        self.do_upload(bucket, payload?).await
    }

    async fn discard_buffer(&self, key: &BufferKey) {
        let Some(buffer_arc) = self.buffers.get(key).map(|entry| entry.value().clone()) else {
            return;
        };
        buffer_arc.lock().await.reset();
    }

    fn buffered_messages(&self) -> u64 {
        self.buffers
            .iter()
            .map(|entry| {
                entry
                    .value()
                    .try_lock()
                    .map_or(0, |buffer| buffer.message_count())
            })
            .sum()
    }

    fn extract_flush_payload(
        &self,
        key: &BufferKey,
        buffer: &mut FileBuffer,
    ) -> Result<FlushPayload, Error> {
        let resolved = self.resolved();

        let ctx = PathContext {
            stream: &key.stream,
            topic: &key.topic,
            partition_id: key.partition_id,
            first_timestamp_micros: buffer.first_timestamp_micros(),
        };

        let s3_key = render_s3_key(
            self.config.prefix.as_deref(),
            &self.config.path_template,
            &ctx,
            buffer.first_offset(),
            buffer.last_offset(),
            resolved.output_format,
            self.config.compression,
        )
        .map_err(|error| {
            let Error::InvalidRecordValue(reason) = error else {
                return error;
            };
            // The runtime names the first offset of the failed call, which is not the first
            // message of this file once a rotation moved the file start.
            Error::InvalidRecordValue(format!(
                "{reason}, in the first message of the file of {}/{}/{} that starts at offset {}",
                key.stream,
                key.topic,
                key.partition_id,
                buffer.first_offset()
            ))
        })?;

        let msg_count = buffer.message_count();
        let first_offset = buffer.first_offset();
        let last_offset = buffer.last_offset();

        let data = formatter::finalize_buffer(buffer, resolved.output_format);
        buffer.reset();

        Ok(FlushPayload {
            data,
            s3_key,
            msg_count,
            first_offset,
            last_offset,
        })
    }

    async fn do_upload(&self, bucket: &s3::Bucket, payload: FlushPayload) -> Result<(), Error> {
        // Compress once, outside the buffer lock, so every retry sends the same encoded bytes.
        let result = async {
            let data = self.config.compression.encode(payload.data)?;
            self.upload_with_retry(bucket, &payload.s3_key, &data)
                .await?;
            Ok(data.len())
        }
        .await;

        match result {
            Ok(uploaded_bytes) => {
                debug!(
                    "S3 sink ID: {} uploaded {} ({} messages, {} bytes)",
                    self.id, payload.s3_key, payload.msg_count, uploaded_bytes,
                );
                let mut state = self.state.lock().await;
                state.uploaded += payload.msg_count;
                drop(state);
                Ok(())
            }
            Err(e) if self.at_least_once => {
                error!(
                    "S3 sink ID: {} failed to upload {} ({} messages, offsets {}-{}), their offsets are not stored: {e}",
                    self.id,
                    payload.s3_key,
                    payload.msg_count,
                    payload.first_offset,
                    payload.last_offset,
                );
                Err(e)
            }
            Err(e) => {
                error!(
                    "S3 sink ID: {} failed to upload {} ({} messages, offsets {}-{} lost): {e}",
                    self.id,
                    payload.s3_key,
                    payload.msg_count,
                    payload.first_offset,
                    payload.last_offset,
                );
                let mut state = self.state.lock().await;
                state.lost += payload.msg_count;

                self.write_lost_marker(
                    bucket,
                    &payload.s3_key,
                    payload.first_offset,
                    payload.last_offset,
                    payload.msg_count,
                    &e,
                )
                .await;
                drop(state);

                Err(e)
            }
        }
    }

    async fn write_lost_marker(
        &self,
        bucket: &s3::Bucket,
        s3_key: &str,
        first_offset: u64,
        last_offset: u64,
        msg_count: u64,
        error: &Error,
    ) {
        let marker_key = format!("{s3_key}.lost");
        let body = format!(
            "offset_range: {first_offset}-{last_offset}\nmessage_count: {msg_count}\nerror: {error}\n"
        );
        if let Err(e) = self
            .upload_with_retry(bucket, &marker_key, body.as_bytes())
            .await
        {
            warn!(
                "S3 sink ID: {} failed to write .lost marker at {} after retries: {e}",
                self.id, marker_key
            );
        }
    }

    /// Whether a reader can tell a redelivered record from the first copy.
    fn records_carry_offsets(&self) -> bool {
        self.config.include_metadata && self.resolved().output_format != OutputFormat::Raw
    }

    async fn upload_with_retry(
        &self,
        bucket: &s3::Bucket,
        s3_key: &str,
        data: &[u8],
    ) -> Result<(), Error> {
        let client = self
            .upload_client
            .as_ref()
            .ok_or_else(|| Error::InitError("S3 upload client not initialized".to_string()))?;
        let resolved = self.resolved();
        let max_attempts = resolved.max_attempts;
        let base_delay = resolved.retry_delay;
        let mut attempt = 0u32;

        loop {
            match put_object(client, bucket, s3_key, data).await {
                Ok(response) => {
                    let status = response.status;
                    if (200..300).contains(&status) {
                        return Ok(());
                    }

                    let code = response.body.as_deref().and_then(error_code);
                    // At least once a refused upload stops the topic, so the codes that a
                    // resend gets past must not count as refused, and neither must a 400 or
                    // a 307 whose body could not be read to its end. At most once either
                    // status costs one file and is not retried.
                    let retriable = is_retriable_status(status)
                        || (self.at_least_once
                            && matches!(status, 307 | 400)
                            && response.body.as_deref().is_none_or(|_| {
                                is_retriable_bad_request(status, code)
                                    || is_retriable_redirect(status, code)
                            }));
                    let code = match (code, &response.body) {
                        (Some(code), _) => code,
                        (None, Some(_)) => "no error code",
                        (None, None) => "incomplete response body",
                    };
                    if !retriable {
                        return Err(Error::PermanentHttpError(format!(
                            "S3 PutObject returned non-retriable status {status} ({code}) for key '{s3_key}'"
                        )));
                    }

                    attempt += 1;
                    if attempt >= max_attempts {
                        return Err(Error::CannotStoreData(format!(
                            "S3 PutObject returned status {status} ({code}) after {attempt} attempts for key '{s3_key}'"
                        )));
                    }
                    warn!(
                        "S3 sink ID: {} PutObject status {status} ({code}) (attempt {attempt}/{max_attempts}). Retrying...",
                        self.id
                    );
                }
                Err(e) => {
                    attempt += 1;
                    if attempt >= max_attempts {
                        return Err(Error::CannotStoreData(format!(
                            "S3 PutObject failed after {attempt} attempts for key '{s3_key}': {e}"
                        )));
                    }
                    warn!(
                        "S3 sink ID: {} PutObject error (attempt {attempt}/{max_attempts}): {e}. Retrying...",
                        self.id
                    );
                }
            }
            let delay = retry_backoff(base_delay, attempt, MAX_BACKOFF);
            tokio::time::sleep(delay).await;
        }
    }
}

struct UploadResponse {
    status: u16,
    /// `None` when the body ended early or could not be read.
    body: Option<Vec<u8>>,
}

/// Sends the request that `Bucket::put_object` builds, through a client that follows no
/// redirect, and keeps the response body. `Bucket::put_object` replaces the body with the
/// `ETag`, which hides the error code of a refused upload, and its client answers a
/// redirected upload with the status of the last hop.
async fn put_object(
    client: &reqwest_v0_12::Client,
    bucket: &s3::Bucket,
    s3_key: &str,
    data: &[u8],
) -> Result<UploadResponse, S3Error> {
    let command = Command::PutObject {
        content: data,
        content_type: OBJECT_CONTENT_TYPE,
        custom_headers: None,
        multipart: None,
    };
    let request = ReqwestRequest::new(bucket, s3_key, command).await?;
    let mut upload = client
        .put(request.url()?)
        .headers(request.headers().await?)
        .body(request.request_body()?);
    if let Some(timeout) = bucket.request_timeout {
        upload = upload.timeout(timeout);
    }
    let response = upload.send().await?;
    let status = response.status().as_u16();
    // The status is the answer of S3. A body that fails to arrive must not turn a refused
    // upload into a request error, which is retried.
    let body = response.bytes().await.ok().map(|body| body.to_vec());
    Ok(UploadResponse { status, body })
}

const fn is_retriable_status(status: u16) -> bool {
    status >= 500 || status == 408 || status == 429
}

/// The `Code` element of an S3 error response.
fn error_code(body: &[u8]) -> Option<&str> {
    let body = std::str::from_utf8(body).ok()?;
    let (_, after_open) = body.split_once("<Code>")?;
    let (code, _) = after_open.split_once("</Code>")?;
    Some(code)
}

fn is_retriable_bad_request(status: u16, code: Option<&str>) -> bool {
    status == 400 && code.is_some_and(|code| RETRIABLE_BAD_REQUEST_CODES.contains(&code))
}

fn is_retriable_redirect(status: u16, code: Option<&str>) -> bool {
    status == 307 && code.is_some_and(|code| RETRIABLE_REDIRECT_CODES.contains(&code))
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "Tests compare request snapshots before and after the final flush"
)]
mod tests {
    use iggy_connector_sdk::{Payload, Schema};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use wiremock::matchers::{any, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::{
        Compression, DEFAULT_MAX_FILE_SIZE, DEFAULT_OUTPUT_FORMAT, DEFAULT_PATH_TEMPLATE,
        FileRotation, S3Sink, S3SinkConfig,
    };

    const TEST_UPLOAD_ID: &str = "test-upload-id";

    fn probe_response(probe_key: &str, upload_id: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_string(format!(
            "<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>{probe_key}</Key><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
        ))
    }

    async fn mock_write_probe(server: &MockServer, probe_key: &str) {
        let probe_path = format!("/test-bucket/{probe_key}");
        Mock::given(method("POST"))
            .and(path(&probe_path))
            .and(query_param("uploads", ""))
            .respond_with(probe_response(probe_key, TEST_UPLOAD_ID))
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("DELETE"))
            .and(path(&probe_path))
            .and(query_param("uploadId", TEST_UPLOAD_ID))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(server)
            .await;
    }

    fn test_config() -> S3SinkConfig {
        S3SinkConfig {
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            prefix: Some("data".to_string()),
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            path_template: DEFAULT_PATH_TEMPLATE.to_string(),
            file_rotation: FileRotation::Size,
            max_file_size: DEFAULT_MAX_FILE_SIZE.to_string(),
            max_messages_per_file: None,
            output_format: DEFAULT_OUTPUT_FORMAT.to_string(),
            compression: Compression::None,
            include_metadata: true,
            include_headers: false,
            max_attempts: None,
            retry_delay: None,
            path_style: None,
        }
    }

    fn raw_message(offset: u64) -> ConsumedMessage {
        ConsumedMessage {
            id: u128::from(offset) + 1,
            offset,
            checksum: 0,
            timestamp: 1_000_000,
            origin_timestamp: 0,
            headers: None,
            payload: Payload::Raw(format!(r#"{{"value":{offset}}}"#).into_bytes()),
        }
    }

    fn raw_metadata() -> MessagesMetadata {
        MessagesMetadata {
            partition_id: 0,
            current_offset: 0,
            schema: Schema::Raw,
        }
    }

    #[test]
    fn given_compression_when_rotating_and_closing_should_upload_complete_encoded_files() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for (compression, suffix) in [
                (Compression::None, ""),
                (Compression::Gzip, ".gz"),
                (Compression::Zstd, ".zst"),
            ] {
                for (format, extension, expected) in [
                    (
                        "json_lines",
                        "jsonl",
                        [
                            "{\"payload\":{\"value\":0}}\n{\"payload\":{\"value\":1}}\n",
                            "{\"payload\":{\"value\":2}}\n",
                        ],
                    ),
                    (
                        "json_array",
                        "json",
                        [
                            "[{\"payload\":{\"value\":0}},{\"payload\":{\"value\":1}}]",
                            "[{\"payload\":{\"value\":2}}]",
                        ],
                    ),
                    (
                        "raw",
                        "bin",
                        ["{\"value\":0}{\"value\":1}", "{\"value\":2}"],
                    ),
                ] {
                    assert_rotated_files(compression, suffix, format, extension, expected).await;
                }
            }
        });
    }

    async fn assert_rotated_files(
        compression: Compression,
        suffix: &str,
        format: &str,
        extension: &str,
        expected: [&str; 2],
    ) {
        let server = MockServer::start().await;
        mock_write_probe(&server, "data/.iggy-sink-probe").await;
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&server)
            .await;
        let config = S3SinkConfig {
            endpoint: Some(server.uri()),
            access_key_id: Some("test-access-key".into()),
            secret_access_key: Some("test-secret-key".into()),
            path_template: "{stream}/{topic}".to_string(),
            file_rotation: FileRotation::Messages,
            max_messages_per_file: Some(2),
            output_format: format.to_string(),
            compression,
            include_metadata: false,
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        sink.open().await.unwrap();
        sink.consume(
            &TopicMetadata {
                stream: "events".to_string(),
                topic: "messages".to_string(),
            },
            raw_metadata(),
            (0..3).map(raw_message).collect(),
        )
        .await
        .unwrap();
        let requests = server.received_requests().await.unwrap();
        let puts = requests.iter().filter(|request| request.method == "PUT");
        assert_eq!(
            puts.count(),
            1,
            "Only the full buffer should be uploaded before close"
        );
        sink.close().await.unwrap();
        let requests = server.received_requests().await.unwrap();
        for request in &requests {
            assert!(!request.headers.contains_key("content-encoding"));
        }
        let uploads: Vec<_> = requests
            .iter()
            .filter(|request| request.method == "PUT")
            .collect();
        assert_eq!(uploads.len(), 2);
        for (index, request) in uploads.iter().enumerate() {
            let (start, end) = if index == 0 { (0, 1) } else { (2, 2) };
            let object = format!("00000-{start:020}-{end:020}.{extension}{suffix}");
            let content_length: usize = request.headers["content-length"]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(
                request.url.path(),
                format!("/test-bucket/data/events/messages/{object}")
            );
            assert_eq!(request.headers["content-type"], "application/octet-stream");
            assert_eq!(content_length, request.body.len());
            assert_eq!(
                compression.decode(&request.body),
                expected[index].as_bytes()
            );
        }
        let state = sink.state.lock().await;
        assert_eq!(state.uploaded, 3);
        assert_eq!(state.lost, 0);
    }

    #[test]
    fn given_compressed_upload_when_retrying_should_reuse_body_and_key() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for compression in [Compression::Gzip, Compression::Zstd] {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                Mock::given(method("PUT"))
                    .respond_with(ResponseTemplate::new(503))
                    .up_to_n_times(1)
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(method("PUT"))
                    .respond_with(ResponseTemplate::new(200))
                    .expect(1)
                    .mount(&server)
                    .await;
                let config = S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    file_rotation: FileRotation::Messages,
                    max_messages_per_file: Some(1),
                    output_format: "raw".to_string(),
                    compression,
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);
                sink.open().await.unwrap();
                sink.consume(
                    &TopicMetadata {
                        stream: "events".to_string(),
                        topic: "messages".to_string(),
                    },
                    raw_metadata(),
                    vec![raw_message(0)],
                )
                .await
                .unwrap();
                let requests = server.received_requests().await.unwrap();
                let uploads: Vec<_> = requests
                    .iter()
                    .filter(|request| request.method == "PUT")
                    .collect();
                assert_eq!(uploads.len(), 2);
                assert_eq!(uploads[0].body, uploads[1].body);
                assert_eq!(uploads[0].url.path(), uploads[1].url.path());
                for request in uploads {
                    assert_eq!(compression.decode(&request.body), b"{\"value\":0}");
                }
                let state = sink.state.lock().await;
                assert_eq!(state.uploaded, 1);
                assert_eq!(state.lost, 0);
            }
        });
    }

    #[test]
    fn given_compressed_upload_when_failing_should_write_plain_text_loss_marker() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for compression in [Compression::Gzip, Compression::Zstd] {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                Mock::given(method("PUT"))
                    .respond_with(ResponseTemplate::new(403))
                    .up_to_n_times(1)
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(method("PUT"))
                    .respond_with(ResponseTemplate::new(200))
                    .expect(1)
                    .mount(&server)
                    .await;
                let config = S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    file_rotation: FileRotation::Messages,
                    max_messages_per_file: Some(1),
                    output_format: "raw".to_string(),
                    compression,
                    max_attempts: Some(1),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);
                sink.open().await.unwrap();
                let result = sink
                    .consume(
                        &TopicMetadata {
                            stream: "events".to_string(),
                            topic: "messages".to_string(),
                        },
                        raw_metadata(),
                        vec![raw_message(0)],
                    )
                    .await;
                assert!(matches!(result, Err(Error::PermanentHttpError(_))));
                let requests = server.received_requests().await.unwrap();
                let uploads: Vec<_> = requests
                    .iter()
                    .filter(|request| request.method == "PUT")
                    .collect();
                assert_eq!(uploads.len(), 2);
                assert_eq!(
                    uploads[1].url.path(),
                    format!("{}.lost", uploads[0].url.path())
                );
                let marker = std::str::from_utf8(&uploads[1].body).unwrap();
                assert!(marker.starts_with("offset_range: 0-0\nmessage_count: 1\nerror:"));
                let state = sink.state.lock().await;
                assert_eq!(state.uploaded, 0);
                assert_eq!(state.lost, 1);
            }
        });
    }

    #[test]
    fn given_an_unwritable_bucket_when_opening_should_fail_before_consumption() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for (status, expected_attempts) in [(403, 1), (404, 1), (503, 2)] {
                let server = MockServer::start().await;
                Mock::given(any())
                    .respond_with(ResponseTemplate::new(status))
                    .mount(&server)
                    .await;
                let config = S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);

                let result = sink.open().await;

                assert!(
                    matches!(result, Err(Error::InitError(_))),
                    "S3 status {status} must prevent startup: {result:?}"
                );
                assert!(
                    sink.bucket.is_none(),
                    "An unwritable sink must remain unopened"
                );
                let requests = server.received_requests().await.expect("record requests");
                assert_eq!(requests.len(), expected_attempts);
                assert!(requests.iter().all(|request| request.method == "POST"));
                let state = sink.state.lock().await;
                assert_eq!(state.received, 0);
                assert_eq!(state.lost, 0);
            }
        });
    }

    #[test]
    fn given_a_multipart_probe_when_opening_should_abort_before_uploading_data() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            mock_write_probe(&server, "allowed/events/.iggy-sink-probe").await;
            Mock::given(method("PUT"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            let config = S3SinkConfig {
                prefix: Some("/allowed/events/".to_string()),
                endpoint: Some(server.uri()),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                path_template: "{topic}".to_string(),
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(1),
                output_format: "raw".to_string(),
                ..test_config()
            };
            let mut sink = S3Sink::new(1, config);
            sink.open().await.expect("Sink should initialize");
            let requests = server.received_requests().await.expect("record requests");
            assert_eq!(requests.len(), 2, "Startup must initiate and abort the probe");
            assert_eq!(requests[0].method, "POST");
            assert_eq!(requests[1].method, "DELETE");

            sink.consume(
                &TopicMetadata {
                    stream: "events".to_string(),
                    topic: "messages".to_string(),
                },
                MessagesMetadata {
                    partition_id: 0,
                    current_offset: 0,
                    schema: Schema::Raw,
                },
                vec![ConsumedMessage {
                    id: 1,
                    offset: 0,
                    checksum: 0,
                    timestamp: 1_000_000,
                    origin_timestamp: 0,
                    headers: None,
                    payload: Payload::Raw(b"message".to_vec()),
                }],
            )
            .await
            .expect("Data upload should succeed after the probe is cleaned up");
            sink.close().await.expect("Sink should close");

            let requests = server.received_requests().await.expect("record requests");
            assert_eq!(requests.len(), 3, "Only the data object should be written after the probe");
            assert_eq!(requests[2].method, "PUT");
            assert_eq!(requests[2].body, b"message");
            assert_eq!(
                requests[2].url.path(),
                "/test-bucket/allowed/events/messages/00000-00000000000000000000-00000000000000000000.bin"
            );
            let state = sink.state.lock().await;
            assert_eq!(state.uploaded, 1);
            assert_eq!(state.lost, 0);
        });
    }

    // FileBuffer only ever records the first message's timestamp, so that's all this can observe.
    #[test]
    fn given_multiple_messages_should_write_in_offset_order_with_batch_key() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            mock_write_probe(&server, "allowed/events/.iggy-sink-probe").await;
            Mock::given(method("PUT"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            let config = S3SinkConfig {
                prefix: Some("/allowed/events/".to_string()),
                endpoint: Some(server.uri()),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                path_template: "{topic}/{timestamp}".to_string(),
                output_format: "raw".to_string(),
                ..test_config()
            };
            let mut sink = S3Sink::new(1, config);
            sink.open().await.expect("Sink should initialize");

            let message = |offset, timestamp, data: &[u8]| ConsumedMessage {
                id: u128::from(offset) + 1,
                offset,
                checksum: 0,
                timestamp,
                origin_timestamp: 0,
                headers: None,
                payload: Payload::Raw(data.to_vec()),
            };
            sink.consume(
                &TopicMetadata {
                    stream: "events".to_string(),
                    topic: "messages".to_string(),
                },
                MessagesMetadata {
                    partition_id: 0,
                    current_offset: 10,
                    schema: Schema::Raw,
                },
                vec![
                    message(10, 1_000_000, b"a"),
                    message(11, 2_000_000, b"b"),
                    message(12, 3_000_000, b"c"),
                ],
            )
            .await
            .expect("Batch should upload");
            sink.close().await.expect("Sink should close");

            let requests = server.received_requests().await.expect("record requests");
            assert_eq!(
                requests.len(),
                3,
                "Probe POST + DELETE, then one data PUT: {requests:?}"
            );
            assert_eq!(requests[2].method, "PUT");
            assert_eq!(
                requests[2].body, b"abc",
                "Each message's own bytes must land in its own offset's position"
            );
            assert_eq!(
                requests[2].url.path(),
                "/test-bucket/allowed/events/messages/1000/00000-00000000000000000010-00000000000000000012.bin",
                "Key must reflect the batch's offset range and the first message's own timestamp, not a shared or stale one"
            );
        });
    }

    // Rotation exposes the middle offset and last timestamp a single flush hides.
    #[test]
    fn given_rotation_mid_batch_should_use_each_segments_own_offset_and_timestamp() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            mock_write_probe(&server, "allowed/events/.iggy-sink-probe").await;
            Mock::given(method("PUT"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            let config = S3SinkConfig {
                prefix: Some("/allowed/events/".to_string()),
                endpoint: Some(server.uri()),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                path_template: "{topic}/{timestamp}".to_string(),
                output_format: "raw".to_string(),
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(2),
                ..test_config()
            };
            let mut sink = S3Sink::new(1, config);
            sink.open().await.expect("Sink should initialize");

            let message = |offset, timestamp, data: &[u8]| ConsumedMessage {
                id: u128::from(offset) + 1,
                offset,
                checksum: 0,
                timestamp,
                origin_timestamp: 0,
                headers: None,
                payload: Payload::Raw(data.to_vec()),
            };
            sink.consume(
                &TopicMetadata {
                    stream: "events".to_string(),
                    topic: "messages".to_string(),
                },
                MessagesMetadata {
                    partition_id: 0,
                    current_offset: 10,
                    schema: Schema::Raw,
                },
                vec![
                    message(10, 1_000_000, b"a"),
                    message(11, 2_000_000, b"b"),
                    message(12, 3_000_000, b"c"),
                ],
            )
            .await
            .expect("Batch should upload");
            sink.close().await.expect("Sink should close");

            let requests = server.received_requests().await.expect("record requests");
            assert_eq!(
                requests.len(),
                4,
                "Probe POST + DELETE, then one PUT per rotated segment: {requests:?}"
            );
            assert_eq!(requests[2].method, "PUT");
            assert_eq!(
                requests[2].body, b"ab",
                "First segment holds messages 1-2"
            );
            assert_eq!(
                requests[2].url.path(),
                "/test-bucket/allowed/events/messages/1000/00000-00000000000000000010-00000000000000000011.bin",
                "First segment's key must reflect message 2's own offset as last_offset"
            );
            assert_eq!(requests[3].method, "PUT");
            assert_eq!(requests[3].body, b"c", "Second segment holds message 3 alone");
            assert_eq!(
                requests[3].url.path(),
                "/test-bucket/allowed/events/messages/3000/00000-00000000000000000012-00000000000000000012.bin",
                "Second segment's key must reflect message 3's own timestamp, not message 1's"
            );
        });
    }

    #[test]
    fn given_a_probe_prefix_when_opening_should_use_the_configured_write_scope() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for (prefix, probe_key) in [
                (None, ".iggy-sink-probe"),
                (Some(""), ".iggy-sink-probe"),
                (Some("/"), ".iggy-sink-probe"),
                (Some("/allowed/events/"), "allowed/events/.iggy-sink-probe"),
            ] {
                let server = MockServer::start().await;
                mock_write_probe(&server, probe_key).await;
                let config = S3SinkConfig {
                    prefix: prefix.map(str::to_string),
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);

                sink.open()
                    .await
                    .expect("Probe should succeed within the configured prefix");
            }
        });
    }

    #[test]
    fn given_transient_probe_failures_when_opening_should_retry_the_failed_step() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for operation in ["POST", "DELETE"] {
                for status in [408, 429, 503] {
                    let server = MockServer::start().await;
                    Mock::given(method(operation))
                        .and(path("/test-bucket/data/.iggy-sink-probe"))
                        .respond_with(ResponseTemplate::new(status))
                        .up_to_n_times(1)
                        .expect(1)
                        .mount(&server)
                        .await;
                    mock_write_probe(&server, "data/.iggy-sink-probe").await;
                    let config = S3SinkConfig {
                        endpoint: Some(server.uri()),
                        access_key_id: Some("test-access-key".into()),
                        secret_access_key: Some("test-secret-key".into()),
                        max_attempts: Some(2),
                        retry_delay: Some("1ms".to_string()),
                        ..test_config()
                    };
                    let mut sink = S3Sink::new(1, config);

                    sink.open()
                        .await
                        .expect("Transient probe failure should recover");
                }
            }
        });
    }

    #[test]
    fn given_a_failed_probe_abort_when_opening_should_refuse_startup() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for (status, expected_attempts) in [(403, 1), (503, 2)] {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path("/test-bucket/data/.iggy-sink-probe"))
                    .and(query_param("uploads", ""))
                    .respond_with(probe_response("data/.iggy-sink-probe", TEST_UPLOAD_ID))
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(method("DELETE"))
                    .and(path("/test-bucket/data/.iggy-sink-probe"))
                    .and(query_param("uploadId", TEST_UPLOAD_ID))
                    .respond_with(ResponseTemplate::new(status))
                    .expect(expected_attempts)
                    .mount(&server)
                    .await;
                let config = S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);

                let result = sink.open().await;

                assert!(matches!(result, Err(Error::InitError(_))), "{result:?}");
                assert!(sink.bucket.is_none(), "Cleanup must succeed before opening");
            }
        });
    }

    #[test]
    fn given_an_empty_upload_id_when_probing_should_fail_without_a_delete_request() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(probe_response("data/.iggy-sink-probe", ""))
                .mount(&server)
                .await;
            let config = S3SinkConfig {
                endpoint: Some(server.uri()),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                ..test_config()
            };
            let mut sink = S3Sink::new(1, config);

            let result = sink.open().await;

            assert!(matches!(result, Err(Error::InitError(_))), "{result:?}");
            let requests = server.received_requests().await.expect("record requests");
            assert_eq!(
                requests.len(),
                1,
                "An abort must identify the multipart upload"
            );
            assert_eq!(requests[0].method, "POST");
        });
    }

    #[test]
    fn given_upload_status_when_writing_should_retry_only_transient_failures() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for status in [200, 403, 404, 408, 429, 503] {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                Mock::given(method("PUT"))
                    .and(path("/test-bucket/data/message.bin"))
                    .respond_with(ResponseTemplate::new(status))
                    .up_to_n_times(1)
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(method("PUT"))
                    .and(path("/test-bucket/data/message.bin"))
                    .respond_with(ResponseTemplate::new(200))
                    .expect(u64::from(matches!(status, 408 | 429 | 503)))
                    .mount(&server)
                    .await;
                let config = S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);
                sink.open()
                    .await
                    .expect("Sink should initialize before uploading");
                let bucket = sink.bucket.as_ref().expect("S3 client should be available");
                let result = sink
                    .upload_with_retry(bucket, "data/message.bin", b"payload")
                    .await;
                if matches!(status, 403 | 404) {
                    assert!(
                        matches!(result, Err(Error::PermanentHttpError(_))),
                        "{result:?}"
                    );
                } else {
                    assert!(result.is_ok(), "status {status}: {result:?}");
                }
            }
        });
    }

    #[test]
    fn given_failed_upload_should_count_each_lost_message_once() {
        const TOTAL_MESSAGES: u64 = 3;
        const ROTATION_MESSAGES: u64 = 2;

        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for previously_buffered in [0, 1] {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                let config = S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    file_rotation: FileRotation::Messages,
                    max_messages_per_file: Some(ROTATION_MESSAGES),
                    max_attempts: Some(1),
                    output_format: "raw".to_string(),
                    ..test_config()
                };
                let mut sink = S3Sink::new(1, config);
                sink.open().await.expect("Sink should initialize");
                let topic = TopicMetadata {
                    stream: "events".to_string(),
                    topic: "messages".to_string(),
                };
                let metadata = || MessagesMetadata {
                    partition_id: 0,
                    current_offset: 0,
                    schema: Schema::Raw,
                };
                let message = |offset| ConsumedMessage {
                    id: u128::from(offset) + 1,
                    offset,
                    checksum: 0,
                    timestamp: 0,
                    origin_timestamp: 0,
                    headers: None,
                    payload: Payload::Raw(vec![1]),
                };
                sink.consume(
                    &topic,
                    metadata(),
                    (0..previously_buffered).map(message).collect(),
                )
                .await
                .expect("Initial messages must remain buffered");
                let result = sink
                    .consume(
                        &topic,
                        metadata(),
                        (previously_buffered..TOTAL_MESSAGES).map(message).collect(),
                    )
                    .await;
                assert!(matches!(result, Err(Error::PermanentHttpError(_))));
                let state = sink.state.lock().await;
                assert_eq!(state.received, TOTAL_MESSAGES);
                assert_eq!(state.uploaded, 0);
                assert_eq!(
                    state.lost, TOTAL_MESSAGES,
                    "Upload failure must count the flushed buffer and unprocessed tail once, with {previously_buffered} previously buffered messages"
                );
            }
        });
    }

    #[test]
    fn given_zero_attempts_should_report_one_failed_upload() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("PUT"))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount(&server)
                .await;
            let config = S3SinkConfig {
                endpoint: Some(server.uri()),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                max_attempts: Some(0),
                ..test_config()
            };
            let bucket = crate::client::create_bucket(&config).expect("Create test client");
            let mut sink = S3Sink::new(1, config);
            sink.validate_and_parse_config()
                .expect("Valid configuration");
            sink.upload_client =
                Some(crate::client::create_upload_client().expect("Create upload client"));
            let error = sink
                .upload_with_retry(&bucket, "message.bin", b"payload")
                .await
                .expect_err("The only upload must fail");
            assert!(
                error.to_string().contains("after 1 attempts"),
                "Report the actual upload count: {error}"
            );
        });
    }

    #[test]
    fn is_retriable_5xx() {
        assert!(is_retriable_status(500));
        assert!(is_retriable_status(502));
        assert!(is_retriable_status(503));
        assert!(is_retriable_status(599));
    }

    #[test]
    fn is_retriable_408_429() {
        assert!(is_retriable_status(408));
        assert!(is_retriable_status(429));
    }

    #[test]
    fn not_retriable_4xx() {
        assert!(!is_retriable_status(400));
        assert!(!is_retriable_status(403));
        assert!(!is_retriable_status(404));
        assert!(!is_retriable_status(405));
    }

    #[test]
    fn not_retriable_2xx() {
        assert!(!is_retriable_status(200));
        assert!(!is_retriable_status(204));
    }

    #[test]
    fn extract_flush_payload_embeds_partition_id() {
        let config = test_config();
        let mut sink = S3Sink::new(1, config);
        sink.validate_and_parse_config().unwrap();

        let key = BufferKey {
            stream: "logs".to_string(),
            topic: "events".to_string(),
            partition_id: 7,
        };

        let mut buffer = FileBuffer::new();
        buffer.append(b"{\"a\":1}", 0, 1_710_597_600_000_000);
        buffer.append(b"{\"b\":2}", 1, 1_710_597_601_000_000);

        let payload = sink.extract_flush_payload(&key, &mut buffer).unwrap();
        assert!(
            payload.s3_key.contains("00007-"),
            "S3 key must contain partition_id: {}",
            payload.s3_key
        );
        assert_eq!(payload.msg_count, 2);
        assert_eq!(payload.first_offset, 0);
        assert_eq!(payload.last_offset, 1);
    }

    #[test]
    fn extract_flush_payload_offset_padding_lex_sort() {
        let config = test_config();
        let mut sink = S3Sink::new(1, config);
        sink.validate_and_parse_config().unwrap();

        let key = BufferKey {
            stream: "s".to_string(),
            topic: "t".to_string(),
            partition_id: 0,
        };

        let mut buf1 = FileBuffer::new();
        buf1.append(b"x", 999_999, 1_000_000);
        let p1 = sink.extract_flush_payload(&key, &mut buf1).unwrap();

        let mut buf2 = FileBuffer::new();
        buf2.append(b"y", 1_000_000, 1_000_000);
        let p2 = sink.extract_flush_payload(&key, &mut buf2).unwrap();

        assert!(
            p1.s3_key < p2.s3_key,
            "Lex sort must be correct: {} < {}",
            p1.s3_key,
            p2.s3_key
        );
    }

    #[test]
    fn validate_max_messages_set_for_rotation_by_messages() {
        let config = S3SinkConfig {
            file_rotation: FileRotation::Messages,
            max_messages_per_file: Some(500),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        sink.validate_and_parse_config().unwrap();
        assert_eq!(sink.resolved().max_messages, 500);
    }

    #[test]
    fn validate_rejects_messages_rotation_without_max() {
        let config = S3SinkConfig {
            file_rotation: FileRotation::Messages,
            max_messages_per_file: None,
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_rejects_zero_max_messages() {
        let config = S3SinkConfig {
            file_rotation: FileRotation::Messages,
            max_messages_per_file: Some(0),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_rejects_zero_max_file_size() {
        let config = S3SinkConfig {
            max_file_size: "0B".to_string(),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_rejects_over_5gib_file_size() {
        let config = S3SinkConfig {
            max_file_size: "10GiB".to_string(),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_rejects_empty_bucket() {
        let config = S3SinkConfig {
            bucket: String::new(),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_rejects_empty_region() {
        let config = S3SinkConfig {
            region: String::new(),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_rejects_empty_path_template() {
        let config = S3SinkConfig {
            path_template: String::new(),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        assert!(sink.validate_and_parse_config().is_err());
    }

    #[test]
    fn validate_size_rotation_max_messages_defaults_to_max() {
        let config = test_config();
        let mut sink = S3Sink::new(1, config);
        sink.validate_and_parse_config().unwrap();
        assert_eq!(sink.resolved().max_messages, u64::MAX);
    }

    #[test]
    fn flush_payload_data_is_json_lines() {
        let config = test_config();
        let mut sink = S3Sink::new(1, config);
        sink.validate_and_parse_config().unwrap();

        let key = BufferKey {
            stream: "s".to_string(),
            topic: "t".to_string(),
            partition_id: 0,
        };

        let mut buffer = FileBuffer::new();
        buffer.append(b"{\"a\":1}", 0, 1_000_000);
        buffer.append(b"{\"b\":2}", 1, 2_000_000);

        let payload = sink.extract_flush_payload(&key, &mut buffer).unwrap();
        assert_eq!(payload.data, b"{\"a\":1}\n{\"b\":2}\n");
    }

    #[test]
    fn flush_payload_data_is_json_array() {
        let config = S3SinkConfig {
            output_format: "json_array".to_string(),
            ..test_config()
        };
        let mut sink = S3Sink::new(1, config);
        sink.validate_and_parse_config().unwrap();

        let key = BufferKey {
            stream: "s".to_string(),
            topic: "t".to_string(),
            partition_id: 0,
        };

        let mut buffer = FileBuffer::new();
        buffer.append(b"{\"a\":1}", 0, 1_000_000);
        buffer.append(b"{\"b\":2}", 1, 2_000_000);

        let payload = sink.extract_flush_payload(&key, &mut buffer).unwrap();
        assert_eq!(payload.data, b"[{\"a\":1},{\"b\":2}]");
    }

    #[test]
    fn close_without_bucket_does_not_panic() {
        let config = test_config();
        let mut sink = S3Sink::new(1, config);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = rt.block_on(sink.close());
        assert!(result.is_ok());
    }

    const PARTITION_0_KEY: &str = "/test-bucket/data/events/messages/1970-01-01/00/00000-00000000000000000000-00000000000000000001.bin";
    const PARTITION_1_KEY: &str = "/test-bucket/data/events/messages/1970-01-01/00/00001-00000000000000000000-00000000000000000001.bin";
    const TWO_MESSAGES: &[u8] = br#"{"value":0}{"value":1}"#;

    async fn at_least_once_sink(server: &MockServer, config: S3SinkConfig) -> S3Sink {
        mock_write_probe(server, "data/.iggy-sink-probe").await;
        let config = S3SinkConfig {
            endpoint: Some(server.uri()),
            access_key_id: Some("test-access-key".into()),
            secret_access_key: Some("test-secret-key".into()),
            output_format: "raw".to_string(),
            max_attempts: config.max_attempts.or(Some(1)),
            ..config
        };
        let mut sink = S3Sink::new(1, config);
        sink.open().await.expect("Sink should initialize");
        sink.enable_at_least_once()
            .expect("The S3 sink delivers at least once");
        sink
    }

    async fn accept_uploads(server: &MockServer) {
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(200))
            .mount(server)
            .await;
    }

    /// Answers the next `times` uploads with `status`. Mount it before `accept_uploads`.
    async fn answer_uploads(server: &MockServer, status: u16, times: u64) {
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(status))
            .up_to_n_times(times)
            .mount(server)
            .await;
    }

    /// Answers the next `times` uploads the way S3 answers a stalled request body.
    async fn time_out_uploads(server: &MockServer, times: u64) {
        Mock::given(method("PUT"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                "<Error><Code>RequestTimeout</Code><Message>Your socket connection to the server \
                 was not read from or written to within the timeout period.</Message></Error>",
            ))
            .up_to_n_times(times)
            .mount(server)
            .await;
    }

    fn events_topic() -> TopicMetadata {
        TopicMetadata {
            stream: "events".to_string(),
            topic: "messages".to_string(),
        }
    }

    fn partition_metadata(partition_id: u32) -> MessagesMetadata {
        MessagesMetadata {
            partition_id,
            current_offset: 1,
            schema: Schema::Raw,
        }
    }

    async fn consume_two(sink: &S3Sink, partition_id: u32) -> Result<(), Error> {
        sink.consume(
            &events_topic(),
            partition_metadata(partition_id),
            vec![raw_message(0), raw_message(1)],
        )
        .await
    }

    fn up_to_offset_1(partition_ids: &[u32]) -> Vec<FlushPartition> {
        partition_ids
            .iter()
            .map(|&partition_id| FlushPartition {
                partition_id,
                offset: 1,
            })
            .collect()
    }

    async fn data_uploads(server: &MockServer) -> Vec<wiremock::Request> {
        server
            .received_requests()
            .await
            .expect("record requests")
            .into_iter()
            .filter(|request| request.method == "PUT")
            .collect()
    }

    async fn buffered(sink: &S3Sink, partition_id: u32) -> u64 {
        let key = BufferKey {
            stream: "events".to_string(),
            topic: "messages".to_string(),
            partition_id,
        };
        let buffer = sink
            .buffers
            .get(&key)
            .map(|entry| entry.value().clone())
            .expect("The partition has a buffer");
        buffer.lock().await.message_count()
    }

    #[test]
    fn given_at_least_once_when_flushing_should_upload_only_the_listed_partitions() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");
            consume_two(&sink, 1).await.expect("Partition 1 buffers");
            assert!(
                data_uploads(&server).await.is_empty(),
                "Nothing uploads before a flush or a rotation"
            );

            sink.flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect("The flush uploads partition 0");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1, "{uploads:?}");
            assert_eq!(uploads[0].url.path(), PARTITION_0_KEY);
            assert_eq!(uploads[0].body, TWO_MESSAGES);
            assert_eq!(buffered(&sink, 0).await, 0);
            assert_eq!(
                buffered(&sink, 1).await,
                2,
                "A flush must keep the buffer of a partition it does not list"
            );
        });
    }

    #[test]
    fn given_at_least_once_when_flushing_an_empty_or_unknown_partition_should_upload_nothing() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let config = S3SinkConfig {
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(2),
                ..test_config()
            };
            let sink = at_least_once_sink(&server, config).await;
            consume_two(&sink, 0).await.expect("Partition 0 rotates");
            assert_eq!(data_uploads(&server).await.len(), 1, "The rotation uploads");

            sink.flush(&events_topic(), &up_to_offset_1(&[0, 7]))
                .await
                .expect("A flush with nothing to upload succeeds");

            let uploads = data_uploads(&server).await;
            assert_eq!(
                uploads.len(),
                1,
                "Neither the emptied buffer nor the unknown partition uploads: {uploads:?}"
            );
        });
    }

    #[test]
    fn given_at_least_once_when_closing_should_upload_nothing() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let mut sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            sink.close().await.expect("Sink should close");

            assert!(
                data_uploads(&server).await.is_empty(),
                "No flush covered these messages, so the next start delivers them again"
            );
        });
    }

    #[test]
    fn given_at_least_once_when_a_flush_fails_should_discard_every_listed_partition() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            answer_uploads(&server, 503, 1).await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");
            consume_two(&sink, 1).await.expect("Partition 1 buffers");
            consume_two(&sink, 2).await.expect("Partition 2 buffers");
            let partitions = up_to_offset_1(&[0, 1]);

            let result = sink.flush(&events_topic(), &partitions).await;

            assert!(
                matches!(result, Err(Error::CannotStoreData(_))),
                "{result:?}"
            );
            let uploads = data_uploads(&server).await;
            assert_eq!(
                uploads.len(),
                1,
                "One failed upload, no loss marker and no upload of partition 1: {uploads:?}"
            );
            assert_eq!(buffered(&sink, 0).await, 0);
            assert_eq!(
                buffered(&sink, 1).await,
                0,
                "The runtime hands partition 1 over again, so keeping it would write it twice"
            );
            assert_eq!(
                buffered(&sink, 2).await,
                2,
                "The runtime does not hand an unlisted partition over again, so dropping it would lose it"
            );
            assert_eq!(sink.state.lock().await.lost, 0);

            consume_two(&sink, 0).await.expect("Partition 0 buffers");
            consume_two(&sink, 1).await.expect("Partition 1 buffers");
            sink.flush(&events_topic(), &partitions)
                .await
                .expect("The redelivered messages upload");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 3, "{uploads:?}");
            assert_eq!(uploads[1].url.path(), PARTITION_0_KEY);
            assert_eq!(uploads[1].body, TWO_MESSAGES);
            assert_eq!(uploads[2].url.path(), PARTITION_1_KEY);
            assert_eq!(
                uploads[2].body, TWO_MESSAGES,
                "The partition that was not uploaded must hold each redelivered message once"
            );
        });
    }

    #[test]
    fn given_at_least_once_when_a_later_partition_fails_to_flush_should_discard_the_ones_after_it()
    {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            answer_uploads(&server, 200, 1).await;
            answer_uploads(&server, 503, u64::MAX).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");
            consume_two(&sink, 1).await.expect("Partition 1 buffers");
            consume_two(&sink, 2).await.expect("Partition 2 buffers");

            let result = sink
                .flush(&events_topic(), &up_to_offset_1(&[0, 1, 2]))
                .await;

            assert!(
                matches!(result, Err(Error::CannotStoreData(_))),
                "{result:?}"
            );
            let uploads = data_uploads(&server).await;
            assert_eq!(
                uploads.len(),
                2,
                "Partition 2 comes after the failure and must not upload: {uploads:?}"
            );
            assert_eq!(uploads[0].url.path(), PARTITION_0_KEY);
            assert_eq!(uploads[1].url.path(), PARTITION_1_KEY);
            assert_eq!(
                buffered(&sink, 2).await,
                0,
                "The runtime hands partition 2 over again, so keeping it would write it twice"
            );
        });
    }

    #[test]
    fn given_at_least_once_when_a_flush_cannot_name_the_file_should_fail_before_any_upload() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let config = S3SinkConfig {
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(2),
                ..test_config()
            };
            let sink = at_least_once_sink(&server, config).await;
            // The key of a file takes its date from the first message, and this one has none.
            // The rotation after offset 1 makes it the first message of the second file.
            let undated = ConsumedMessage {
                timestamp: u64::MAX,
                ..raw_message(2)
            };
            sink.consume(
                &events_topic(),
                partition_metadata(1),
                vec![raw_message(0), raw_message(1), undated],
            )
            .await
            .expect("The first file rotates and the third message buffers");

            let error = sink
                .flush(
                    &events_topic(),
                    &[FlushPartition {
                        partition_id: 1,
                        offset: 2,
                    }],
                )
                .await
                .expect_err("A file that cannot be named fails the flush");

            assert!(matches!(error, Error::InvalidRecordValue(_)), "{error:?}");
            assert!(
                error
                    .to_string()
                    .contains("events/messages/1 that starts at offset 2"),
                "The error must name the partition and the first offset of the file: {error}"
            );
            assert_eq!(
                data_uploads(&server).await.len(),
                1,
                "Only the rotated file is uploaded"
            );
            assert_eq!(buffered(&sink, 1).await, 0);
        });
    }

    #[test]
    fn given_at_least_once_when_a_rotation_upload_fails_should_write_no_loss_marker() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            answer_uploads(&server, 503, u64::MAX).await;
            let config = S3SinkConfig {
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(2),
                ..test_config()
            };
            let sink = at_least_once_sink(&server, config).await;

            let result = sink
                .consume(
                    &events_topic(),
                    partition_metadata(0),
                    vec![raw_message(0), raw_message(1), raw_message(2)],
                )
                .await;

            assert!(
                matches!(result, Err(Error::CannotStoreData(_))),
                "{result:?}"
            );
            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1, "No loss marker: {uploads:?}");
            assert_eq!(sink.state.lock().await.lost, 0);
        });
    }

    #[test]
    fn given_at_least_once_when_consume_fails_with_buffered_messages_should_discard_them() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let config = S3SinkConfig {
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(3),
                ..test_config()
            };
            let sink = at_least_once_sink(&server, config).await;
            // The key of a file takes its date from the first message, and this one has none.
            let undated = ConsumedMessage {
                timestamp: u64::MAX,
                ..raw_message(0)
            };
            sink.consume(
                &events_topic(),
                partition_metadata(0),
                vec![undated, raw_message(1)],
            )
            .await
            .expect("Two messages buffer below the rotation");
            consume_two(&sink, 1).await.expect("Partition 1 buffers");

            let result = sink
                .consume(&events_topic(), partition_metadata(0), vec![raw_message(2)])
                .await;

            assert!(
                matches!(result, Err(Error::InvalidRecordValue(_))),
                "The rotation cannot name the file: {result:?}"
            );
            assert_eq!(
                buffered(&sink, 0).await,
                0,
                "The runtime hands the partition over again, so keeping it would write it twice"
            );
            assert_eq!(
                buffered(&sink, 1).await,
                2,
                "The runtime does not hand another partition over again, so dropping it would lose it"
            );

            sink.consume(
                &events_topic(),
                partition_metadata(0),
                vec![raw_message(0), raw_message(1), raw_message(2)],
            )
            .await
            .expect("The redelivered messages rotate into a file");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1, "{uploads:?}");
            assert_eq!(uploads[0].body, br#"{"value":0}{"value":1}{"value":2}"#);
        });
    }

    #[test]
    fn given_at_least_once_when_a_partition_is_read_again_without_a_failure_should_upload_one_copy()
    {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            consume_two(&sink, 0)
                .await
                .expect("The same offsets buffer again");
            sink.flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect("The flush uploads partition 0");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1, "{uploads:?}");
            assert_eq!(uploads[0].url.path(), PARTITION_0_KEY);
            assert_eq!(
                uploads[0].body, TWO_MESSAGES,
                "The second copy must replace the first one, not follow it"
            );
        });
    }

    #[test]
    fn given_at_least_once_when_the_only_buffered_message_is_read_again_should_upload_one_copy() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            for _ in 0..2 {
                sink.consume(&events_topic(), partition_metadata(0), vec![raw_message(0)])
                    .await
                    .expect("The message buffers");
            }

            sink.flush(
                &events_topic(),
                &[FlushPartition {
                    partition_id: 0,
                    offset: 0,
                }],
            )
            .await
            .expect("The flush uploads partition 0");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1, "{uploads:?}");
            assert!(
                uploads[0]
                    .url
                    .path()
                    .ends_with("/00000-00000000000000000000-00000000000000000000.bin"),
                "{}",
                uploads[0].url.path()
            );
            assert_eq!(uploads[0].body, br#"{"value":0}"#);
        });
    }

    #[test]
    fn given_at_least_once_when_read_again_from_before_the_buffer_should_drop_the_buffer() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let config = S3SinkConfig {
                file_rotation: FileRotation::Messages,
                max_messages_per_file: Some(2),
                ..test_config()
            };
            let sink = at_least_once_sink(&server, config).await;
            // Each delivery rotates offsets 0 and 1 into a file and leaves offset 2 buffered.
            for _ in 0..2 {
                sink.consume(
                    &events_topic(),
                    partition_metadata(0),
                    vec![raw_message(0), raw_message(1), raw_message(2)],
                )
                .await
                .expect("The messages rotate and buffer");
            }

            sink.flush(
                &events_topic(),
                &[FlushPartition {
                    partition_id: 0,
                    offset: 2,
                }],
            )
            .await
            .expect("The flush uploads the remainder");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 3, "{uploads:?}");
            assert_eq!(uploads[0].url.path(), PARTITION_0_KEY);
            assert_eq!(
                uploads[1].url.path(),
                PARTITION_0_KEY,
                "The second delivery must rotate the same file, not one that starts at offset 2"
            );
            assert_eq!(uploads[1].body, TWO_MESSAGES);
            assert!(
                uploads[2]
                    .url
                    .path()
                    .ends_with("/00000-00000000000000000002-00000000000000000002.bin"),
                "{}",
                uploads[2].url.path()
            );
            assert_eq!(uploads[2].body, br#"{"value":2}"#);
        });
    }

    #[test]
    fn given_at_least_once_when_the_bucket_refuses_an_upload_should_fail_permanently() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            answer_uploads(&server, 403, u64::MAX).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("A refused upload fails the flush");

            assert!(error.is_permanent(), "{error:?}");
        });
    }

    #[test]
    fn given_at_least_once_when_an_upload_is_redirected_should_fail_without_following_it() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for status in [301, 302, 303, 307, 308] {
                let server = MockServer::start().await;
                Mock::given(method("PUT"))
                    .and(path(PARTITION_0_KEY))
                    .respond_with(
                        ResponseTemplate::new(status)
                            .insert_header("Location", format!("{}/elsewhere", server.uri())),
                    )
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(path("/elsewhere"))
                    .respond_with(ResponseTemplate::new(200))
                    .mount(&server)
                    .await;
                let sink = at_least_once_sink(&server, test_config()).await;
                consume_two(&sink, 0).await.expect("Partition 0 buffers");

                let error = sink
                    .flush(&events_topic(), &up_to_offset_1(&[0]))
                    .await
                    .expect_err("A redirected upload fails the flush");

                assert!(error.is_permanent(), "status {status}: {error:?}");
                let followed: Vec<String> = server
                    .received_requests()
                    .await
                    .expect("record requests")
                    .iter()
                    .filter(|request| request.url.path() == "/elsewhere")
                    .map(|request| request.method.to_string())
                    .collect();
                assert!(followed.is_empty(), "status {status}: {followed:?}");
                assert_eq!(data_uploads(&server).await.len(), 1, "status {status}");
            }
        });
    }

    #[test]
    fn given_at_most_once_when_an_upload_is_redirected_should_lose_the_file_without_following_it() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for status in [303, 307] {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                Mock::given(method("PUT"))
                    .and(path(PARTITION_0_KEY))
                    .respond_with(
                        ResponseTemplate::new(status)
                            .insert_header("Location", format!("{}/elsewhere", server.uri())),
                    )
                    .expect(1)
                    .mount(&server)
                    .await;
                Mock::given(path("/elsewhere"))
                    .respond_with(ResponseTemplate::new(200))
                    .mount(&server)
                    .await;
                accept_uploads(&server).await;
                let mut sink = S3Sink::new(
                    1,
                    S3SinkConfig {
                        endpoint: Some(server.uri()),
                        access_key_id: Some("test-access-key".into()),
                        secret_access_key: Some("test-secret-key".into()),
                        output_format: "raw".to_string(),
                        file_rotation: FileRotation::Messages,
                        max_messages_per_file: Some(2),
                        ..test_config()
                    },
                );
                sink.open().await.expect("Sink should initialize");

                let error = consume_two(&sink, 0)
                    .await
                    .expect_err("The redirected rotation upload fails");

                assert!(error.is_permanent(), "status {status}: {error:?}");
                let requests = server.received_requests().await.expect("record requests");
                assert!(
                    requests
                        .iter()
                        .all(|request| request.url.path() != "/elsewhere"),
                    "status {status}: the redirect was followed"
                );
                let uploads = data_uploads(&server).await;
                let paths: Vec<&str> = uploads.iter().map(|upload| upload.url.path()).collect();
                assert_eq!(
                    paths,
                    [PARTITION_0_KEY, &format!("{PARTITION_0_KEY}.lost")],
                    "status {status}"
                );
                let state = sink.state.lock().await;
                assert_eq!((state.uploaded, state.lost), (0, 2), "status {status}");
            }
        });
    }

    /// Answers the next `times` uploads of partition 0 with `status`, the S3 error `code` and
    /// a `Location` that answers every request with 200, so a followed redirect reads as
    /// accepted. Mount it before `accept_uploads`.
    async fn redirect_uploads(server: &MockServer, status: u16, code: &str, times: u64) {
        Mock::given(path("/elsewhere"))
            .respond_with(ResponseTemplate::new(200))
            .mount(server)
            .await;
        Mock::given(method("PUT"))
            .and(path(PARTITION_0_KEY))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("Location", format!("{}/elsewhere", server.uri()))
                    .set_body_string(format!(
                        "<Error><Code>{code}</Code><Message>Please re-send this request to the \
                         specified temporary endpoint.</Message></Error>"
                    )),
            )
            .up_to_n_times(times)
            .mount(server)
            .await;
    }

    async fn followed_redirects(server: &MockServer) -> usize {
        server
            .received_requests()
            .await
            .expect("record requests")
            .iter()
            .filter(|request| request.url.path() == "/elsewhere")
            .count()
    }

    #[test]
    fn given_at_least_once_when_s3_redirects_an_upload_temporarily_should_retry_it_without_following()
     {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for code in ["Redirect", "TemporaryRedirect"] {
                let server = MockServer::start().await;
                redirect_uploads(&server, 307, code, 1).await;
                accept_uploads(&server).await;
                let sink = at_least_once_sink(
                    &server,
                    S3SinkConfig {
                        max_attempts: Some(2),
                        retry_delay: Some("1ms".to_string()),
                        ..test_config()
                    },
                )
                .await;
                consume_two(&sink, 0).await.expect("Partition 0 buffers");

                sink.flush(&events_topic(), &up_to_offset_1(&[0]))
                    .await
                    .expect("The second attempt uploads the file");

                let uploads = data_uploads(&server).await;
                let paths: Vec<&str> = uploads.iter().map(|upload| upload.url.path()).collect();
                assert_eq!(paths, [PARTITION_0_KEY, PARTITION_0_KEY], "{code}");
                assert_eq!(followed_redirects(&server).await, 0, "{code}");
            }
        });
    }

    #[test]
    fn given_at_least_once_when_s3_redirects_every_upload_temporarily_should_fail_transiently() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            redirect_uploads(&server, 307, "TemporaryRedirect", u64::MAX).await;
            let sink = at_least_once_sink(
                &server,
                S3SinkConfig {
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                },
            )
            .await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("An upload that is always redirected fails the flush");

            assert!(!error.is_permanent(), "{error:?}");
            assert!(error.to_string().contains("TemporaryRedirect"), "{error}");
            assert_eq!(data_uploads(&server).await.len(), 2);
            assert_eq!(followed_redirects(&server).await, 0);
        });
    }

    #[test]
    fn given_at_least_once_when_a_redirect_has_another_status_or_code_should_not_retry_it() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for (status, code) in [
                (301, "PermanentRedirect"),
                (302, "TemporaryRedirect"),
                (307, "PermanentRedirect"),
            ] {
                let server = MockServer::start().await;
                redirect_uploads(&server, status, code, u64::MAX).await;
                let sink = at_least_once_sink(
                    &server,
                    S3SinkConfig {
                        max_attempts: Some(2),
                        retry_delay: Some("1ms".to_string()),
                        ..test_config()
                    },
                )
                .await;
                consume_two(&sink, 0).await.expect("Partition 0 buffers");

                let error = sink
                    .flush(&events_topic(), &up_to_offset_1(&[0]))
                    .await
                    .expect_err("A redirected upload fails the flush");

                assert!(error.is_permanent(), "{status} {code}: {error:?}");
                assert!(error.to_string().contains(code), "{status} {code}: {error}");
                assert_eq!(data_uploads(&server).await.len(), 1, "{status} {code}");
                assert_eq!(followed_redirects(&server).await, 0, "{status} {code}");
            }
        });
    }

    #[test]
    fn given_at_most_once_when_s3_redirects_an_upload_temporarily_should_not_retry_the_upload() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for code in ["Redirect", "TemporaryRedirect"] {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                redirect_uploads(&server, 307, code, 1).await;
                accept_uploads(&server).await;
                let mut sink = S3Sink::new(
                    1,
                    S3SinkConfig {
                        endpoint: Some(server.uri()),
                        access_key_id: Some("test-access-key".into()),
                        secret_access_key: Some("test-secret-key".into()),
                        output_format: "raw".to_string(),
                        file_rotation: FileRotation::Messages,
                        max_messages_per_file: Some(2),
                        max_attempts: Some(3),
                        retry_delay: Some("1ms".to_string()),
                        ..test_config()
                    },
                );
                sink.open().await.expect("Sink should initialize");

                let error = consume_two(&sink, 0)
                    .await
                    .expect_err("The redirected rotation upload fails");

                assert!(error.is_permanent(), "{code}: {error:?}");
                let uploads = data_uploads(&server).await;
                let paths: Vec<&str> = uploads.iter().map(|upload| upload.url.path()).collect();
                assert_eq!(
                    paths,
                    [PARTITION_0_KEY, &format!("{PARTITION_0_KEY}.lost")],
                    "{code}: one request for the file, then its loss marker"
                );
                assert_eq!(followed_redirects(&server).await, 0, "{code}");
                assert_eq!(sink.state.lock().await.lost, 2, "{code}");
            }
        });
    }

    #[test]
    fn given_at_least_once_when_an_upload_is_not_answered_in_time_should_time_out_each_attempt() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("PUT"))
                .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
                .mount(&server)
                .await;
            let mut sink = at_least_once_sink(
                &server,
                S3SinkConfig {
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                },
            )
            .await;
            sink.bucket
                .as_mut()
                .expect("S3 client should be available")
                .set_request_timeout(Some(Duration::from_millis(500)));
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("An upload that is not answered in time fails the flush");

            assert!(!error.is_permanent(), "{error:?}");
            assert_eq!(data_uploads(&server).await.len(), 2);
        });
    }

    #[test]
    fn given_at_least_once_when_s3_times_out_an_upload_should_retry_it() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            time_out_uploads(&server, 1).await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(
                &server,
                S3SinkConfig {
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                },
            )
            .await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            sink.flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect("The second attempt uploads the file");

            assert_eq!(data_uploads(&server).await.len(), 2);
        });
    }

    #[test]
    fn given_at_least_once_when_s3_reports_an_expired_token_should_retry_the_upload() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("PUT"))
                .respond_with(
                    ResponseTemplate::new(400)
                        .set_body_string("<Error><Code>ExpiredToken</Code></Error>"),
                )
                .up_to_n_times(1)
                .mount(&server)
                .await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(
                &server,
                S3SinkConfig {
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                },
            )
            .await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            sink.flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect("The second attempt uploads the file");

            assert_eq!(data_uploads(&server).await.len(), 2);
        });
    }

    #[test]
    fn given_at_least_once_when_s3_times_out_every_upload_should_fail_transiently() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            time_out_uploads(&server, u64::MAX).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("An upload that always times out fails the flush");

            assert!(!error.is_permanent(), "{error:?}");
        });
    }

    #[test]
    fn given_at_most_once_when_s3_times_out_or_expires_a_token_should_not_retry_the_upload() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            for code in RETRIABLE_BAD_REQUEST_CODES {
                let server = MockServer::start().await;
                mock_write_probe(&server, "data/.iggy-sink-probe").await;
                Mock::given(method("PUT"))
                    .respond_with(
                        ResponseTemplate::new(400)
                            .set_body_string(format!("<Error><Code>{code}</Code></Error>")),
                    )
                    .up_to_n_times(1)
                    .mount(&server)
                    .await;
                accept_uploads(&server).await;
                let mut sink = S3Sink::new(
                    1,
                    S3SinkConfig {
                        endpoint: Some(server.uri()),
                        access_key_id: Some("test-access-key".into()),
                        secret_access_key: Some("test-secret-key".into()),
                        output_format: "raw".to_string(),
                        file_rotation: FileRotation::Messages,
                        max_messages_per_file: Some(2),
                        max_attempts: Some(3),
                        retry_delay: Some("1ms".to_string()),
                        ..test_config()
                    },
                );
                sink.open().await.expect("Sink should initialize");

                let error = consume_two(&sink, 0)
                    .await
                    .expect_err("The rotation upload fails");

                assert!(error.is_permanent(), "{code}: {error:?}");
                let uploads = data_uploads(&server).await;
                let paths: Vec<&str> = uploads.iter().map(|upload| upload.url.path()).collect();
                assert_eq!(
                    paths,
                    [PARTITION_0_KEY, &format!("{PARTITION_0_KEY}.lost")],
                    "{code}: one request for the file, then its loss marker"
                );
                let marker = String::from_utf8_lossy(&uploads[1].body);
                assert!(
                    marker.starts_with("offset_range: 0-1\nmessage_count: 2\n"),
                    "{code}: {marker}"
                );
                assert!(marker.contains(code), "{code}: {marker}");
                assert_eq!(sink.state.lock().await.lost, 2, "{code}");
            }
        });
    }

    #[test]
    fn given_a_bad_request_when_its_body_has_another_code_should_not_be_retriable() {
        assert!(!is_retriable_bad_request(400, Some("InvalidDigest")));
        assert!(!is_retriable_bad_request(400, None));
        assert!(!is_retriable_bad_request(403, Some("RequestTimeout")));
        assert!(!is_retriable_bad_request(403, Some("ExpiredToken")));
    }

    #[test]
    fn given_a_redirect_when_its_status_or_code_is_another_should_not_be_retriable() {
        assert!(!is_retriable_redirect(307, Some("PermanentRedirect")));
        assert!(!is_retriable_redirect(307, None));
        assert!(!is_retriable_redirect(301, Some("Redirect")));
        assert!(!is_retriable_redirect(400, Some("TemporaryRedirect")));
    }

    #[test]
    fn given_an_error_response_when_reading_its_code_should_return_the_code_element() {
        assert_eq!(
            error_code(b"<Error><Code>AccessDenied</Code><Message>Denied</Message></Error>"),
            Some("AccessDenied")
        );
        assert_eq!(error_code(b""), None);
        assert_eq!(error_code(b"<Error><Code>Unclosed"), None);
    }

    #[test]
    fn given_a_refused_upload_when_failing_should_name_the_error_code() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            Mock::given(method("PUT"))
                .respond_with(
                    ResponseTemplate::new(400)
                        .set_body_string("<Error><Code>EntityTooLarge</Code></Error>"),
                )
                .mount(&server)
                .await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("A refused upload fails the flush");

            assert!(error.is_permanent(), "{error:?}");
            assert!(error.to_string().contains("EntityTooLarge"), "{error}");
        });
    }

    /// Opens a sink against a mock S3 API, which resolves its settings.
    async fn opened_sink(config: S3SinkConfig) -> S3Sink {
        let server = MockServer::start().await;
        mock_write_probe(&server, "data/.iggy-sink-probe").await;
        let mut sink = S3Sink::new(
            1,
            S3SinkConfig {
                endpoint: Some(server.uri()),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                ..config
            },
        );
        sink.open().await.expect("Sink should initialize");
        sink
    }

    /// Opens a sink against a mock S3 API and then points its uploads at `address`.
    async fn sink_for_listener(
        address: SocketAddr,
        at_least_once: bool,
        config: S3SinkConfig,
    ) -> S3Sink {
        let mut sink = opened_sink(config.clone()).await;
        if at_least_once {
            sink.enable_at_least_once()
                .expect("The S3 sink delivers at least once");
        }
        sink.bucket = Some(
            crate::client::create_bucket(&S3SinkConfig {
                endpoint: Some(format!("http://{address}")),
                access_key_id: Some("test-access-key".into()),
                secret_access_key: Some("test-secret-key".into()),
                ..config
            })
            .expect("Create a client for the listener"),
        );
        sink
    }

    /// Reads one request to its end, so that closing the connection cannot reset it while
    /// the client still sends.
    async fn read_request(stream: &mut TcpStream) {
        let mut request = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let read = stream.read(&mut chunk).await.unwrap_or_default();
            if read == 0 {
                return;
            }
            request.extend_from_slice(&chunk[..read]);
            let Some(head_len) = request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .map(|position| position + 4)
            else {
                continue;
            };
            let head = String::from_utf8_lossy(&request[..head_len]).to_ascii_lowercase();
            let body_len = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or_default();
            if request.len() >= head_len + body_len {
                return;
            }
        }
    }

    /// Answers every request with `status_line` and the start of a longer body, then closes
    /// the connection. Returns the address and the count of accepted connections.
    async fn cut_off_answers(status_line: &'static str) -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Bind a local listener");
        let address = listener.local_addr().expect("The listener has an address");
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::clone(&connections);
        let _accepting = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _: usize = accepted.fetch_add(1, Ordering::Relaxed);
                read_request(&mut stream).await;
                let answer =
                    format!("HTTP/1.1 {status_line}\r\nContent-Length: 200\r\n\r\n<Error>");
                stream
                    .write_all(answer.as_bytes())
                    .await
                    .unwrap_or_default();
                stream.shutdown().await.unwrap_or_default();
            }
        });
        (address, connections)
    }

    #[test]
    fn given_include_metadata_when_writing_json_lines_should_carry_offsets() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let sink = opened_sink(test_config()).await;

            assert!(sink.records_carry_offsets());
        });
    }

    #[test]
    fn given_include_metadata_disabled_when_writing_json_lines_should_carry_no_offsets() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let sink = opened_sink(S3SinkConfig {
                include_metadata: false,
                ..test_config()
            })
            .await;

            assert!(!sink.records_carry_offsets());
        });
    }

    #[test]
    fn given_include_metadata_when_writing_raw_output_should_carry_no_offsets() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let sink = opened_sink(S3SinkConfig {
                output_format: "raw".to_string(),
                ..test_config()
            })
            .await;

            assert!(!sink.records_carry_offsets());
        });
    }

    #[test]
    fn given_uploads_without_a_response_when_retrying_should_send_one_request_per_attempt() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            // Accepts every connection and closes it without an answer.
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("Bind a local listener");
            let address = listener.local_addr().expect("The listener has an address");
            let connections = Arc::new(AtomicUsize::new(0));
            let accepted = Arc::clone(&connections);
            let _accepting = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let _: usize = accepted.fetch_add(1, Ordering::Relaxed);
                    drop(stream);
                }
            });
            let config = S3SinkConfig {
                output_format: "raw".to_string(),
                max_attempts: Some(2),
                retry_delay: Some("1ms".to_string()),
                ..test_config()
            };
            let sink = sink_for_listener(address, true, config).await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("An upload without a response fails the flush");

            assert!(!error.is_permanent(), "{error:?}");
            assert_eq!(connections.load(Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn given_at_least_once_when_an_answer_ends_before_its_body_should_go_by_its_status() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            // The status line, whether the failure is permanent, and the uploads sent with
            // `max_attempts = 2`.
            for (status_line, permanent, uploads) in [
                ("200 OK", None, 1),
                ("301 Moved Permanently", Some(true), 1),
                ("307 Temporary Redirect", Some(false), 2),
                ("400 Bad Request", Some(false), 2),
                ("403 Forbidden", Some(true), 1),
                ("404 Not Found", Some(true), 1),
            ] {
                let (address, connections) = cut_off_answers(status_line).await;
                let config = S3SinkConfig {
                    output_format: "raw".to_string(),
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                };
                let sink = sink_for_listener(address, true, config).await;
                consume_two(&sink, 0).await.expect("Partition 0 buffers");

                let result = sink.flush(&events_topic(), &up_to_offset_1(&[0])).await;

                assert_eq!(
                    result.as_ref().err().map(Error::is_permanent),
                    permanent,
                    "{status_line}: {result:?}"
                );
                if let Err(error) = &result {
                    assert!(
                        error.to_string().contains("incomplete response body"),
                        "{status_line}: {error}"
                    );
                }
                assert_eq!(
                    connections.load(Ordering::Relaxed),
                    uploads,
                    "{status_line}"
                );
            }
        });
    }

    #[test]
    fn given_at_most_once_when_an_answer_ends_before_its_body_should_go_by_its_status() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            // The status line, whether the file is lost, and the connections with
            // `max_attempts = 2`: one for the file, and one for the loss marker of a lost file.
            for (status_line, lost, expected_connections) in [
                ("200 OK", false, 1),
                ("307 Temporary Redirect", true, 2),
                ("400 Bad Request", true, 2),
                ("403 Forbidden", true, 2),
            ] {
                let (address, connections) = cut_off_answers(status_line).await;
                let config = S3SinkConfig {
                    output_format: "raw".to_string(),
                    file_rotation: FileRotation::Messages,
                    max_messages_per_file: Some(2),
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                };
                let sink = sink_for_listener(address, false, config).await;

                let result = consume_two(&sink, 0).await;

                if lost {
                    let error = result.expect_err("The rotation upload fails");
                    assert!(error.is_permanent(), "{status_line}: {error:?}");
                    assert!(
                        error.to_string().contains("incomplete response body"),
                        "{status_line}: {error}"
                    );
                } else {
                    result.expect("A 2xx status is a written file");
                }
                let state = sink.state.lock().await;
                assert_eq!(
                    (state.uploaded, state.lost),
                    if lost { (0, 2) } else { (2, 0) },
                    "{status_line}"
                );
                assert_eq!(
                    connections.load(Ordering::Relaxed),
                    expected_connections,
                    "{status_line}"
                );
            }
        });
    }

    #[test]
    fn given_at_least_once_when_a_bad_request_has_a_whole_body_without_a_code_should_not_retry_it()
    {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            answer_uploads(&server, 400, u64::MAX).await;
            let sink = at_least_once_sink(
                &server,
                S3SinkConfig {
                    max_attempts: Some(2),
                    retry_delay: Some("1ms".to_string()),
                    ..test_config()
                },
            )
            .await;
            consume_two(&sink, 0).await.expect("Partition 0 buffers");

            let error = sink
                .flush(&events_topic(), &up_to_offset_1(&[0]))
                .await
                .expect_err("A refused upload fails the flush");

            assert!(error.is_permanent(), "{error:?}");
            assert!(error.to_string().contains("no error code"), "{error}");
            assert_eq!(data_uploads(&server).await.len(), 1);
        });
    }

    #[test]
    fn given_at_most_once_when_a_batch_starts_inside_the_buffer_should_keep_the_buffer() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            mock_write_probe(&server, "data/.iggy-sink-probe").await;
            accept_uploads(&server).await;
            let mut sink = S3Sink::new(
                1,
                S3SinkConfig {
                    endpoint: Some(server.uri()),
                    access_key_id: Some("test-access-key".into()),
                    secret_access_key: Some("test-secret-key".into()),
                    output_format: "raw".to_string(),
                    ..test_config()
                },
            );
            sink.open().await.expect("Sink should initialize");
            consume_two(&sink, 0).await.expect("Offsets 0 and 1 buffer");
            sink.consume(
                &events_topic(),
                partition_metadata(0),
                vec![raw_message(1), raw_message(2)],
            )
            .await
            .expect("Offsets 1 and 2 buffer");

            sink.close().await.expect("Close uploads the buffer");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1);
            assert_eq!(
                uploads[0].body,
                br#"{"value":0}{"value":1}{"value":1}{"value":2}"#
            );
        });
    }

    #[test]
    fn given_at_least_once_when_a_batch_starts_after_an_offset_gap_should_keep_the_buffer() {
        let runtime = tokio::runtime::Runtime::new().expect("Start test runtime");
        runtime.block_on(async {
            let server = MockServer::start().await;
            accept_uploads(&server).await;
            let sink = at_least_once_sink(&server, test_config()).await;
            consume_two(&sink, 0).await.expect("Offsets 0 and 1 buffer");
            sink.consume(
                &events_topic(),
                partition_metadata(0),
                vec![raw_message(10)],
            )
            .await
            .expect("Offset 10 buffers");

            sink.flush(
                &events_topic(),
                &[FlushPartition {
                    partition_id: 0,
                    offset: 10,
                }],
            )
            .await
            .expect("The flush uploads the file");

            let uploads = data_uploads(&server).await;
            assert_eq!(uploads.len(), 1, "{uploads:?}");
            assert!(
                uploads[0]
                    .url
                    .path()
                    .ends_with("/00000-00000000000000000000-00000000000000000010.bin"),
                "{}",
                uploads[0].url.path()
            );
            assert_eq!(uploads[0].body, br#"{"value":0}{"value":1}{"value":10}"#);
        });
    }
}
