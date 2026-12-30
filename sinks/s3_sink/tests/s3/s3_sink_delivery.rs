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

//! At-least-once delivery of the S3 sink. A redelivery may write a message again, so the tests
//! that expect one copy of each message only fail an upload before any upload succeeded.

use crate::fixtures::{
    DEFAULT_MAX_MESSAGES_PER_FILE, DEFERRED_FLUSH_MAX_MESSAGES, S3SinkAtLeastOnceFixture,
    S3SinkAtLeastOnceRotationFixture, S3SinkDeferredFlushFixture, S3SinkMockDeferredFlushFixture,
    S3SinkMockFixture, S3SinkMockRotationFixture, S3SinkOps, Upload,
};
use bytes::Bytes;
use iggy::prelude::{
    IggyClient, IggyMessage, Partitioning, StreamClient, StreamCreateOptions, TopicClient,
    TopicCreateOptions,
};
use iggy_common::{Consumer, ConsumerOffsetClient, Durability, Identifier, MessageClient};
use iggy_connector_sdk::api::{ConnectorRuntimeStats, ConnectorStatus};
use iggy_connector_testing::create_test_messages;
use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use reqwest::Client;
use std::ops::Range;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const API_KEY: &str = "test-api-key";
const S3_SINK_KEY: &str = "s3";
/// The group that the runtime names after the key of a sink without a configured one.
const SINK_CONSUMER_GROUP: &str = "iggy-connect-sink-s3";
const POLL_INTERVAL: Duration = Duration::from_millis(500);
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(60);
/// A start after a kill waits for the session of the killed runtime to end before its
/// partitions move to the new one.
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(120);
/// The uploads that the mock S3 API fails before it accepts one.
const FAILED_UPLOADS: usize = 2;

/// The file never rotates, so only the flush after the batch can have uploaded it.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_a_batch_is_delivered_should_upload_it_before_the_file_rotates(
    harness: &TestHarness,
    fixture: S3SinkAtLeastOnceFixture,
) {
    let client = root_client(harness).await;
    send(&client, json_messages(1, 5)).await;

    let files = wait_for_files(&fixture, 0..5, DELIVERY_TIMEOUT).await;

    assert_each_offset_once(&files, 0..5);
}

/// Rotation uploads the full files inside `consume` and the flush uploads what is left, so the
/// files follow one another without a gap or an overlap.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_a_batch_is_larger_than_a_file_should_upload_contiguous_files(
    harness: &TestHarness,
    fixture: S3SinkAtLeastOnceRotationFixture,
) {
    let count = 2 * DEFAULT_MAX_MESSAGES_PER_FILE + 2;
    let client = root_client(harness).await;
    send(&client, json_messages(1, count)).await;

    let files = wait_for_files(&fixture, 0..count as u64, DELIVERY_TIMEOUT).await;

    assert_each_offset_once(&files, 0..count as u64);
    assert!(
        files.len() >= 3,
        "{count} messages need two full files and one flushed remainder: {files:?}"
    );
    for file in &files {
        assert!(
            file.offsets.len() <= DEFAULT_MAX_MESSAGES_PER_FILE,
            "a file should not grow past its rotation size: {file:?}"
        );
    }
}

/// The sink accepted the messages and uploaded nothing, so the runtime stored no offset
/// before it was killed. The restart hands them over again, and the flush that the next
/// message triggers uploads all of them.
#[iggy_harness(
    server(
        heartbeat.interval = "8s",
        consumer_group.heartbeat_interval = "1s",
        connectors_runtime(config_path = "tests/s3/sink.toml")
    ),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_the_runtime_is_killed_with_buffered_messages_should_upload_them_after_the_restart(
    harness: &mut TestHarness,
    fixture: S3SinkDeferredFlushFixture,
) {
    let buffered = DEFERRED_FLUSH_MAX_MESSAGES - 1;
    let total = DEFERRED_FLUSH_MAX_MESSAGES as u64;
    let client = root_client(harness).await;
    send(&client, json_messages(1, buffered)).await;
    wait_for_processed(harness, buffered as u64).await;
    assert_bucket_is_empty(&fixture).await;
    assert_eq!(
        stored_offset(&client, 0).await,
        None,
        "messages that were only buffered should store no offset"
    );

    restart_killed_runtime(harness).await;
    send(&client, json_messages(buffered as u128 + 1, 1)).await;

    let files = wait_for_files(&fixture, 0..total, RECOVERY_TIMEOUT).await;
    wait_for_stored_offset(&client, 0, total - 1, RECOVERY_TIMEOUT).await;

    assert_each_offset_once(&files, 0..total);
    assert_eq!(
        files.len(),
        1,
        "nothing was uploaded before the kill, so one flush holds every message: {files:?}"
    );
}

/// A stop flushes what the sink buffered and stores its offsets, so the sink that starts
/// next continues after it and writes none of it again.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_the_sink_restarts_with_buffered_messages_should_upload_them_once(
    harness: &TestHarness,
    fixture: S3SinkDeferredFlushFixture,
) {
    let buffered = DEFERRED_FLUSH_MAX_MESSAGES - 1;
    let total = (buffered + DEFERRED_FLUSH_MAX_MESSAGES) as u64;
    let client = root_client(harness).await;
    send(&client, json_messages(1, buffered)).await;
    wait_for_processed(harness, buffered as u64).await;
    assert_bucket_is_empty(&fixture).await;
    assert_eq!(
        stored_offset(&client, 0).await,
        None,
        "messages that were only buffered should store no offset"
    );

    restart_sink(harness).await;
    let flushed = wait_for_files(&fixture, 0..buffered as u64, DELIVERY_TIMEOUT).await;
    assert_eq!(
        flushed.len(),
        1,
        "the stop should flush the buffered messages into one file: {flushed:?}"
    );
    wait_for_stored_offset(&client, 0, buffered as u64 - 1, DELIVERY_TIMEOUT).await;

    send(
        &client,
        json_messages(buffered as u128 + 1, DEFERRED_FLUSH_MAX_MESSAGES),
    )
    .await;
    let files = wait_for_files(&fixture, 0..total, DELIVERY_TIMEOUT).await;
    wait_for_stored_offset(&client, 0, total - 1, DELIVERY_TIMEOUT).await;

    assert_each_offset_once(&files, 0..total);
    assert_eq!(
        files.len(),
        2,
        "the restarted sink should only upload the new messages: {files:?}"
    );
}

/// The sink makes one attempt per upload, so the runtime hands the batch over again after
/// each failure. No upload succeeded before the failures, so one copy of each message lands.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_uploads_fail_should_deliver_the_batch_again_without_a_loss_marker(
    harness: &TestHarness,
    fixture: S3SinkMockFixture,
) {
    fixture.fail_uploads(503, FAILED_UPLOADS as u64).await;
    fixture.accept_uploads().await;
    let client = root_client(harness).await;
    send(&client, json_messages(1, 5)).await;

    let uploads = wait_for_uploads(&fixture, FAILED_UPLOADS, 0..5, DELIVERY_TIMEOUT).await;

    assert!(
        uploads.iter().all(|upload| !upload.key.contains(".lost")),
        "a failed upload is delivered again, so nothing is lost: {:?}",
        keys(&uploads)
    );
    let accepted: Vec<File> = uploads[FAILED_UPLOADS..].iter().map(File::from).collect();
    assert_each_offset_once(&accepted, 0..5);
    for upload in &uploads[..FAILED_UPLOADS] {
        assert_no_repeated_offset(&File::from(upload));
    }
}

/// A refused upload is a permanent failure: the runtime stops the delivery and stores no
/// offset, so the restart delivers the messages once the bucket accepts them.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_the_bucket_refuses_uploads_should_stop_and_deliver_after_a_restart(
    harness: &TestHarness,
    fixture: S3SinkMockFixture,
) {
    fixture.fail_uploads(403, u64::MAX).await;
    let client = root_client(harness).await;
    send(&client, json_messages(1, 5)).await;

    wait_for_status(harness, ConnectorStatus::Error).await;
    let refused = fixture.uploads().await;
    assert_eq!(
        refused.len(),
        1,
        "a refused upload should not be retried: {:?}",
        keys(&refused)
    );
    assert_eq!(
        stored_offset(&client, 0).await,
        None,
        "a refused upload should store no offset"
    );

    fixture.reset().await;
    fixture.accept_uploads().await;
    restart_sink(harness).await;

    let uploads = wait_for_uploads(&fixture, 0, 0..5, DELIVERY_TIMEOUT).await;
    wait_for_stored_offset(&client, 0, 4, DELIVERY_TIMEOUT).await;
    let accepted: Vec<File> = uploads.iter().map(File::from).collect();
    assert_each_offset_once(&accepted, 0..5);
}

/// A redirect is not followed. The `GET` that a 303 leads to answers 200, which would read
/// as a written object, so the delivery stops and stores no offset.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_an_upload_is_redirected_should_stop_and_store_no_offset(
    harness: &TestHarness,
    fixture: S3SinkMockFixture,
) {
    fixture.redirect_uploads(303).await;
    let client = root_client(harness).await;
    send(&client, json_messages(1, 5)).await;

    wait_for_status(harness, ConnectorStatus::Error).await;
    assert_eq!(
        fixture.followed_redirects().await,
        0,
        "a redirected upload should not be followed"
    );
    let redirected = fixture.uploads().await;
    assert_eq!(
        redirected.len(),
        1,
        "a redirected upload should not be retried: {:?}",
        keys(&redirected)
    );
    assert_eq!(
        stored_offset(&client, 0).await,
        None,
        "a redirected upload should store no offset"
    );
}

/// One flush lists both partitions and the upload of partition 1 fails, so the flush proves
/// neither of them: no offset is stored and both are read again. Partition 0 then flushes
/// alone, which writes its file again under the same key and stores its offset. Partition 1
/// stores nothing until the bucket accepts its file.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = two_partition_stream
)]
async fn given_at_least_once_when_the_upload_of_one_of_two_partitions_fails_should_replay_both_and_store_only_the_uploaded_one(
    harness: &TestHarness,
    fixture: S3SinkMockDeferredFlushFixture,
) {
    let uploaded_count = DEFERRED_FLUSH_MAX_MESSAGES - 1;
    let failing_count = DEFERRED_FLUSH_MAX_MESSAGES;
    let uploaded = uploaded_count as u64;
    let failing = failing_count as u64;
    fixture.fail_partition_uploads(1, 503).await;
    fixture.accept_uploads().await;
    let client = root_client(harness).await;
    send_to(&client, 0, json_messages(1, uploaded_count)).await;
    wait_for_processed(harness, uploaded).await;
    assert!(
        fixture.uploads().await.is_empty(),
        "partition 0 should only be buffered until partition 1 fills up"
    );
    send_to(&client, 1, json_messages(101, failing_count)).await;

    wait_for_stored_offset(&client, 0, uploaded - 1, DELIVERY_TIMEOUT).await;
    assert_eq!(
        stored_offset(&client, 1).await,
        None,
        "partition 1 should store no offset while its upload fails"
    );
    let failed = fixture.uploads().await;
    assert!(
        failed.iter().all(|upload| !upload.key.contains(".lost")),
        "a failed upload is delivered again, so nothing is lost: {:?}",
        keys(&failed)
    );
    let files: Vec<File> = failed.iter().map(File::from).collect();
    let of_partition_0: Vec<&File> = files.iter().filter(|file| file.partition == 0).collect();
    assert_eq!(
        of_partition_0.len(),
        2,
        "partition 0 should be uploaded by the failed flush and once more by its replay: {:?}",
        keys(&failed)
    );
    assert_eq!(
        of_partition_0[0].key, of_partition_0[1].key,
        "the replay should replace the object of the first upload"
    );
    for file in &files {
        let expected = if file.partition == 0 {
            uploaded
        } else {
            failing
        };
        assert_eq!(
            file.offsets,
            (0..expected).collect::<Vec<u64>>(),
            "every attempt should hold the whole partition: {}",
            file.key
        );
    }

    fixture.accept_partition_uploads();
    wait_for_stored_offset(&client, 1, failing - 1, DELIVERY_TIMEOUT).await;

    let uploads = fixture.uploads().await;
    let recovered: Vec<File> = uploads[failed.len()..].iter().map(File::from).collect();
    assert!(
        recovered.iter().all(|file| file.partition == 1),
        "only partition 1 should be uploaded once partition 0 stored its offset: {:?}",
        keys(&uploads)
    );
    let accepted = recovered.last().expect("partition 1 should be uploaded");
    assert_eq!(accepted.offsets, (0..failing).collect::<Vec<u64>>());
    assert_eq!(
        stored_offset(&client, 0).await,
        Some(uploaded - 1),
        "the recovery of partition 1 should not move the offset of partition 0"
    );
}

/// The first batch is only buffered, and the second one fills the file, whose rotation upload
/// fails inside `consume`. The sink has emptied its buffer by then, so nothing is lost only
/// because the runtime reads the partition again from the first unflushed message.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/s3/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_a_rotation_upload_fails_should_deliver_the_buffered_batch_again(
    harness: &TestHarness,
    fixture: S3SinkMockRotationFixture,
) {
    let batch = DEFERRED_FLUSH_MAX_MESSAGES / 2;
    let total = DEFERRED_FLUSH_MAX_MESSAGES as u64;
    fixture.fail_uploads(503, 1).await;
    fixture.accept_uploads().await;
    let client = root_client(harness).await;
    send(&client, json_messages(1, batch)).await;
    wait_for_processed(harness, batch as u64).await;
    assert!(
        fixture.uploads().await.is_empty(),
        "the first batch should only be buffered"
    );
    send(&client, json_messages(batch as u128 + 1, batch)).await;

    let uploads = wait_for_uploads(&fixture, 1, 0..total, DELIVERY_TIMEOUT).await;
    wait_for_stored_offset(&client, 0, total - 1, DELIVERY_TIMEOUT).await;

    let failed = File::from(&uploads[0]);
    assert_eq!(
        failed.first, 0,
        "the failed rotation should hold the buffered first batch: {failed:?}"
    );
    let accepted: Vec<File> = uploads[1..].iter().map(File::from).collect();
    assert_each_offset_once(&accepted, 0..total);
}

/// The bucket received the file and the runtime was killed before the answer arrived, so no
/// offset was stored. The restart uploads the same file under the same key: a duplicate that
/// replaces the object, and no message is missing.
#[iggy_harness(
    server(
        heartbeat.interval = "8s",
        consumer_group.heartbeat_interval = "1s",
        connectors_runtime(config_path = "tests/s3/sink.toml")
    ),
    seed = seeds::connector_stream
)]
async fn given_at_least_once_when_the_runtime_is_killed_before_an_upload_is_answered_should_upload_the_file_again(
    harness: &mut TestHarness,
    fixture: S3SinkMockFixture,
) {
    fixture.hold_uploads().await;
    let client = root_client(harness).await;
    send(&client, json_messages(1, 5)).await;
    let held = wait_for_uploads(&fixture, 0, 0..5, DELIVERY_TIMEOUT).await;
    assert_eq!(
        stored_offset(&client, 0).await,
        None,
        "an upload without an answer should store no offset"
    );

    harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connector runtime should be available")
        .kill()
        .expect("the runtime should be killed");
    fixture.reset().await;
    fixture.accept_uploads().await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("the runtime should start again");

    wait_for_stored_offset(&client, 0, 4, RECOVERY_TIMEOUT).await;
    let uploads = fixture.uploads().await;
    assert_eq!(
        keys(&uploads),
        keys(&held),
        "the restart should upload the file of the unanswered upload again"
    );
    assert_eq!(uploads[0].body, held[0].body);
    assert_each_offset_once(&[File::from(&uploads[0])], 0..5);
}

/// An uploaded file: the offsets its key names and the offsets of its records, in order.
#[derive(Debug)]
struct File {
    key: String,
    partition: u32,
    first: u64,
    last: u64,
    offsets: Vec<u64>,
}

impl File {
    fn new(key: &str, body: &[u8]) -> Self {
        let name = key.rsplit('/').next().expect("a key has a file name");
        let stem = name.split('.').next().expect("a file name has a stem");
        let mut parts = stem.split('-').map(|part| {
            part.parse::<u64>()
                .expect("a file name holds its partition, first offset and last offset")
        });
        let partition = parts.next().expect("a file name holds its partition");
        let partition = u32::try_from(partition).expect("a partition ID fits 32 bits");
        let first = parts.next().expect("a file name holds its first offset");
        let last = parts.next().expect("a file name holds its last offset");
        let content = std::str::from_utf8(body).expect("a file should be UTF-8");
        let offsets = content
            .lines()
            .map(|line| {
                let record: serde_json::Value =
                    serde_json::from_str(line).expect("each line should be a JSON record");
                record["offset"]
                    .as_u64()
                    .expect("each record should carry its offset")
            })
            .collect();
        Self {
            key: key.to_string(),
            partition,
            first,
            last,
            offsets,
        }
    }
}

impl From<&Upload> for File {
    fn from(upload: &Upload) -> Self {
        Self::new(&upload.key, &upload.body)
    }
}

/// Every offset of `expected` is in exactly one file, each file holds the range its key
/// names, and the files follow one another.
fn assert_each_offset_once(files: &[File], expected: Range<u64>) {
    let mut next = expected.start;
    let mut files: Vec<&File> = files.iter().collect();
    files.sort_by_key(|file| file.first);
    for file in files {
        assert_no_repeated_offset(file);
        assert_eq!(
            file.first, next,
            "a file should start where the one before it ended: {file:?}"
        );
        next = file.last + 1;
    }
    assert_eq!(
        next, expected.end,
        "the files should end at the last message"
    );
}

/// The records of a file are the offsets from the first to the last one its key names.
fn assert_no_repeated_offset(file: &File) {
    let named: Vec<u64> = (file.first..=file.last).collect();
    assert_eq!(
        file.offsets, named,
        "a file should hold each offset of its key once, in order: {}",
        file.key
    );
}

fn keys(uploads: &[Upload]) -> Vec<&str> {
    uploads.iter().map(|upload| upload.key.as_str()).collect()
}

async fn root_client(harness: &TestHarness) -> IggyClient {
    harness
        .root_client()
        .await
        .expect("root client should connect")
}

async fn send(client: &IggyClient, messages: Vec<IggyMessage>) {
    send_to(client, 0, messages).await;
}

async fn send_to(client: &IggyClient, partition_id: u32, mut messages: Vec<IggyMessage>) {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(partition_id),
            &mut messages,
        )
        .await
        .expect("the messages should be sent");
}

/// The stream of `seeds::connector_stream`, with two partitions in its topic.
async fn two_partition_stream(client: &IggyClient) -> Result<(), seeds::SeedError> {
    let stream_id: Identifier = seeds::names::STREAM.try_into()?;
    client
        .create_stream(seeds::names::STREAM, &StreamCreateOptions::default())
        .await?;
    client
        .create_topic(
            &stream_id,
            seeds::names::TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(2),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;
    Ok(())
}

/// The offset that the server holds for the sink's consumer group, which is where a new
/// runtime resumes.
async fn stored_offset(client: &IggyClient, partition_id: u32) -> Option<u64> {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    let group = Consumer::group(Identifier::named(SINK_CONSUMER_GROUP).expect("valid group name"));
    client
        .get_consumer_offset(&group, &stream_id, &topic_id, Some(partition_id))
        .await
        .expect("the consumer offset should be readable")
        .map(|info| info.stored_offset)
}

/// Waits until the stored offset of `partition_id` is exactly `expected`.
async fn wait_for_stored_offset(
    client: &IggyClient,
    partition_id: u32,
    expected: u64,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        let stored = stored_offset(client, partition_id).await;
        if stored == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the stored offset of partition {partition_id} is {stored:?}, expected {expected}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn restart_killed_runtime(harness: &mut TestHarness) {
    harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connector runtime should be available")
        .kill()
        .expect("the runtime should be killed");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("the runtime should start again");
}

fn json_messages(first_id: u128, count: usize) -> Vec<IggyMessage> {
    create_test_messages(count)
        .iter()
        .zip(first_id..)
        .map(|(row, id)| {
            let payload = serde_json::to_vec(row).expect("the row should serialize");
            IggyMessage::builder()
                .id(id)
                .payload(Bytes::from(payload))
                .build()
                .expect("the message should build")
        })
        .collect()
}

fn api_url(harness: &TestHarness) -> String {
    harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url()
}

async fn sink_stats(harness: &TestHarness) -> (ConnectorStatus, u64) {
    let stats: ConnectorRuntimeStats = Client::new()
        .get(format!("{}/stats", api_url(harness)))
        .header("api-key", API_KEY)
        .send()
        .await
        .expect("stats request should complete")
        .error_for_status()
        .expect("stats endpoint should succeed")
        .json()
        .await
        .expect("stats response should decode");
    let sink = stats
        .connectors
        .into_iter()
        .find(|connector| connector.key == S3_SINK_KEY)
        .expect("the S3 sink should be reported");
    (sink.status, sink.messages_processed.unwrap_or_default())
}

/// Waits until the sink accepted `count` messages.
async fn wait_for_processed(harness: &TestHarness, count: u64) {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    loop {
        let (_, processed) = sink_stats(harness).await;
        if processed >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the sink accepted {processed} of {count} messages"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_status(harness: &TestHarness, expected: ConnectorStatus) {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    loop {
        let (status, _) = sink_stats(harness).await;
        if status == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the sink is {status:?}, expected {expected:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn restart_sink(harness: &TestHarness) {
    let response = Client::new()
        .post(format!("{}/sinks/{S3_SINK_KEY}/restart", api_url(harness)))
        .header("api-key", API_KEY)
        .send()
        .await
        .expect("restart request should complete");
    assert!(
        response.status().is_success(),
        "the sink should restart: {}",
        response.status()
    );
}

async fn assert_bucket_is_empty(fixture: &impl S3SinkOps) {
    let keys = fixture.list_objects("").await.expect("list objects");
    assert!(
        keys.is_empty(),
        "the messages should only be buffered so far: {keys:?}"
    );
}

async fn files(fixture: &impl S3SinkOps) -> Vec<File> {
    let prefix = format!("{}/", seeds::names::STREAM);
    let mut files = Vec::new();
    for key in fixture.list_objects(&prefix).await.expect("list objects") {
        let body = fixture.get_object(&key).await.expect("get object");
        files.push(File::new(&key, &body));
    }
    files
}

fn holds_every_offset(files: &[File], expected: &Range<u64>) -> bool {
    expected
        .clone()
        .all(|offset| files.iter().any(|file| file.offsets.contains(&offset)))
}

/// Waits until the files of the bucket hold a record for every offset of `expected`.
async fn wait_for_files(
    fixture: &impl S3SinkOps,
    expected: Range<u64>,
    timeout: Duration,
) -> Vec<File> {
    let deadline = Instant::now() + timeout;
    loop {
        let files = files(fixture).await;
        if holds_every_offset(&files, &expected) {
            return files;
        }
        assert!(
            Instant::now() < deadline,
            "the bucket should hold offsets {expected:?}: {files:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Waits until the uploads after the first `failed` ones hold a record for every offset of
/// `expected`, and returns every upload.
async fn wait_for_uploads(
    fixture: &S3SinkMockFixture,
    failed: usize,
    expected: Range<u64>,
    timeout: Duration,
) -> Vec<Upload> {
    let deadline = Instant::now() + timeout;
    loop {
        let uploads = fixture.uploads().await;
        let accepted: Vec<File> = uploads.iter().skip(failed).map(File::from).collect();
        if holds_every_offset(&accepted, &expected) {
            return uploads;
        }
        assert!(
            Instant::now() < deadline,
            "the accepted uploads should hold offsets {expected:?}: {:?}",
            keys(&uploads)
        );
        sleep(POLL_INTERVAL).await;
    }
}
