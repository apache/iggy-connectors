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

use crate::fixtures::{
    BACKLOG_ENTRY_COUNT, RedisSourceBacklogFixture, RedisSourceFixture,
    RedisSourceWrongKeyTypeFixture, STREAM_NAME,
};
use crate::{POLL_INTERVAL, POLL_TIMEOUT, QUIET_WINDOW};
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{
    CommitPolicy, Consumer, HeaderKey, Identifier, IggyMessage, MessageClient, PollOptions,
    PollingStrategy,
};
use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use reqwest::Client;
use serde_json::Value;
use tokio::time::{sleep, timeout};

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn stream_entries_source_produces_json_messages_with_headers(
    harness: &TestHarness,
    fixture: RedisSourceFixture,
) {
    wait_for_source_status(harness, "running").await;
    let first_id = fixture
        .add_entry(&[("item", b"book"), ("qty", b"1")])
        .await
        .expect("XADD should succeed");
    let second_id = fixture
        .add_entry(&[("item", b"pen"), ("qty", b"3")])
        .await
        .expect("XADD should succeed");

    let messages = poll_messages(harness, "redis_json_consumer", 2).await;

    assert_eq!(messages.len(), 2);
    assert_eq!(payload_fields(&messages[0])["item"], "book");
    // A string, not the number 1: values are never typed by guessing.
    assert_eq!(payload_fields(&messages[0])["qty"], "1");
    assert_eq!(payload_fields(&messages[1])["item"], "pen");
    assert_eq!(header_text(&messages[0], "redis.stream"), STREAM_NAME);
    assert_eq!(header_text(&messages[0], "redis.entry_id"), first_id);
    assert_eq!(header_text(&messages[1], "redis.entry_id"), second_id);
    assert_eq!(messages[0].header.id, expected_message_id(&first_id));
    assert_eq!(messages[1].header.id, expected_message_id(&second_id));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn backlog_source_reads_every_entry_once_in_order(
    harness: &TestHarness,
    fixture: RedisSourceBacklogFixture,
) {
    // The backlog is three times batch_size, so it arrives over several pages.
    let messages = poll_messages(harness, "redis_backlog_consumer", BACKLOG_ENTRY_COUNT).await;
    assert_no_more_messages(harness, "redis_backlog_consumer").await;

    let entry_ids: Vec<String> = messages
        .iter()
        .map(|message| header_text(message, "redis.entry_id"))
        .collect();
    assert_eq!(entry_ids, fixture.entry_ids);
    for (index, message) in messages.iter().enumerate() {
        assert_eq!(payload_fields(message)["index"], index.to_string());
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn invalid_utf8_entry_source_skips_it_and_keeps_reading(
    harness: &TestHarness,
    fixture: RedisSourceFixture,
) {
    wait_for_source_status(harness, "running").await;
    fixture
        .add_entry(&[("item", b"before")])
        .await
        .expect("XADD should succeed");
    fixture
        .add_entry(&[("blob", &[0xff, 0xfe])])
        .await
        .expect("XADD should succeed");
    fixture
        .add_entry(&[("item", b"after")])
        .await
        .expect("XADD should succeed");

    let messages = poll_messages(harness, "redis_utf8_consumer", 2).await;
    assert_eq!(payload_fields(&messages[0])["item"], "before");
    assert_eq!(payload_fields(&messages[1])["item"], "after");

    // The skipped entry must not block the stream.
    fixture
        .add_entry(&[("item", b"later")])
        .await
        .expect("XADD should succeed");
    let messages = poll_messages(harness, "redis_utf8_consumer", 1).await;
    assert_eq!(payload_fields(&messages[0])["item"], "later");
    assert_no_more_messages(harness, "redis_utf8_consumer").await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn state_persists_across_connector_restart(
    harness: &mut TestHarness,
    fixture: RedisSourceFixture,
) {
    wait_for_source_status(harness, "running").await;
    for item in ["first-1", "first-2", "first-3"] {
        fixture
            .add_entry(&[("item", item.as_bytes())])
            .await
            .expect("XADD should succeed");
    }
    let before = poll_messages(harness, "redis_restart_consumer", 3).await;
    assert_eq!(before.len(), 3);

    harness
        .server_mut()
        .stop_dependents()
        .expect("Failed to stop connectors");
    for item in ["second-1", "second-2", "second-3"] {
        fixture
            .add_entry(&[("item", item.as_bytes())])
            .await
            .expect("XADD should succeed");
    }
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("Failed to restart connectors");

    // Only the entries added while the connector was down: the first three
    // would come back if the saved position were lost.
    let after = poll_messages(harness, "redis_restart_consumer", 3).await;
    let items: Vec<String> = after
        .iter()
        .map(|message| {
            payload_fields(message)["item"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(items, ["second-1", "second-2", "second-3"]);
    assert_no_more_messages(harness, "redis_restart_consumer").await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn wrong_key_type_source_fails_initialization(
    harness: &TestHarness,
    _fixture: RedisSourceWrongKeyTypeFixture,
) {
    wait_for_source_status(harness, "error").await;
    assert_no_more_messages(harness, "redis_wrong_type_consumer").await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn recreated_stream_with_lower_ids_source_refuses_to_start(
    harness: &mut TestHarness,
    fixture: RedisSourceFixture,
) {
    wait_for_source_status(harness, "running").await;
    fixture
        .add_entry_with_id("2000-0", &[("item", b"old")])
        .await
        .expect("XADD should succeed");
    let before = poll_messages(harness, "redis_recreated_consumer", 1).await;
    assert_eq!(before.len(), 1);

    harness
        .server_mut()
        .stop_dependents()
        .expect("Failed to stop connectors");
    fixture.delete_stream().await.expect("DEL should succeed");
    fixture
        .add_entry_with_id("5-0", &[("item", b"new")])
        .await
        .expect("XADD should succeed");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("Failed to restart connectors");

    wait_for_source_status(harness, "error").await;
    assert_no_more_messages(harness, "redis_recreated_consumer").await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/redis/source.toml")),
    seed = seeds::connector_stream
)]
async fn deleted_stream_source_refuses_to_start(
    harness: &mut TestHarness,
    fixture: RedisSourceFixture,
) {
    wait_for_source_status(harness, "running").await;
    fixture
        .add_entry(&[("item", b"old")])
        .await
        .expect("XADD should succeed");
    let before = poll_messages(harness, "redis_deleted_consumer", 1).await;
    assert_eq!(before.len(), 1);

    harness
        .server_mut()
        .stop_dependents()
        .expect("Failed to stop connectors");
    fixture.delete_stream().await.expect("DEL should succeed");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("Failed to restart connectors");

    wait_for_source_status(harness, "error").await;
}

// Polls until `count` messages have arrived, committing as it reads.
async fn poll_messages(harness: &TestHarness, consumer: &str, count: usize) -> Vec<IggyMessage> {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer = Consumer::new(Identifier::named(consumer).unwrap());

    let mut received = Vec::with_capacity(count);
    timeout(POLL_TIMEOUT, async {
        while received.len() < count {
            if let Ok(polled) = client
                .poll_messages(
                    &stream_id,
                    &topic_id,
                    DEFAULT_PARTITION_ID,
                    &consumer,
                    &PollingStrategy::next(),
                    PollOptions {
                        count: 10,
                        commit: CommitPolicy::OnRead,
                        ..PollOptions::default()
                    },
                )
                .await
            {
                received.extend(polled.messages);
            }
            if received.len() < count {
                sleep(POLL_INTERVAL).await;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected {count} messages, got {}", received.len()));
    received
}

async fn assert_no_more_messages(harness: &TestHarness, consumer: &str) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer = Consumer::new(Identifier::named(consumer).unwrap());

    let mut successful_polls = 0;
    let mut last_error = None;
    let deadline = tokio::time::Instant::now() + QUIET_WINDOW;
    while tokio::time::Instant::now() < deadline {
        let polled = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await;
        match polled {
            Ok(polled) => {
                successful_polls += 1;
                assert!(
                    polled.messages.is_empty(),
                    "unexpected messages: {:?}",
                    polled
                        .messages
                        .iter()
                        .map(|message| String::from_utf8_lossy(&message.payload).to_string())
                        .collect::<Vec<_>>()
                );
            }
            Err(error) => last_error = Some(error),
        }
        sleep(POLL_INTERVAL).await;
    }

    // Every poll failing would otherwise pass as "no messages".
    assert!(
        successful_polls > 0,
        "topic could not be read during the quiet window, last error: {last_error:?}"
    );
}

async fn wait_for_source_status(harness: &TestHarness, expected_status: &str) -> Value {
    let runtime = harness
        .connectors_runtime()
        .expect("connectors runtime should be configured");
    let http = Client::new();
    let api_url = runtime.http_url();

    timeout(POLL_TIMEOUT, async {
        loop {
            if let Ok(response) = http.get(format!("{api_url}/sources/redis")).send().await
                && let Ok(source) = response.json::<Value>().await
                && source.get("status").and_then(Value::as_str) == Some(expected_status)
            {
                return source;
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Redis source should reach status {expected_status}"))
}

fn payload_fields(message: &IggyMessage) -> serde_json::Map<String, Value> {
    serde_json::from_slice(&message.payload).expect("payload should be a JSON object")
}

fn header_text(message: &IggyMessage, key: &str) -> String {
    let headers = message
        .user_headers_map()
        .expect("headers should deserialize")
        .expect("message should have headers");
    let key = HeaderKey::try_from(key).expect("valid header key");
    headers
        .get(&key)
        .expect("header should be present")
        .as_str()
        .expect("header should be a string")
        .to_string()
}

// The plugin's mapping, written out again so the test does not trust it.
fn expected_message_id(entry_id: &str) -> u128 {
    let (milliseconds, sequence) = entry_id
        .split_once('-')
        .expect("XADD returns <milliseconds>-<sequence>");
    let milliseconds: u128 = milliseconds.parse().expect("milliseconds are a number");
    let sequence: u128 = sequence.parse().expect("sequence is a number");
    (milliseconds << 64) | sequence
}
