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

//! Keyed source partitioning: a source with `partition_key_header` sends each key to the partition
//! that a messages-key send of the SDK picks, also after the partition count changes.

use iggy::prelude::{IggyClient, PartitionClient, TopicClient};
use iggy_common::{
    Consumer, Durability, HeaderKey, Identifier, IggyMessage, MessageClient, Partitioning,
    PollOptions, PollingStrategy, TopicCreateOptions,
};
use iggy_connector_sdk::api::{ConnectorStatus, SourceInfoResponse};
use integration::harness::seeds;
use integration::iggy_harness;
use reqwest::Client;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};
use tokio::time::sleep;

const KEYED_TOPIC: &str = "keyed_topic";
const RESIZE_TOPIC: &str = "resize_topic";
const RESIZE_SOURCE: &str = "random_keyed_resize";
const PARTITIONS: u32 = 3;
const KEYS: usize = 12;
const MESSAGES: usize = 120;
const WAIT_DEADLINE: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How many messages after a partition count change the test checks, enough for many batches.
const RESIZE_WINDOW: usize = 500;

/// The seeded stream with `keyed_topic` of [`PARTITIONS`] partitions.
async fn keyed_topic(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seeds::connector_stream(client).await?;
    create_topic(client, KEYED_TOPIC, PARTITIONS).await
}

/// The seeded stream with `resize_topic` of [`PARTITIONS`] partitions.
async fn resize_topic(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seeds::connector_stream(client).await?;
    create_topic(client, RESIZE_TOPIC, PARTITIONS).await
}

async fn create_topic(
    client: &IggyClient,
    topic: &str,
    partitions: u32,
) -> Result<(), seeds::SeedError> {
    let stream: Identifier = seeds::names::STREAM.try_into()?;
    client
        .create_topic(
            &stream,
            topic,
            &TopicCreateOptions {
                partitions_count: Some(partitions),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;
    Ok(())
}

/// The `host` header value of every message in each of the `partitions` partitions of `topic`,
/// in offset order.
async fn keys_by_partition(
    client: &IggyClient,
    topic: &str,
    partitions: u32,
) -> BTreeMap<u32, Vec<String>> {
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream name");
    let topic: Identifier = topic.try_into().expect("topic name");
    let host = HeaderKey::try_from("host").expect("header key");
    let mut keys = BTreeMap::new();
    for partition in 0..partitions {
        let mut values = Vec::new();
        loop {
            let polled = client
                .poll_messages(
                    &stream,
                    &topic,
                    partition,
                    &Consumer::default(),
                    &PollingStrategy::offset(values.len() as u64),
                    PollOptions {
                        count: 1000,
                        ..PollOptions::default()
                    },
                )
                .await
                .expect("poll the keyed topic");
            if polled.messages.is_empty() {
                break;
            }
            for message in &polled.messages {
                let value = message
                    .get_user_header(&host)
                    .expect("headers decode")
                    .expect("every message carries the host header");
                values.push(
                    String::from_utf8(value.as_bytes().to_vec()).expect("utf-8 header value"),
                );
            }
        }
        keys.insert(partition, values);
    }
    keys
}

/// The keys that the random source of these tests cycles through.
fn source_keys() -> BTreeSet<String> {
    (0..KEYS).map(|key| format!("key-{key}")).collect()
}

/// The partition of each key of the source on a topic with `partitions` partitions, where a
/// messages-key send through the SDK client lands. It sends to a topic of its own.
async fn sdk_partitions(client: &IggyClient, partitions: u32) -> BTreeMap<String, u32> {
    let probe = format!("probe_topic_{partitions}");
    create_topic(client, &probe, partitions)
        .await
        .expect("create the probe topic");
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream name");
    let topic: Identifier = probe.as_str().try_into().expect("topic name");
    let host = HeaderKey::try_from("host").expect("header key");
    for key in source_keys() {
        let mut messages = vec![
            IggyMessage::builder()
                .payload("probe".into())
                .user_headers(BTreeMap::from([(
                    host.clone(),
                    key.as_str().try_into().expect("header value"),
                )]))
                .build()
                .expect("probe message"),
        ];
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::messages_key_str(&key).expect("messages key"),
                &mut messages,
            )
            .await
            .expect("probe send");
    }
    keys_by_partition(client, &probe, partitions)
        .await
        .into_iter()
        .flat_map(|(partition, keys)| keys.into_iter().map(move |key| (key, partition)))
        .collect()
}

/// Waits until each of the first `PARTITIONS` partitions of `resize_topic` holds messages, so
/// the runtime has placed keys by that count.
async fn wait_for_every_partition(client: &IggyClient) {
    let deadline = Instant::now() + WAIT_DEADLINE;
    while keys_by_partition(client, RESIZE_TOPIC, PARTITIONS)
        .await
        .values()
        .any(Vec::is_empty)
    {
        assert!(
            Instant::now() < deadline,
            "the source never filled every partition"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Checks that the next [`RESIZE_WINDOW`] messages of `resize_topic` are placed as in `expected`,
/// the placement for the current count of `partitions`.
async fn assert_next_messages_placed(
    client: &IggyClient,
    partitions: u32,
    expected: &BTreeMap<String, u32>,
) {
    let settled: BTreeMap<u32, usize> = keys_by_partition(client, RESIZE_TOPIC, partitions)
        .await
        .into_iter()
        .map(|(partition, keys)| (partition, keys.len()))
        .collect();
    let deadline = Instant::now() + WAIT_DEADLINE;
    let window = loop {
        let window: BTreeMap<u32, Vec<String>> =
            keys_by_partition(client, RESIZE_TOPIC, partitions)
                .await
                .into_iter()
                .map(|(partition, keys)| (partition, keys[settled[&partition]..].to_vec()))
                .collect();
        let stored: usize = window.values().map(Vec::len).sum();
        if stored >= RESIZE_WINDOW {
            break window;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {RESIZE_WINDOW} messages after the change, got {stored}"
        );
        sleep(POLL_INTERVAL).await;
    };

    let keys: BTreeSet<String> = window.values().flatten().cloned().collect();
    assert_eq!(keys, source_keys());
    for (partition, keys) in &window {
        let misplaced: BTreeSet<&String> = keys
            .iter()
            .filter(|key| expected[*key] != *partition)
            .collect();
        assert!(
            misplaced.is_empty(),
            "partition {partition} got keys of other partitions after the change: {misplaced:?}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/source_partition_key.toml")),
    seed = keyed_topic
)]
async fn given_partition_key_header_when_sourcing_should_send_each_key_to_its_sdk_partition(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.expect("root client");
    let deadline = Instant::now() + WAIT_DEADLINE;
    let by_partition = loop {
        let by_partition = keys_by_partition(&client, KEYED_TOPIC, PARTITIONS).await;
        let stored: usize = by_partition.values().map(Vec::len).sum();
        if stored >= MESSAGES {
            break by_partition;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {MESSAGES} messages, the topic holds {stored}"
        );
        sleep(POLL_INTERVAL).await;
    };

    let mut partitions_of_key = BTreeMap::<String, BTreeSet<u32>>::new();
    for (partition, keys) in &by_partition {
        for key in keys {
            partitions_of_key
                .entry(key.clone())
                .or_default()
                .insert(*partition);
        }
    }
    assert_eq!(partitions_of_key.len(), KEYS, "{partitions_of_key:?}");
    for (key, partitions) in &partitions_of_key {
        assert_eq!(partitions.len(), 1, "key {key} landed in {partitions:?}");
    }
    let used: BTreeSet<u32> = partitions_of_key.values().flatten().copied().collect();
    assert!(used.len() > 1, "all keys landed in {used:?}");

    let routed: BTreeMap<String, u32> = partitions_of_key
        .into_iter()
        .map(|(key, partitions)| {
            (
                key,
                partitions
                    .into_iter()
                    .next()
                    .expect("one partition per key"),
            )
        })
        .collect();
    assert_eq!(
        routed,
        sdk_partitions(&client, PARTITIONS).await,
        "the runtime and the SDK place keys differently"
    );

    let api = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .http_url();
    let metrics = reqwest::get(format!("{api}/metrics"))
        .await
        .expect("metrics request")
        .text()
        .await
        .expect("metrics response");
    let without_key = metrics
        .lines()
        .find(|line| line.starts_with("iggy_connector_messages_without_partition_key_total{"))
        .expect("a keyed source shows the counter from its first batch");
    assert!(without_key.ends_with(" 0"), "{without_key}");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/source_partition_key_missing.toml")),
    seed = keyed_topic
)]
async fn given_messages_without_the_key_header_when_sourcing_should_count_each_of_them(
    harness: &TestHarness,
) {
    let api = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .http_url();
    let expected = format!(" {MESSAGES}");
    let deadline = Instant::now() + WAIT_DEADLINE;
    loop {
        let metrics = reqwest::get(format!("{api}/metrics"))
            .await
            .expect("metrics request")
            .text()
            .await
            .expect("metrics response");
        let counted: Vec<&str> = metrics
            .lines()
            .filter(|line| {
                line.starts_with("iggy_connector_messages_sent_total{")
                    || line.starts_with("iggy_connector_messages_without_partition_key_total{")
            })
            .collect();
        // Every sent message lacks the header, so both counters end at the same number.
        if counted.len() == 2 && counted.iter().all(|line| line.ends_with(&expected)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the counters never reached {MESSAGES}: {counted:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/source_partition_key_resize.toml")),
    seed = resize_topic
)]
async fn given_partitions_deleted_by_another_client_when_sourcing_should_place_keys_by_the_new_count(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.expect("root client");
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream name");
    let topic: Identifier = RESIZE_TOPIC.try_into().expect("topic name");
    let remaining = PARTITIONS - 1;
    let before = sdk_partitions(&client, PARTITIONS).await;
    let after = sdk_partitions(&client, remaining).await;
    wait_for_every_partition(&client).await;

    client
        .delete_partitions(&stream, &topic, 1)
        .await
        .expect("delete the last partition");

    // The first batch after the deletion can still go by the old count and fail on the deleted
    // partition. Its replay reads the new count, and from then on no batch goes by the old one.
    // The first key in a partition that only the new count picks shows that this happened.
    let deadline = Instant::now() + WAIT_DEADLINE;
    while !keys_by_partition(&client, RESIZE_TOPIC, remaining)
        .await
        .iter()
        .any(|(partition, keys)| {
            keys.iter()
                .any(|key| before[key] != *partition && after[key] == *partition)
        })
    {
        assert!(
            Instant::now() < deadline,
            "no key moved to its partition of the new count"
        );
        sleep(POLL_INTERVAL).await;
    }

    assert_next_messages_placed(&client, remaining, &after).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/source_partition_key_resize.toml")),
    seed = resize_topic
)]
async fn given_partitions_added_by_another_client_when_restarting_source_should_use_the_new_count(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.expect("root client");
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream name");
    let topic: Identifier = RESIZE_TOPIC.try_into().expect("topic name");
    let grown = PARTITIONS + 1;
    let after = sdk_partitions(&client, grown).await;
    wait_for_every_partition(&client).await;

    client
        .create_partitions(&stream, &topic, 1)
        .await
        .expect("add a partition");
    let api = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .http_url();
    let response = Client::new()
        .post(format!("{api}/sources/{RESIZE_SOURCE}/restart"))
        .send()
        .await
        .expect("restart request");
    assert!(response.status().is_success(), "{}", response.status());

    assert_next_messages_placed(&client, grown, &after).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/source_partition_key_invalid.toml")),
    seed = seeds::connector_stream
)]
async fn given_partition_id_and_partition_key_header_when_starting_should_fail_the_source(
    harness: &TestHarness,
) {
    let api = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .http_url();
    let http = Client::new();
    let deadline = Instant::now() + WAIT_DEADLINE;
    let source = loop {
        let sources: Vec<SourceInfoResponse> = http
            .get(format!("{api}/sources"))
            .send()
            .await
            .expect("sources request")
            .json()
            .await
            .expect("sources response");
        let source = sources
            .into_iter()
            .find(|source| source.key == "random_keyed_invalid")
            .expect("the invalid source should be reported");
        if source.status == ConnectorStatus::Error {
            break source;
        }
        assert!(
            Instant::now() < deadline,
            "source should fail to start, status {:?}",
            source.status
        );
        sleep(POLL_INTERVAL).await;
    };

    let message = source
        .last_error
        .expect("the source should report why")
        .message;
    assert!(message.contains("partition_id"), "{message}");
    assert!(message.contains("partition_key_header"), "{message}");
}
