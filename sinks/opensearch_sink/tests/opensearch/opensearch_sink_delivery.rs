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

//! At-least-once delivery against a live server: a rejected document stops
//! the topic, and a restart once writes are accepted indexes it. A failed
//! `consume` call stores no offset of its messages, including copies of an
//! `_id` that the sink dropped in favor of a later one.

use crate::fixtures::{
    OpenSearchAtLeastOnceSinkFixture, OpenSearchOps, SINK_CONSUMER_GROUP, poll_until,
};
use bytes::Bytes;
use iggy::prelude::{IggyClient, IggyMessage, Partitioning};
use iggy_common::{Consumer, ConsumerOffsetClient, Identifier, MessageClient};
use iggy_connector_sdk::api::{ConnectorStatus, SinkInfoResponse};
use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use serde_json::{Value, json};

const SINK_KEY: &str = "opensearch";

// The sink sends only the last copy of an `_id` in a batch, so an earlier
// copy is safe to drop only while a failed `consume` call stores no offset of
// its messages. The stored-offset check guards that runtime behavior: if it
// changed, the dropped copy's offset would be stored although OpenSearch
// never received it.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_the_last_copy_of_a_repeated_id_is_rejected_should_store_no_offset_of_the_batch(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;

    // Maps `v` as `long`, so the last copy of K below is rejected.
    send_all(&client, &[(1, json!({ "order_id": "D-1", "v": 1 }))]).await;
    fixture
        .wait_for_document_count(1)
        .await
        .expect("the message before the batch should be indexed");
    wait_for_stored_offset(&client, 0).await;

    // One send, so both copies reach the sink in one `consume` call.
    send_all(
        &client,
        &[
            (2, json!({ "order_id": "K", "v": 2 })),
            (3, json!({ "order_id": "K", "v": "not a number" })),
        ],
    )
    .await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let ids: Vec<&str> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| hit["_id"].as_str())
        .collect();
    assert_eq!(
        ids,
        ["D-1"],
        "neither copy of K should be indexed: one with K means the copies arrived in separate batches"
    );

    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("at offset: 1"),
        "the batch should fail from its first message, the dropped copy: {error}"
    );
    assert!(
        error.contains("with status: 2"),
        "the mapping conflict should be classified as permanent: {error}"
    );

    assert_eq!(
        stored_offset(&client)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        Some(0),
        "the stored offset must not cover the dropped copy at offset 1"
    );
}

// A `drop` processor answers the bulk item with a 2xx status, `result: "noop"`
// and no error. Counting that as indexed would store the offset of a document
// OpenSearch never wrote.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_an_ingest_pipeline_drops_a_document_should_stop_before_its_offset(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;
    fixture
        .set_drop_pipeline(fixture.index())
        .await
        .expect("drop pipeline should be set");

    send_all(&client, &[(1, json!({ "order_id": "D-1", "skip": false }))]).await;
    fixture
        .wait_for_document_count(1)
        .await
        .expect("the document the pipeline keeps should be indexed");
    wait_for_stored_offset(&client, 0).await;

    send_all(&client, &[(2, json!({ "order_id": "D-2", "skip": true }))]).await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;

    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("at offset: 1"),
        "the delivery should stop at the dropped document: {error}"
    );
    assert!(
        error.contains("with status: 2"),
        "the dropped document should be classified as permanent: {error}"
    );
    assert_eq!(
        fixture
            .count_documents(fixture.index())
            .await
            .expect("count documents"),
        1
    );
    assert_eq!(
        stored_offset(&client)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        Some(0),
        "the stored offset must not cover the dropped document at offset 1"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_a_stopped_sink_restarts_should_index_the_rejected_document(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;
    fixture
        .set_write_block(fixture.index(), true)
        .await
        .expect("write block should be set");

    send(&client, "D-1", 1).await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;
    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("Delivery of stream:"),
        "the error should name the stopped delivery: {error}"
    );
    // Status 2 is permanent: the 403 stopped it at once, not after retries.
    assert!(
        error.contains("with status: 2"),
        "the write block should be classified as permanent: {error}"
    );
    assert_eq!(
        fixture
            .count_documents(fixture.index())
            .await
            .expect("count documents"),
        0
    );

    fixture
        .set_write_block(fixture.index(), false)
        .await
        .expect("write block should be lifted");
    restart_sink(harness).await;
    send(&client, "D-2", 2).await;

    fixture
        .wait_for_document_count(2)
        .await
        .expect("the rejected document and the next one should be indexed");
    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let mut ids: Vec<&str> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| hit["_id"].as_str())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, ["D-1", "D-2"]);
}

async fn send(client: &IggyClient, order_id: &str, message_id: u128) {
    send_all(client, &[(message_id, json!({ "order_id": order_id }))]).await;
}

/// Sends `messages` as (message ID, payload) pairs in one call.
async fn send_all(client: &IggyClient, messages: &[(u128, Value)]) {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    let mut messages: Vec<IggyMessage> = messages
        .iter()
        .map(|(message_id, payload)| {
            IggyMessage::builder()
                .id(*message_id)
                .payload(Bytes::from(serde_json::to_vec(payload).expect("serialize")))
                .build()
                .expect("build message")
        })
        .collect();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send message");
}

async fn stored_offset(client: &IggyClient) -> Result<Option<u64>, String> {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    let group = Consumer::group(Identifier::named(SINK_CONSUMER_GROUP).expect("valid group name"));
    client
        .get_consumer_offset(&group, &stream_id, &topic_id, Some(0))
        .await
        .map(|info| info.map(|info| info.stored_offset))
        .map_err(|error| format!("failed to read the consumer offset: {error}"))
}

/// Waits until the stored offset is exactly `expected`.
async fn wait_for_stored_offset(client: &IggyClient, expected: u64) {
    poll_until(|| async move {
        match stored_offset(client).await? {
            Some(offset) if offset == expected => Ok(()),
            Some(offset) => Err(format!("it is {offset}")),
            None => Err("no offset is stored".to_string()),
        }
    })
    .await
    .unwrap_or_else(|reason| panic!("the stored offset did not settle at {expected} {reason}"));
}

async fn sink_info(harness: &TestHarness) -> Result<SinkInfoResponse, String> {
    reqwest::Client::new()
        .get(format!("{}/sinks/{SINK_KEY}", runtime_url(harness)))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| format!("failed to query the sink: {error}"))?
        .json()
        .await
        .map_err(|error| format!("failed to parse the sink: {error}"))
}

async fn wait_for_sink(harness: &TestHarness, status: ConnectorStatus) -> SinkInfoResponse {
    poll_until(|| async move {
        let sink = sink_info(harness).await?;
        if sink.status == status {
            Ok(sink)
        } else {
            Err(format!("its status is {:?}", sink.status))
        }
    })
    .await
    .unwrap_or_else(|reason| panic!("the sink did not reach status {status:?} {reason}"))
}

async fn restart_sink(harness: &TestHarness) {
    reqwest::Client::new()
        .post(format!("{}/sinks/{SINK_KEY}/restart", runtime_url(harness)))
        .send()
        .await
        .expect("restart request should complete")
        .error_for_status()
        .expect("restart should succeed");
}

fn runtime_url(harness: &TestHarness) -> String {
    harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url()
}
