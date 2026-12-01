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
//! the topic, and a restart once writes are accepted indexes it.

use crate::fixtures::{OpenSearchAtLeastOnceSinkFixture, OpenSearchOps};
use bytes::Bytes;
use iggy::prelude::{IggyClient, IggyMessage, Partitioning};
use iggy_common::{Identifier, MessageClient};
use iggy_connector_sdk::api::{ConnectorStatus, SinkInfoResponse};
use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const SINK_KEY: &str = "opensearch";
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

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
    wait_for_sink(harness, |sink| sink.status == ConnectorStatus::Running).await;
    fixture
        .set_write_block(fixture.index(), true)
        .await
        .expect("write block should be set");

    send(&client, "D-1", 1).await;
    let stopped = wait_for_sink(harness, |sink| sink.status == ConnectorStatus::Error).await;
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

    // The restart reopens the sink first, which can outlast the fixture's
    // short document-count wait.
    timeout(DELIVERY_TIMEOUT, async {
        while !fixture
            .count_documents(fixture.index())
            .await
            .is_ok_and(|count| count >= 2)
        {
            sleep(POLL_INTERVAL).await;
        }
    })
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
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    let mut messages = vec![
        IggyMessage::builder()
            .id(message_id)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({ "order_id": order_id }))
                    .expect("serialize"),
            ))
            .build()
            .expect("build message"),
    ];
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

async fn sink_info(harness: &TestHarness) -> SinkInfoResponse {
    reqwest::Client::new()
        .get(format!("{}/sinks/{SINK_KEY}", runtime_url(harness)))
        .send()
        .await
        .expect("sink request should complete")
        .error_for_status()
        .expect("sink endpoint should succeed")
        .json()
        .await
        .expect("sink response should decode")
}

async fn wait_for_sink(
    harness: &TestHarness,
    condition: impl Fn(&SinkInfoResponse) -> bool,
) -> SinkInfoResponse {
    timeout(DELIVERY_TIMEOUT, async {
        loop {
            let sink = sink_info(harness).await;
            if condition(&sink) {
                return sink;
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .expect("the sink should reach the expected state")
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
