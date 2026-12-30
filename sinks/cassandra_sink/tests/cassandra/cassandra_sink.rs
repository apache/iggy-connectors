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

use crate::fixtures::{Reading, start_cassandra, start_scylla};
use iggy_connector_cassandra_sink::CassandraSink;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Payload, Schema, Sink, TopicMetadata,
};
use scylla::value::CqlTimestamp;
use serde_json::{Value, json};

/// Broker append time of the test messages, in microseconds.
const TIMESTAMP: u64 = 1_700_000_000_000_000;
/// Value of the `ts` column, in milliseconds. Cassandra rejects a JSON number that fits in
/// 32 bits for a `timestamp` column.
const EVENT_TIME: i64 = 1_700_000_000_000;

#[tokio::test]
async fn given_json_messages_when_consumed_should_write_rows() {
    let cassandra = start_cassandra().await;
    let sink = open_sink(cassandra.sink_config()).await;

    send(&sink, &readings())
        .await
        .expect("the messages should be written");

    assert_eq!(cassandra.rows().await, stored_readings());
}

#[tokio::test]
async fn given_scylladb_when_consumed_should_write_rows() {
    let scylla = start_scylla().await;
    let sink = open_sink(scylla.sink_config()).await;

    send(&sink, &readings())
        .await
        .expect("the messages should be written");

    assert_eq!(scylla.rows().await, stored_readings());
}

#[tokio::test]
async fn given_message_without_field_when_consumed_should_keep_existing_column() {
    let cassandra = start_cassandra().await;
    let sink = open_sink(cassandra.sink_config()).await;
    let first = json!({"device": "d1", "ts": EVENT_TIME, "temp": 20.0, "note": "calibrated"});
    send(&sink, &[(1, first)])
        .await
        .expect("the first message should be written");

    let second = json!({"device": "d1", "ts": EVENT_TIME, "temp": 21.0});
    send(&sink, &[(2, second)])
        .await
        .expect("the second message should be written");

    assert_eq!(
        cassandra.rows().await,
        [reading("d1", 21.0, Some("calibrated"), 2)]
    );
}

#[tokio::test]
async fn given_explicit_null_when_consumed_should_clear_column() {
    let cassandra = start_cassandra().await;
    let sink = open_sink(cassandra.sink_config()).await;
    let first = json!({"device": "d1", "ts": EVENT_TIME, "temp": 20.0, "note": "calibrated"});
    send(&sink, &[(1, first)])
        .await
        .expect("the first message should be written");

    let second = json!({"device": "d1", "ts": EVENT_TIME, "temp": 21.0, "note": null});
    send(&sink, &[(2, second)])
        .await
        .expect("the second message should be written");

    assert_eq!(cassandra.rows().await, [reading("d1", 21.0, None, 2)]);
}

#[tokio::test]
async fn given_mixed_case_keys_when_consumed_should_match_lowercase_columns() {
    let cassandra = start_cassandra().await;
    let sink = open_sink(cassandra.sink_config()).await;

    let message = json!({"Device": "d1", "TS": EVENT_TIME, "Temp": 20.0});
    send(&sink, &[(TIMESTAMP, message)])
        .await
        .expect("the message should be written");

    assert_eq!(
        cassandra.rows().await,
        [reading("d1", 20.0, None, TIMESTAMP)]
    );
}

#[tokio::test]
async fn given_older_timestamp_when_consumed_after_newer_should_keep_newer_value() {
    let cassandra = start_cassandra().await;
    let sink = open_sink(cassandra.sink_config()).await;
    let newer = json!({"device": "d1", "ts": EVENT_TIME, "temp": 22.0});
    send(&sink, &[(2000, newer)])
        .await
        .expect("the newer message should be written");

    let older = json!({"device": "d1", "ts": EVENT_TIME, "temp": 21.0});
    send(&sink, &[(1000, older)])
        .await
        .expect("the older message should be written");

    assert_eq!(cassandra.rows().await, [reading("d1", 22.0, None, 2000)]);
}

#[tokio::test]
async fn given_no_messages_when_consumed_should_succeed() {
    let cassandra = start_cassandra().await;
    let sink = open_sink(cassandra.sink_config()).await;

    let result = send(&sink, &[]).await;

    assert!(result.is_ok(), "{result:?}");
    assert_eq!(cassandra.rows().await, Vec::<Reading>::new());
}

#[tokio::test]
async fn given_more_messages_than_batch_size_when_consumed_should_write_every_chunk() {
    let cassandra = start_cassandra().await;
    let mut config = cassandra.sink_config();
    config["batch_size"] = json!(2);
    let sink = open_sink(config).await;

    send(&sink, &readings())
        .await
        .expect("the messages should be written");

    assert_eq!(cassandra.rows().await, stored_readings());
}

#[tokio::test]
async fn given_missing_table_when_opening_should_fail_with_init_error() {
    let cassandra = start_cassandra().await;
    let mut config = cassandra.sink_config();
    config["table"] = json!("absent");
    let mut sink = sink(config);

    let result = sink.open().await;

    assert!(matches!(result, Err(Error::InitError(_))), "{result:?}");
}

#[tokio::test]
async fn given_level_above_replication_factor_when_opening_should_fail_with_init_error() {
    let cassandra = start_cassandra().await;
    let mut config = cassandra.sink_config();
    config["consistency"] = json!("two");
    let mut sink = sink(config);

    let result = sink.open().await;

    assert!(
        matches!(&result, Err(Error::InitError(message)) if message.contains("replicas")),
        "{result:?}"
    );
}

#[tokio::test]
async fn given_local_datacenter_when_opening_should_require_a_node_in_it() {
    let cassandra = start_cassandra().await;
    let mut unknown = cassandra.sink_config();
    unknown["local_datacenter"] = json!("dc_typo");
    // The Cassandra container module names its datacenter `dc1`.
    let mut known = cassandra.sink_config();
    known["local_datacenter"] = json!("dc1");

    let unknown_result = sink(unknown).open().await;
    let known_result = sink(known).open().await;

    assert!(
        matches!(unknown_result, Err(Error::InitError(_))),
        "{unknown_result:?}"
    );
    assert!(known_result.is_ok(), "{known_result:?}");
}

fn sink(config: Value) -> CassandraSink {
    let config = serde_json::from_value(config).expect("the test config should parse");
    CassandraSink::new(1, config)
}

async fn open_sink(config: Value) -> CassandraSink {
    let mut sink = sink(config);
    sink.open().await.expect("the sink should open");
    sink
}

/// Consumes one JSON message per `(timestamp, body)` pair, at offsets from 0.
async fn send(sink: &CassandraSink, messages: &[(u64, Value)]) -> Result<(), Error> {
    let messages = messages
        .iter()
        .zip(0..)
        .map(|((timestamp, body), offset)| ConsumedMessage {
            id: u128::from(offset) + 1,
            offset,
            checksum: 0,
            timestamp: *timestamp,
            origin_timestamp: 0,
            headers: None,
            payload: Payload::Raw(serde_json::to_vec(body).expect("the body should serialize")),
        })
        .collect();
    sink.consume(
        &TopicMetadata {
            stream: "events".into(),
            topic: "readings".into(),
        },
        MessagesMetadata {
            partition_id: 1,
            current_offset: 0,
            schema: Schema::Json,
        },
        messages,
    )
    .await
}

fn readings() -> [(u64, Value); 3] {
    [
        (
            TIMESTAMP,
            json!({"device": "d1", "ts": EVENT_TIME, "temp": 20.5, "note": "lab"}),
        ),
        (
            TIMESTAMP,
            json!({"device": "d2", "ts": EVENT_TIME, "temp": 21.5, "note": "roof"}),
        ),
        (
            TIMESTAMP,
            json!({"device": "d3", "ts": EVENT_TIME, "temp": 22.5, "note": "cellar"}),
        ),
    ]
}

fn stored_readings() -> [Reading; 3] {
    [
        reading("d1", 20.5, Some("lab"), TIMESTAMP),
        reading("d2", 21.5, Some("roof"), TIMESTAMP),
        reading("d3", 22.5, Some("cellar"), TIMESTAMP),
    ]
}

fn reading(device: &str, temp: f64, note: Option<&str>, written_at: u64) -> Reading {
    Reading {
        device: device.to_owned(),
        ts: CqlTimestamp(EVENT_TIME),
        temp: Some(temp),
        note: note.map(str::to_owned),
        temp_written_at: Some(written_at),
    }
}
