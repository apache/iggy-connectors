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

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use iggy::prelude::{Identifier, IggyMessage, MessageClient, Partitioning};
use integration::harness::seeds;
use integration::iggy_harness;
use serde_json::{Value as JsonValue, json};

use crate::fixtures::{IotdbSinkFixture, IotdbUsSinkFixture, QueryResult};

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/iotdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn json_messages_sink_writes_table_rows(harness: &TestHarness, fixture: IotdbSinkFixture) {
    let client = harness.root_client().await.expect("root client");
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream");
    let topic: Identifier = seeds::names::TOPIC.try_into().expect("topic");
    let mut messages = vec![
        json_message(
            1,
            &json!({
                "device_id": "device-1",
                "region": "east",
                "model": "model-1",
                "temperature": 21.5,
                "humidity": 40.25,
                "status": true,
            }),
        ),
        json_message(
            2,
            &json!({
                "device_id": "device-2",
                "region": "west",
                "model": "model-2",
                "temperature": 22.5,
                "humidity": 41.25,
                "status": false,
            }),
        ),
        json_message(
            3,
            &json!({
                "device_id": "device-3",
                "region": "north",
                "model": "model-3",
                "temperature": 23.5,
                "humidity": 42.25,
                "status": true,
            }),
        ),
    ];
    client
        .send_messages(&stream, &topic, &Partitioning::balanced(), &mut messages)
        .await
        .expect("send messages");

    let result = fixture
        .wait_for_query(
            "SELECT device_id, region, model, temperature, humidity, status FROM readings",
            3,
        )
        .await
        .expect("written rows");
    let readings = readings(&result);
    assert_eq!(
        readings,
        vec![
            Reading {
                device: "device-1".into(),
                region: "east".into(),
                model: "model-1".into(),
                temperature: 21.5,
                humidity: 40.25,
                status: true,
            },
            Reading {
                device: "device-2".into(),
                region: "west".into(),
                model: "model-2".into(),
                temperature: 22.5,
                humidity: 41.25,
                status: false,
            },
            Reading {
                device: "device-3".into(),
                region: "north".into(),
                model: "model-3".into(),
                temperature: 23.5,
                humidity: 42.25,
                status: true,
            },
        ]
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/iotdb/sink.toml")),
    seed = seeds::connector_stream
)]
async fn us_server_sink_writes_microsecond_timestamps(
    harness: &TestHarness,
    fixture: IotdbUsSinkFixture,
) {
    let before = now_micros();
    let client = harness.root_client().await.expect("root client");
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream");
    let topic: Identifier = seeds::names::TOPIC.try_into().expect("topic");
    let mut messages = vec![json_message(
        1,
        &json!({
            "device_id": "device-1",
            "region": "east",
            "model": "model-1",
            "temperature": 21.5,
            "humidity": 40.25,
            "status": true,
        }),
    )];
    client
        .send_messages(&stream, &topic, &Partitioning::balanced(), &mut messages)
        .await
        .expect("send messages");
    let after = now_micros();

    let result = fixture
        .wait_for_query("SELECT time, device_id, temperature FROM readings", 1)
        .await
        .expect("written row");
    let timestamp = result.time_at(0).expect("row timestamp");
    assert!(
        timestamp > 1_000_000_000_000_000,
        "expected a microsecond timestamp, got {timestamp}"
    );
    assert!(
        timestamp >= before - 5_000_000 && timestamp <= after + 5_000_000,
        "row timestamp {timestamp} is outside the send window [{before}, {after}]"
    );
}

#[derive(Debug, PartialEq)]
struct Reading {
    device: String,
    region: String,
    model: String,
    temperature: f64,
    humidity: f64,
    status: bool,
}

fn readings(result: &QueryResult) -> Vec<Reading> {
    let device = result.column_index("device_id").expect("device_id column");
    let region = result.column_index("region").expect("region column");
    let model = result.column_index("model").expect("model column");
    let temperature = result
        .column_index("temperature")
        .expect("temperature column");
    let humidity = result.column_index("humidity").expect("humidity column");
    let status = result.column_index("status").expect("status column");
    let mut readings: Vec<Reading> = result
        .rows
        .iter()
        .map(|row| Reading {
            device: string_value(&row[device]).to_owned(),
            region: string_value(&row[region]).to_owned(),
            model: string_value(&row[model]).to_owned(),
            temperature: number_value(&row[temperature]),
            humidity: number_value(&row[humidity]),
            status: bool_value(&row[status]),
        })
        .collect();
    readings.sort_by(|left, right| left.device.cmp(&right.device));
    readings
}

fn json_message(id: u128, payload: &serde_json::Value) -> IggyMessage {
    IggyMessage::builder()
        .id(id)
        .payload(Bytes::from(
            serde_json::to_vec(&payload).expect("serialize payload"),
        ))
        .build()
        .expect("message")
}

fn string_value(value: &JsonValue) -> &str {
    if let JsonValue::String(value) = value {
        value
    } else {
        panic!("expected STRING, got {value:?}");
    }
}

fn number_value(value: &JsonValue) -> f64 {
    value
        .as_f64()
        .unwrap_or_else(|| panic!("expected NUMBER, got {value:?}"))
}

fn bool_value(value: &JsonValue) -> bool {
    value
        .as_bool()
        .unwrap_or_else(|| panic!("expected BOOLEAN, got {value:?}"))
}

fn now_micros() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_micros(),
    )
    .expect("microsecond clock fits i64")
}
