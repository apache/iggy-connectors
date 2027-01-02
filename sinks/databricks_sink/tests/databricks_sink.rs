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

//! End-to-end tests of the sink against the in-process fake Databricks.

#![expect(
    unused_results,
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "Test helpers stop on setup errors and inspect writes recorded by the fake server"
)]
mod common;

use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{CLIENT_ID, CLIENT_SECRET, FakeDatabricks};
use databricks_zerobus_ingest_sdk::TlsSettings;
use iggy_connector_databricks_sink::{DatabricksSink, DatabricksSinkConfig};
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Payload, Schema, Sink, TopicMetadata,
};
use tonic::Code;
use tracing::subscriber::DefaultGuard;

const TABLE: &str = "main.iggy.events";
const METADATA_COLUMNS: [&str; 6] = [
    "iggy_stream",
    "iggy_topic",
    "iggy_partition_id",
    "iggy_offset",
    "iggy_timestamp",
    "iggy_id",
];

fn config(fake: &FakeDatabricks, secret: &str, extra: &str) -> DatabricksSinkConfig {
    toml::from_str(&format!(
        r#"
        workspace_url = "{}"
        zerobus_endpoint = "{}"
        table = "{TABLE}"
        client_id = "{CLIENT_ID}"
        client_secret = "{secret}"
        retry_delay = "10ms"
        timeout = "2s"
        {extra}
        "#,
        fake.workspace_url, fake.zerobus_endpoint
    ))
    .expect("test config should parse")
}

fn sink(config: DatabricksSinkConfig) -> DatabricksSink {
    DatabricksSink::new(1, config).with_plaintext(Arc::new(TlsSettings::plaintext()))
}

async fn open_sink(fake: &FakeDatabricks, extra: &str) -> DatabricksSink {
    let mut sink = sink(config(fake, CLIENT_SECRET, extra));
    sink.open()
        .await
        .expect("sink should open against the fake");
    sink
}

fn topic() -> TopicMetadata {
    TopicMetadata {
        stream: "orders".into(),
        topic: "created".into(),
    }
}

const fn messages_metadata() -> MessagesMetadata {
    MessagesMetadata {
        partition_id: 3,
        current_offset: 100,
        schema: Schema::Json,
    }
}

fn json_message(offset: u64, text: &str) -> ConsumedMessage {
    let mut bytes = text.as_bytes().to_vec();
    let value = iggy_connector_sdk::json::to_owned_value(&mut bytes).expect("valid json");
    message(offset, Payload::Json(value))
}

fn message(offset: u64, payload: Payload) -> ConsumedMessage {
    ConsumedMessage {
        id: u128::from(offset) + 1000,
        offset,
        checksum: 0,
        timestamp: 1_765_000_000_000_000 + offset,
        origin_timestamp: 1_765_000_000_000_000,
        headers: None,
        payload,
    }
}

/// Log lines of the current thread, which is the one a `#[tokio::test]` runs
/// the sink on.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn capture() -> (Self, DefaultGuard) {
        let logs = Self::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (logs, tracing::subscriber::set_default(subscriber))
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).expect("logs are UTF-8")
    }
}

impl io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn stored_offsets(fake: &FakeDatabricks) -> Vec<u64> {
    fake.stored_rows()
        .iter()
        .map(|row| row["iggy_offset"].as_u64().expect("offset is a number"))
        .collect()
}

fn all_columns(payload_columns: &[&'static str]) -> Vec<&'static str> {
    payload_columns
        .iter()
        .copied()
        .chain(METADATA_COLUMNS)
        .collect()
}

#[tokio::test]
async fn given_json_messages_when_consumed_should_insert_rows_with_metadata() {
    let fake = FakeDatabricks::start(&all_columns(&["user", "amount"])).await;
    let sink = open_sink(&fake, "").await;

    sink.consume(
        &topic(),
        messages_metadata(),
        vec![
            json_message(10, r#"{"user":"ada","amount":5}"#),
            json_message(11, r#"{"user":"grace","amount":7}"#),
        ],
    )
    .await
    .expect("consume should succeed");

    let inserts = fake.inserts();
    assert_eq!(inserts.len(), 1);
    assert_eq!(inserts[0].table_name.as_deref(), Some(TABLE));
    assert_eq!(inserts[0].authorization, Some(fake.newest_authorization()));
    let rows = fake.stored_rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["user"], "ada");
    assert_eq!(rows[0]["amount"], 5);
    assert_eq!(rows[0]["iggy_stream"], "orders");
    assert_eq!(rows[0]["iggy_topic"], "created");
    assert_eq!(rows[0]["iggy_partition_id"], 3);
    assert_eq!(rows[0]["iggy_offset"], 10);
    assert_eq!(rows[0]["iggy_timestamp"], 1_765_000_000_000_010_u64);
    assert_eq!(rows[0]["iggy_id"], "1010");
    assert_eq!(rows[1]["user"], "grace");
    assert_eq!(rows[1]["iggy_offset"], 11);
}

#[tokio::test]
async fn given_unavailable_once_when_consumed_should_retry_and_insert() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "").await;
    fake.fail_next_inserts(&[Code::Unavailable]);

    sink.consume(
        &topic(),
        messages_metadata(),
        vec![json_message(1, r#"{"user":"ada"}"#)],
    )
    .await
    .expect("the retry should succeed");

    let inserts = fake.inserts();
    assert_eq!(inserts.len(), 2);
    assert!(!inserts[0].stored);
    assert!(inserts[1].stored);
    assert_eq!(fake.stored_rows().len(), 1);
}

#[tokio::test]
async fn given_rejected_token_when_consumed_should_replace_it_and_insert() {
    for code in [Code::Unauthenticated, Code::PermissionDenied] {
        let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
        // Raised to 2, which leaves the SDK the one retry that replaces a token.
        let sink = open_sink(&fake, "max_retries = 1").await;
        fake.fail_next_inserts(&[code]);

        sink.consume(
            &topic(),
            messages_metadata(),
            vec![json_message(1, r#"{"user":"ada"}"#)],
        )
        .await
        .expect("a fresh token should succeed");

        let inserts = fake.inserts();
        assert_eq!(inserts.len(), 2, "{code:?}");
        assert_ne!(inserts[1].authorization, inserts[0].authorization);
        assert_eq!(inserts[1].authorization, Some(fake.newest_authorization()));
        assert_eq!(fake.stored_rows().len(), 1, "{code:?}");
    }
}

#[tokio::test]
async fn given_outage_that_leaves_no_attempt_when_the_token_is_rejected_should_fail_permanently() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "max_retries = 2").await;
    fake.fail_next_inserts(&[Code::Unavailable, Code::Unauthenticated]);

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![json_message(1, r#"{"user":"ada"}"#)],
        )
        .await
        .expect_err("no attempt is left to replace the token");

    assert!(error.is_permanent(), "{error}");
    assert_eq!(fake.inserts().len(), 2);
    assert_eq!(fake.stored_rows().len(), 0);
}

#[tokio::test]
async fn given_fresh_token_rejected_again_when_consumed_should_fail_permanently() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "").await;
    fake.fail_next_inserts(&[Code::Unauthenticated, Code::Unauthenticated]);

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![json_message(1, r#"{"user":"ada"}"#)],
        )
        .await
        .expect_err("a second token rejection must fail the call");

    assert!(error.is_permanent(), "{error}");
    assert_eq!(fake.inserts().len(), 2);
    assert_eq!(fake.stored_rows().len(), 0);
}

#[tokio::test]
async fn given_rows_the_table_rejects_when_consumed_should_fail_permanently_without_retry() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "").await;

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![
                json_message(1, r#"{"user":"ada"}"#),
                json_message(2, r#"{"user":"grace","country":"US"}"#),
            ],
        )
        .await
        .expect_err("a field without a column must fail the call");

    assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
    assert!(error.is_permanent());
    assert_eq!(fake.inserts().len(), 1);
    assert_eq!(fake.stored_rows().len(), 0);
}

#[tokio::test]
async fn given_outage_longer_than_retries_when_consumed_should_fail_transiently() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "max_retries = 2").await;
    fake.fail_next_inserts(&[Code::Unavailable, Code::Unavailable]);

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![json_message(1, r#"{"user":"ada"}"#)],
        )
        .await
        .expect_err("an outage longer than the retries must fail the call");

    assert!(matches!(error, Error::CannotStoreData(_)), "{error}");
    assert!(!error.is_permanent());
    assert_eq!(fake.inserts().len(), 2);
}

#[tokio::test]
async fn given_table_without_metadata_columns_when_opening_should_fail() {
    let fake = FakeDatabricks::start(&["user", "iggy_offset"]).await;
    let mut sink = sink(config(&fake, CLIENT_SECRET, ""));

    let error = sink
        .open()
        .await
        .expect_err("missing metadata columns must fail open");

    let Error::InitError(reason) = error else {
        panic!("expected InitError, got {error}");
    };
    assert!(reason.contains("iggy_stream"), "{reason}");
    assert!(!reason.contains("iggy_offset"), "{reason}");
}

#[tokio::test]
async fn given_metadata_column_in_upper_case_when_opening_should_fail() {
    let fake = FakeDatabricks::start(&[
        "user",
        "iggy_stream",
        "iggy_topic",
        "iggy_partition_id",
        "IGGY_OFFSET",
        "iggy_timestamp",
        "iggy_id",
    ])
    .await;
    let mut sink = sink(config(&fake, CLIENT_SECRET, ""));

    let error = sink
        .open()
        .await
        .expect_err("the rows name the column in lower case");

    let Error::InitError(reason) = error else {
        panic!("expected InitError, got {error}");
    };
    assert!(reason.contains("has no column iggy_offset."), "{reason}");
}

#[tokio::test]
async fn given_unreadable_table_without_metadata_columns_when_consumed_should_fail_permanently() {
    let fake = FakeDatabricks::start(&["user"]).await;
    fake.hide_columns();
    // The 403 hides that the columns are missing, so the sink still opens.
    let sink = open_sink(&fake, "").await;

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![json_message(1, r#"{"user":"ada"}"#)],
        )
        .await
        .expect_err("the table has no metadata columns");

    assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
    assert!(error.is_permanent());
    assert_eq!(fake.inserts().len(), 1);
    assert_eq!(fake.stored_rows().len(), 0);
}

#[tokio::test]
async fn given_metadata_turned_off_when_opening_should_accept_a_payload_only_table() {
    let fake = FakeDatabricks::start(&["user"]).await;
    let sink = open_sink(&fake, "include_metadata = false").await;

    sink.consume(
        &topic(),
        messages_metadata(),
        vec![json_message(1, r#"{"user":"ada"}"#)],
    )
    .await
    .expect("consume should succeed");

    let rows = fake.stored_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 1);
}

#[tokio::test]
async fn given_throttled_token_request_when_opening_should_wait_as_long_as_the_server_asks() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    fake.throttle_next_token(1);

    // The configured `retry_delay` is 10ms, so only the header explains the wait.
    let started = Instant::now();
    let _sink = open_sink(&fake, "").await;

    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "retried after {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn given_http_urls_in_the_configuration_when_opening_should_fail() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    // Built the way the runtime does it, without the exception for the fake.
    let mut sink = DatabricksSink::new(1, config(&fake, CLIENT_SECRET, ""));

    let error = sink
        .open()
        .await
        .expect_err("the secret must not leave over plain HTTP");

    assert!(matches!(error, Error::InvalidConfigValue(_)), "{error}");
}

#[tokio::test]
async fn given_wrong_secret_when_opening_should_fail() {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let mut sink = sink(config(&fake, "wrong-secret", ""));

    let error = sink
        .open()
        .await
        .expect_err("a rejected secret must fail open");

    assert!(matches!(error, Error::InitError(_)), "{error}");
    assert_eq!(fake.inserts().len(), 0);
}

#[tokio::test]
async fn given_at_least_once_and_a_payload_that_is_not_an_object_when_consumed_should_write_the_rows_before_it_and_fail()
 {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let mut sink = open_sink(&fake, "").await;
    sink.enable_at_least_once()
        .expect("the sink supports at-least-once");
    let (logs, _guard) = Logs::capture();

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![
                json_message(1, r#"{"user":"ada"}"#),
                json_message(2, "[]"),
                json_message(3, r#"{"user":"grace"}"#),
            ],
        )
        .await
        .expect_err("at least once must not drop a message");

    assert!(matches!(error, Error::InvalidRecordValue(_)), "{error}");
    assert!(error.is_permanent());
    assert!(error.to_string().contains("offset 2"), "{error}");
    let text = logs.text();
    assert!(
        text.contains("rejected message stream=orders topic=created partition=3 offset=2"),
        "{text}"
    );
    assert_eq!(stored_offsets(&fake), vec![1]);
}

#[tokio::test]
async fn given_at_least_once_and_a_failed_write_when_a_later_message_is_rejected_should_not_log_the_rejection()
 {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let mut sink = open_sink(&fake, "").await;
    sink.enable_at_least_once()
        .expect("the sink supports at-least-once");
    fake.fail_next_inserts(&[Code::InvalidArgument]);
    let (logs, _guard) = Logs::capture();

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![
                json_message(10, r#"{"user":"ada"}"#),
                json_message(11, "[]"),
            ],
        )
        .await
        .expect_err("the write in front of the rejected message fails");

    assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
    assert_eq!(fake.stored_rows().len(), 0);
    let text = logs.text();
    assert!(text.contains("offsets 10..=10"), "{text}");
    assert!(!text.contains("rejected message"), "{text}");
}

#[tokio::test]
async fn given_at_most_once_and_a_payload_that_is_not_an_object_when_consumed_should_write_the_others_and_fail()
 {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "").await;
    let (logs, _guard) = Logs::capture();

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![
                json_message(1, r#"{"user":"ada"}"#),
                json_message(2, "[]"),
                json_message(3, r#"{"user":"grace"}"#),
            ],
        )
        .await
        .expect_err("the runtime counts a dropped message only when the call fails");

    assert!(matches!(error, Error::InvalidRecordValue(_)), "{error}");
    assert_eq!(stored_offsets(&fake), vec![1, 3]);
    let text = logs.text();
    assert!(
        text.contains("skipped message stream=orders topic=created partition=3 offset=2"),
        "{text}"
    );
}

#[tokio::test]
async fn given_at_most_once_and_a_failed_write_when_a_message_is_rejected_should_return_the_write_error()
 {
    let fake = FakeDatabricks::start(&all_columns(&["user"])).await;
    let sink = open_sink(&fake, "").await;
    fake.fail_next_inserts(&[Code::InvalidArgument]);
    let (logs, _guard) = Logs::capture();

    let error = sink
        .consume(
            &topic(),
            messages_metadata(),
            vec![
                json_message(10, r#"{"user":"ada"}"#),
                json_message(11, "[]"),
            ],
        )
        .await
        .expect_err("the write fails");

    assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
    let text = logs.text();
    assert!(text.contains("offsets 10..=10"), "{text}");
    assert!(text.contains("skipped message"), "{text}");
}

#[tokio::test]
async fn given_at_most_once_and_a_failed_first_request_when_consumed_should_send_the_later_requests()
 {
    let fake = FakeDatabricks::start(&all_columns(&["text"])).await;
    let sink = open_sink(&fake, "max_request_bytes = 65536").await;
    fake.fail_next_inserts(&[Code::InvalidArgument]);
    let filler = "x".repeat(10_000);
    let messages = (0..20)
        .map(|offset| json_message(offset, &format!(r#"{{"text":"{filler}"}}"#)))
        .collect();

    let error = sink
        .consume(&topic(), messages_metadata(), messages)
        .await
        .expect_err("the first request fails");

    assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
    let lost = fake.inserts()[0].rows.len() as u64;
    assert!(lost < 20, "all {lost} rows went into one request");
    assert_eq!(stored_offsets(&fake), (lost..20).collect::<Vec<u64>>());
}

#[tokio::test]
async fn given_at_least_once_and_a_failed_first_request_when_consumed_should_send_no_later_request()
{
    let fake = FakeDatabricks::start(&all_columns(&["text"])).await;
    let mut sink = open_sink(&fake, "max_request_bytes = 65536").await;
    sink.enable_at_least_once()
        .expect("the sink supports at-least-once");
    fake.fail_next_inserts(&[Code::InvalidArgument]);
    let filler = "x".repeat(10_000);
    let messages = (0..20)
        .map(|offset| json_message(offset, &format!(r#"{{"text":"{filler}"}}"#)))
        .collect();

    let error = sink
        .consume(&topic(), messages_metadata(), messages)
        .await
        .expect_err("the first request fails");

    assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
    assert_eq!(fake.inserts().len(), 1);
}

#[tokio::test]
async fn given_batch_larger_than_one_request_when_consumed_should_split_it_in_order() {
    let fake = FakeDatabricks::start(&all_columns(&["text"])).await;
    let sink = open_sink(&fake, "max_request_bytes = 65536").await;
    let filler = "x".repeat(10_000);
    let messages = (0..20)
        .map(|offset| json_message(offset, &format!(r#"{{"text":"{filler}"}}"#)))
        .collect();

    sink.consume(&topic(), messages_metadata(), messages)
        .await
        .expect("consume should succeed");

    assert!(fake.inserts().len() > 1);
    assert_eq!(stored_offsets(&fake), (0..20).collect::<Vec<u64>>());
}
