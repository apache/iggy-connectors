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

use super::{DatabaseRecord, POLL_ATTEMPTS, POLL_INTERVAL_MS, TEST_MESSAGE_COUNT};
use crate::fixtures::{
    MySqlOps, MySqlSourceAliasedTextTrackingFixture, MySqlSourceAliasedTrackingFixture,
    MySqlSourceBinCollationTrackingAtPollFixture, MySqlSourceBinCollationTrackingAtStartupFixture,
    MySqlSourceBinCollationTrackingFixture, MySqlSourceBooleanFixture,
    MySqlSourceCascadeAtPollFixture, MySqlSourceCascadeAtStartupFixture,
    MySqlSourceCaseMismatchedTrackingFixture, MySqlSourceComputedBinaryTrackingFixture,
    MySqlSourceComputedTrackingDeleteAtPollFixture,
    MySqlSourceComputedTrackingDeleteAtStartupFixture, MySqlSourceComputedTrackingFixture,
    MySqlSourceDecimalTrackingFixture, MySqlSourceDeleteFixture, MySqlSourceDescendingQueryFixture,
    MySqlSourceDroppedUniqueKeyFixture, MySqlSourceFailingStateFixture,
    MySqlSourceInclusiveOffsetFixture, MySqlSourceJsonDirectFixture, MySqlSourceJsonFixture,
    MySqlSourceJsonTrackingFixture, MySqlSourceLateBinaryTrackingFixture,
    MySqlSourceLateForeignKeyFixture, MySqlSourceLateSetTrackingFixture,
    MySqlSourceLateTrackingTypeFixture, MySqlSourceMarkFixture,
    MySqlSourceMissingPayloadColumnAtPollFixture, MySqlSourceMissingPayloadColumnAtStartupFixture,
    MySqlSourceMissingPayloadColumnFixture, MySqlSourceNoMetadataFixture,
    MySqlSourceNonUniqueKeyDeleteFixture, MySqlSourceNonUniqueTrackingFixture,
    MySqlSourceNullKeyDeleteFixture, MySqlSourceNullTrackingFixture, MySqlSourceOps,
    MySqlSourceQueueSwitchFixture, MySqlSourceRawFixture, MySqlSourceRepeatedTableFixture,
    MySqlSourceRestrictFixture, MySqlSourceReusedKeyDeleteFixture, MySqlSourceReusedKeyFixture,
    MySqlSourceReusedKeyQueueFixture, MySqlSourceRevokedTableFixture,
    MySqlSourceTextPayloadFixture, MySqlSourceTextTrackingFixture, MySqlSourceTimeColumnFixture,
    MySqlSourceTimestampDeleteFixture, MySqlSourceTimestampTrackingFixture,
    MySqlSourceTinyintTrackingFixture, MySqlSourceUpdateCascadeFixture,
    MySqlSourceWritingQueryFixture, MySqlSourceWrongProcessedColumnAtPollFixture,
    MySqlSourceWrongProcessedColumnAtStartupFixture,
};
use iggy_common::MessageClient;
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{
    CommitPolicy, Consumer, Identifier, IggyMessage, IggyTimestamp, PollOptions, PollingStrategy,
};
use iggy_connector_mysql_source::MySqlSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Error, ProducedMessages, Source};
use iggy_connector_testing::create_test_messages;
use integration::harness::{TestFixture, TestHarness, seeds};
use integration::iggy_harness;
use serde::de::DeserializeOwned;
use sqlx::{MySql, Pool};
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::time::sleep;

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn json_rows_source_produces_messages_to_iggy(
    harness: &TestHarness,
    fixture: MySqlSourceJsonFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    let window_start_micros = IggyTimestamp::now().as_micros();
    let test_messages = create_test_messages(TEST_MESSAGE_COUNT);
    for msg in &test_messages {
        fixture.insert_row(&pool, msg).await;
    }
    pool.close().await;

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "test_consumer".try_into().unwrap();

    let mut received: Vec<DatabaseRecord> = Vec::new();
    let mut header_timestamps: Vec<(u64, u64)> = Vec::new();
    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for msg in polled.messages {
                if let Ok(record) = serde_json::from_slice(&msg.payload) {
                    received.push(record);
                    header_timestamps.push((msg.header.timestamp, msg.header.origin_timestamp));
                }
            }
            if received.len() >= TEST_MESSAGE_COUNT {
                break;
            }
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    assert!(
        received.len() >= TEST_MESSAGE_COUNT,
        "Expected at least {TEST_MESSAGE_COUNT} messages, got {}",
        received.len()
    );

    // Header timestamps are microseconds on the wire. The runtime currently
    // stamps them itself and drops the source's own values, so this guards the
    // unit end to end for the day they get wired through; the plugin-side units
    // are pinned by mysql_source's own unit test.
    let window_end_micros = IggyTimestamp::now().as_micros();
    let window = window_start_micros..=window_end_micros;
    for (i, (timestamp, origin_timestamp)) in header_timestamps.iter().enumerate() {
        assert!(
            window.contains(timestamp),
            "timestamp {timestamp} at record {i} is not microseconds in {window:?}"
        );
        assert!(
            window.contains(origin_timestamp),
            "origin timestamp {origin_timestamp} at record {i} is not microseconds in {window:?}"
        );
    }

    for (i, record) in received.iter().enumerate() {
        assert_eq!(
            record.table_name,
            fixture.table_name(),
            "Table name mismatch at record {i}"
        );
        assert_eq!(
            record.operation_type, "SELECT",
            "Operation type mismatch at record {i}"
        );
        assert_eq!(
            record.data, test_messages[i],
            "Message data mismatch at record {i}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn bare_payload_source_omits_metadata_envelope(
    harness: &TestHarness,
    fixture: MySqlSourceNoMetadataFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    let test_messages = create_test_messages(TEST_MESSAGE_COUNT);
    for msg in &test_messages {
        fixture.insert_row(&pool, msg).await;
    }
    pool.close().await;

    let received: Vec<serde_json::Value> =
        poll_json_messages(harness, "test_consumer", TEST_MESSAGE_COUNT).await;

    assert!(
        received.len() >= TEST_MESSAGE_COUNT,
        "Expected at least {TEST_MESSAGE_COUNT} messages, got {}",
        received.len()
    );

    for (i, payload) in received.iter().enumerate() {
        let object = payload
            .as_object()
            .unwrap_or_else(|| panic!("Record {i} is not a JSON object: {payload}"));
        assert!(
            !object.contains_key("table_name") && !object.contains_key("operation_type"),
            "Record {i} should be a bare column map with no metadata envelope, got {payload}"
        );
        assert_eq!(
            object["id"].as_u64(),
            Some(test_messages[i].id),
            "Bare-payload id mismatch at record {i}"
        );
        assert_eq!(
            object["name"].as_str(),
            Some(test_messages[i].name.as_str()),
            "Bare-payload name mismatch at record {i}"
        );
        assert_eq!(
            object["active"].as_bool(),
            Some(test_messages[i].active),
            "Bare-payload active mismatch at record {i}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn raw_rows_source_produces_raw_messages_to_iggy(
    harness: &TestHarness,
    fixture: MySqlSourceRawFixture,
) {
    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    let payloads: Vec<Vec<u8>> = vec![
        b"hello world".to_vec(),
        vec![0x00, 0x01, 0x02, 0xFF, 0xFE],
        serde_json::to_vec(&serde_json::json!({"key": "value", "number": 42}))
            .expect("Failed to serialize json"),
    ];

    for (id, payload) in (1..).zip(&payloads) {
        fixture.insert_payload(&pool, id, payload).await;
    }
    pool.close().await;

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "test_consumer".try_into().unwrap();

    let mut received: Vec<Vec<u8>> = Vec::new();
    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for msg in polled.messages {
                received.push(msg.payload.to_vec());
            }
            if received.len() >= TEST_MESSAGE_COUNT {
                break;
            }
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    assert!(
        received.len() >= TEST_MESSAGE_COUNT,
        "Expected at least {TEST_MESSAGE_COUNT} messages, got {}",
        received.len()
    );

    for (i, payload) in received.iter().enumerate() {
        assert_eq!(payload, &payloads[i], "Payload mismatch at index {i}");
    }
}

/// A `payload_column` that no column matches must fail the table rather than
/// silently serializing the whole row: the stream is configured as `raw`, so the
/// fallback would publish a JSON envelope carrying a base64 rendering of the very
/// blob the consumer expects verbatim.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn missing_payload_column_source_produces_no_messages(
    harness: &TestHarness,
    fixture: MySqlSourceMissingPayloadColumnAtStartupFixture,
) {
    assert_missing_payload_publishes_nothing(
        harness,
        &fixture,
        "payload_column 'missing_payload' not found on table",
    )
    .await;
}

/// A `custom_query` skips the schema check, so the row loop is what has to refuse a
/// result set without the payload column.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn missing_payload_column_in_a_custom_query_produces_no_messages(
    harness: &TestHarness,
    fixture: MySqlSourceMissingPayloadColumnAtPollFixture,
) {
    assert_missing_payload_publishes_nothing(
        harness,
        &fixture,
        "payload_column 'missing_payload' not present in the result set",
    )
    .await;
}

async fn assert_missing_payload_publishes_nothing<const CUSTOM_QUERY: bool>(
    harness: &TestHarness,
    fixture: &MySqlSourceMissingPayloadColumnFixture<CUSTOM_QUERY>,
    diagnostic: &str,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for id in 1..=i32::try_from(TEST_MESSAGE_COUNT).unwrap() {
        fixture.insert_payload(&pool, id, b"hello world").await;
    }

    assert!(
        wait_for_log(harness, diagnostic).await,
        "Expected the source to report: {diagnostic}"
    );
    let received = count_published_messages(harness, "missing_payload_consumer").await;
    assert_eq!(
        received, 0,
        "Expected no messages when payload_column is absent from the result set, got {received}"
    );

    // The rows stay in MySQL so the operator can fix the config and replay them.
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Rows must be left untouched when the table fails to process"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn json_direct_rows_source_produces_json_messages_to_iggy(
    harness: &TestHarness,
    fixture: MySqlSourceJsonDirectFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    let json_payloads: Vec<serde_json::Value> = vec![
        serde_json::json!({"name": "Alice", "score": 100}),
        serde_json::json!({"items": ["a", "b", "c"]}),
        serde_json::json!({"nested": {"deep": {"value": 42}}}),
    ];

    for (id, payload) in (1..).zip(&json_payloads) {
        fixture.insert_json(&pool, id, payload).await;
    }
    pool.close().await;

    let received: Vec<serde_json::Value> =
        poll_json_messages(harness, "test_consumer", TEST_MESSAGE_COUNT).await;

    assert!(
        received.len() >= TEST_MESSAGE_COUNT,
        "Expected at least {TEST_MESSAGE_COUNT} messages, got {}",
        received.len()
    );

    for (i, payload) in received.iter().enumerate() {
        assert_eq!(
            payload, &json_payloads[i],
            "JSON payload mismatch at index {i}"
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn delete_after_read_source_removes_rows_after_producing(
    harness: &TestHarness,
    fixture: MySqlSourceDeleteFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..i32::try_from(TEST_MESSAGE_COUNT).unwrap() {
        fixture.insert_row(&pool, &format!("row_{i}"), i * 10).await;
    }

    let received: Vec<serde_json::Value> =
        poll_json_messages(harness, "test_consumer", TEST_MESSAGE_COUNT).await;

    assert!(
        received.len() >= TEST_MESSAGE_COUNT,
        "Expected at least {TEST_MESSAGE_COUNT} messages, got {}",
        received.len()
    );

    let mut final_count = -1i64;
    for _ in 0..POLL_ATTEMPTS {
        final_count = fixture.count_rows(&pool).await;
        if final_count == 0 {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert_eq!(
        final_count, 0,
        "Expected 0 rows after delete_after_read, got {final_count}"
    );

    pool.close().await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn delete_after_read_replay_spares_row_that_reused_a_delivered_key(
    harness: &mut TestHarness,
    fixture: MySqlSourceReusedKeyDeleteFixture,
) {
    replay_spares_row_that_reused_a_delivered_key(harness, &fixture).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn queue_custom_query_replay_spares_row_that_reused_a_delivered_key(
    harness: &mut TestHarness,
    fixture: MySqlSourceReusedKeyQueueFixture,
) {
    replay_spares_row_that_reused_a_delivered_key(harness, &fixture).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn computed_tracking_column_with_delete_after_read_fails_startup(
    harness: &TestHarness,
    fixture: MySqlSourceComputedTrackingDeleteAtStartupFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "computed_startup_consumer").await;
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected every row to remain in MySQL, found {remaining}"
    );
    // open() errors reach the runtime only as a status code, so the reason is not
    // logged. The fixture's query passes every other startup check.
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    assert!(
        format!("{stdout}{stderr}").contains("Plugin initialization failed"),
        "Expected the connector to refuse to start"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn computed_tracking_column_with_delete_after_read_disables_a_late_table(
    harness: &TestHarness,
    fixture: MySqlSourceComputedTrackingDeleteAtPollFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    MySqlSourceComputedTrackingDeleteAtPollFixture::create_table(&pool)
        .await
        .expect("Failed to create table");
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "computed_poll_consumer").await;
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected every row to remain in MySQL, found {remaining}"
    );
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("tracking_column 'cursor_key' is not a column of table"),
        "Expected the first staged cleanup to reject the computed tracking column"
    );
    assert!(
        logs.contains("Table disabled until restart"),
        "Expected the table to be disabled, since the query cannot correct itself"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn wrong_processed_column_with_custom_query_fails_startup(
    harness: &TestHarness,
    fixture: MySqlSourceWrongProcessedColumnAtStartupFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }
    pool.close().await;

    let received = count_published_messages(harness, "wrong_processed_startup_consumer").await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    assert!(
        format!("{stdout}{stderr}").contains("Plugin initialization failed"),
        "Expected the connector to refuse to start"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn wrong_processed_column_with_custom_query_disables_a_late_table(
    harness: &TestHarness,
    fixture: MySqlSourceWrongProcessedColumnAtPollFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    MySqlSourceWrongProcessedColumnAtPollFixture::create_table(&pool)
        .await
        .expect("Failed to create table");
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }
    pool.close().await;

    let received = count_published_messages(harness, "wrong_processed_poll_consumer").await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("processed_column 'processed' not found on table"),
        "Expected the late table's check to name the missing column"
    );
    assert!(
        logs.contains("Table disabled until restart"),
        "Expected the table to be disabled before anything was published"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn delete_after_read_on_a_table_that_cascades_fails_startup(
    harness: &TestHarness,
    _fixture: MySqlSourceCascadeAtStartupFixture,
) {
    assert!(
        wait_for_log(
            harness,
            "delete_after_read on table 'test_customers' also deletes or changes unread rows of \
             table 'test_orders'"
        )
        .await,
        "Expected open() to refuse the cascade and name both tables"
    );
    assert!(
        wait_for_log(harness, "Plugin initialization failed").await,
        "Expected the connector to refuse to start"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn delete_after_read_on_a_table_a_configured_child_restricts_fails_startup(
    harness: &TestHarness,
    _fixture: MySqlSourceRestrictFixture,
) {
    assert!(
        wait_for_log(
            harness,
            "delete_after_read on table 'test_customers' fails while table 'test_orders' holds \
             an unread row"
        )
        .await,
        "Expected open() to refuse the restrictive key and name both tables"
    );
    assert!(
        wait_for_log(harness, "Plugin initialization failed").await,
        "Expected the connector to refuse to start"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn inclusive_offset_query_publishes_each_row_once(
    harness: &TestHarness,
    fixture: MySqlSourceInclusiveOffsetFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture
        .create_table_with_rows(&pool, TEST_MESSAGE_COUNT)
        .await;
    pool.close().await;

    // The whole window, so idle polls that publish the cursor row again are counted.
    let received: Vec<serde_json::Value> =
        poll_json_messages(harness, "inclusive_offset_consumer", usize::MAX).await;
    let ids: Vec<u64> = received
        .iter()
        .filter_map(|row| row["id"].as_u64())
        .collect();

    let expected: Vec<u64> = (1..=u64::try_from(TEST_MESSAGE_COUNT).unwrap()).collect();
    assert_eq!(
        ids, expected,
        "Expected every row exactly once, the row at the saved offset was published again"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn delete_after_read_stops_the_parent_once_a_late_table_references_it(
    harness: &TestHarness,
    fixture: MySqlSourceCascadeAtPollFixture,
) {
    // The first delete verifies the parent and caches that, so only a late table that
    // resets the cache gets the second parent row checked again.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    MySqlSourceCascadeAtPollFixture::create_parent(&pool)
        .await
        .expect("Failed to create parent table");
    fixture.insert_parent(&pool, 1).await;
    let mut first_deleted = false;
    for _ in 0..POLL_ATTEMPTS {
        if fixture.count_rows(&pool).await == 0 {
            first_deleted = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(first_deleted, "Expected the first parent row to be deleted");

    MySqlSourceCascadeAtPollFixture::create_child(&pool, "SET NULL")
        .await
        .expect("Failed to create child table");
    fixture.insert_parent(&pool, 2).await;

    let received = count_published_messages(harness, "cascade_poll_consumer").await;
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        received, 1,
        "Expected only the parent row read before the child existed, got {received}"
    );
    assert_eq!(remaining, 1, "Expected the second parent row to stay");
    assert!(
        wait_for_log(harness, "Table disabled until restart").await,
        "Expected the parent table to be disabled"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn delete_after_read_rolls_back_once_a_cascade_appears_while_the_parent_is_trusted(
    harness: &TestHarness,
    fixture: MySqlSourceLateForeignKeyFixture,
) {
    // The first delete verifies the parent and caches that for a minute, so only the
    // check inside the cleanup transaction sees the foreign key added after it.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.insert_parent(&pool, 1).await;
    let mut first_deleted = false;
    for _ in 0..POLL_ATTEMPTS {
        if fixture.count_rows(&pool).await == 0 {
            first_deleted = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(first_deleted, "Expected the first parent row to be deleted");

    fixture.add_foreign_key(&pool).await;
    fixture.insert_parent(&pool, 2).await;

    assert!(
        wait_for_log(
            harness,
            "delete_after_read on table 'test_customers' also deletes or changes unread rows \
             of table 'test_orders'"
        )
        .await,
        "Expected the cleanup to name both tables"
    );
    assert!(
        wait_for_log(harness, "Failed to mark or delete 1 delivered row(s)").await,
        "Expected the cleanup transaction to fail rather than the cached check"
    );
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;
    assert_eq!(remaining, 1, "Expected the second parent row to stay");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn processed_column_on_a_table_that_cascades_its_updates_fails_startup(
    harness: &TestHarness,
    _fixture: MySqlSourceUpdateCascadeFixture,
) {
    assert!(
        wait_for_log(
            harness,
            "processed_column 'is_processed' on table 'test_parents' also changes unread rows \
             of table 'test_children'"
        )
        .await,
        "Expected open() to refuse the update cascade and name both tables"
    );
    assert!(
        wait_for_log(harness, "Plugin initialization failed").await,
        "Expected the connector to refuse to start"
    );
}

/// Polls for the whole attempt budget, so a connector that should publish nothing
/// gets every chance to publish something.
async fn count_published_messages(harness: &TestHarness, consumer: &str) -> usize {
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer = Consumer::new(consumer.try_into().unwrap());
    let client = harness.root_client().await.unwrap();
    let mut received = 0usize;
    let mut observed = false;
    let mut last_error = None;
    for _ in 0..POLL_ATTEMPTS {
        match client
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
            Ok(polled) => {
                observed = true;
                received += polled.messages.len();
            }
            Err(error) => last_error = Some(error),
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(
        observed,
        "Every Iggy poll failed, last error: {last_error:?}"
    );
    received
}

async fn wait_for_log(harness: &TestHarness, expected: &str) -> bool {
    for _ in 0..POLL_ATTEMPTS {
        let (stdout, stderr) = harness
            .connectors_runtime()
            .expect("connectors runtime should be running")
            .collect_logs();
        if stdout.contains(expected) || stderr.contains(expected) {
            return true;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    false
}

/// Decodes the JSON messages published until `expected` have arrived or the poll
/// attempts run out.
async fn poll_json_messages<T: DeserializeOwned>(
    harness: &TestHarness,
    consumer: &str,
    expected: usize,
) -> Vec<T> {
    poll_published_messages(harness, consumer, Some(expected))
        .await
        .iter()
        .filter_map(|msg| serde_json::from_slice(&msg.payload).ok())
        .collect()
}

/// The messages published until `expected` have arrived or the poll attempts run out.
/// `None` reads for the whole window, so a late replay is counted too.
async fn poll_published_messages(
    harness: &TestHarness,
    consumer: &str,
    expected: Option<usize>,
) -> Vec<IggyMessage> {
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer = Consumer::new(consumer.try_into().unwrap());
    let client = harness.root_client().await.unwrap();
    let mut received = Vec::new();
    for _ in 0..POLL_ATTEMPTS {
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
            if expected.is_some_and(|expected| received.len() >= expected) {
                break;
            }
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    received
}

const REUSED_KEY_CONSUMER: &str = "reused_key_consumer";

async fn replay_spares_row_that_reused_a_delivered_key<const QUEUE_QUERY: bool>(
    harness: &mut TestHarness,
    fixture: &MySqlSourceReusedKeyFixture<QUEUE_QUERY>,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    // The batch is delivered but its delete fails, so the saved state keeps the
    // cleanup and the restart below replays it, as after a crash mid-cleanup.
    fixture.block_deletes(&pool).await;
    fixture
        .replace_rows(
            &pool,
            &[
                ("a", "a-original"),
                ("b", "b-original"),
                ("c", "c-original"),
            ],
        )
        .await;

    let received: Vec<serde_json::Value> =
        poll_json_messages(harness, REUSED_KEY_CONSUMER, 3).await;
    assert_eq!(
        received.len(),
        3,
        "Expected the 3 original rows to be published"
    );

    assert!(
        wait_for_log(harness, "Failed to mark or delete").await,
        "Expected the blocked delete to leave the cleanup pending"
    );

    harness
        .server_mut()
        .stop_dependents()
        .expect("Failed to stop connectors");

    // `b` keeps its key but gets a new `seq`, so it is a row the connector has not read.
    fixture.allow_deletes(&pool).await;
    fixture.replace_rows(&pool, &[("b", "b-replacement")]).await;

    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("Failed to restart connectors");

    // Read for the whole window, so a lost checkpoint that publishes the originals
    // again shows up next to the replacement.
    let after_restart: Vec<serde_json::Value> =
        poll_json_messages(harness, REUSED_KEY_CONSUMER, usize::MAX).await;
    let names: Vec<&str> = after_restart
        .iter()
        .filter_map(|row| row["name"].as_str())
        .collect();

    let originals_deleted =
        !fixture.has_row(&pool, "a").await && !fixture.has_row(&pool, "c").await;
    pool.close().await;

    assert!(
        originals_deleted,
        "Expected the restored cleanup to delete the delivered rows 'a' and 'c'"
    );
    assert_eq!(
        names,
        ["b-replacement"],
        "Expected only the replacement after the restart: the originals were published \
         again, or the replayed cleanup deleted the replacement before it was read"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn processed_column_source_marks_rows_after_producing(
    harness: &TestHarness,
    fixture: MySqlSourceMarkFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..i32::try_from(TEST_MESSAGE_COUNT).unwrap() {
        fixture.insert_row(&pool, &format!("row_{i}"), i * 10).await;
    }

    // One query: the connector is already marking rows, so separate processed and
    // unprocessed counts can see the same row twice.
    let initial_count = fixture.count_rows(&pool).await;
    assert_eq!(
        initial_count,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected {TEST_MESSAGE_COUNT} total rows before processing, got {initial_count}"
    );

    let received: Vec<serde_json::Value> =
        poll_json_messages(harness, "test_consumer", TEST_MESSAGE_COUNT).await;

    assert!(
        received.len() >= TEST_MESSAGE_COUNT,
        "Expected at least {TEST_MESSAGE_COUNT} messages, got {}",
        received.len()
    );

    let mut final_unprocessed = -1i64;
    let mut final_processed = -1i64;
    for _ in 0..POLL_ATTEMPTS {
        final_unprocessed = fixture.count_unprocessed(&pool).await;
        final_processed = fixture.count_processed(&pool).await;
        if final_unprocessed == 0 && final_processed == i64::try_from(TEST_MESSAGE_COUNT).unwrap() {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert_eq!(
        final_unprocessed, 0,
        "Expected 0 unprocessed rows after processing, got {final_unprocessed}"
    );
    assert_eq!(
        final_processed,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected {TEST_MESSAGE_COUNT} processed rows after processing, got {final_processed}"
    );

    let total_count = fixture.count_rows(&pool).await;
    assert_eq!(
        total_count,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Rows should not be deleted, expected {TEST_MESSAGE_COUNT}, got {total_count}"
    );

    pool.close().await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn state_persists_across_connector_restart(
    harness: &mut TestHarness,
    fixture: MySqlSourceJsonFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    let first_batch = create_test_messages(TEST_MESSAGE_COUNT);
    for msg in &first_batch {
        fixture.insert_row(&pool, msg).await;
    }

    let received_before: Vec<DatabaseRecord> =
        poll_json_messages(harness, "state_test_consumer", TEST_MESSAGE_COUNT).await;
    assert_eq!(received_before.len(), TEST_MESSAGE_COUNT);

    harness
        .server_mut()
        .stop_dependents()
        .expect("Failed to stop connectors");

    let both_batches = create_test_messages(TEST_MESSAGE_COUNT * 2);
    for msg in &both_batches[TEST_MESSAGE_COUNT..] {
        fixture.insert_row(&pool, msg).await;
    }

    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("Failed to restart connectors");
    sleep(Duration::from_secs(2)).await;

    let received_after: Vec<DatabaseRecord> =
        poll_json_messages(harness, "state_test_consumer", TEST_MESSAGE_COUNT).await;
    assert_eq!(received_after.len(), TEST_MESSAGE_COUNT);

    for record in &received_after {
        assert!(
            record.data.id > TEST_MESSAGE_COUNT as u64,
            "After restart, got ID {} from first batch",
            record.data.id
        );
    }

    pool.close().await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn descending_custom_query_publishes_nothing_and_leaves_rows_in_place(
    harness: &TestHarness,
    fixture: MySqlSourceDescendingQueryFixture,
) {
    // A custom query ordered DESC returns readable rows whose tracking values
    // decrease. Taking the last row's value as the cursor would move it backwards
    // and skip every row above it, so the connector must abandon the cycle: nothing
    // is published, and the rows stay in MySQL to be picked up once the query is
    // corrected.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    // One transaction, so no poll can read a lone row, which is trivially in order.
    let names: Vec<String> = (0..TEST_MESSAGE_COUNT)
        .map(|i| format!("row_{i}"))
        .collect();
    fixture.insert_rows(&pool, &names).await;

    let received = count_published_messages(harness, "descending_consumer").await;

    assert_eq!(
        received, 0,
        "Expected no messages from a descending custom query, got {received}"
    );

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected all {TEST_MESSAGE_COUNT} rows to remain in MySQL, found {remaining}"
    );

    // Both assertions above also hold when the connector never starts, so pin down
    // that the rows were fetched and then rejected: only the guard names the column
    // and the pair of values that decreased.
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("rows arrived out of order by tracking_column 'id'"),
        "Expected the ordering guard to reject the descending batch, not open() to fail"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn custom_query_that_writes_is_rejected_and_leaves_rows_in_place(
    harness: &TestHarness,
    fixture: MySqlSourceWritingQueryFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_rows(&pool, TEST_MESSAGE_COUNT).await;

    // The rows also survive when the query never runs, so wait for MySQL to refuse it.
    let mut refused = false;
    for _ in 0..POLL_ATTEMPTS {
        let (stdout, stderr) = harness
            .connectors_runtime()
            .expect("connectors runtime should be running")
            .collect_logs();
        if format!("{stdout}{stderr}")
            .contains("Cannot execute statement in a READ ONLY transaction")
        {
            refused = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected all {TEST_MESSAGE_COUNT} rows to survive the poll, found {remaining}"
    );
    assert!(refused, "Expected MySQL to refuse the writing custom_query");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn descending_computed_tracking_column_publishes_nothing_and_leaves_rows_in_place(
    harness: &TestHarness,
    fixture: MySqlSourceComputedTrackingFixture,
) {
    // The tracking column is an alias the query computes, so it has no
    // information_schema row and the comparison order can only come from the type
    // MySQL reports for it in the result set.
    //
    // The ids are chosen so that only the typed reading catches the reversal:
    // descending gives 100 then 99, which decreases numerically but *increases* by
    // collation, so a comparison that has to satisfy both readings lets the batch
    // through and strands row 99. Consecutive ids would not isolate this - 9 then 8
    // decreases under both.
    const IDS: [i32; 2] = [99, 100];

    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    // One transaction, so no poll can read a lone row, which is trivially in order.
    fixture.insert_rows(&pool, &IDS).await;

    let received = count_published_messages(harness, "computed_tracking_consumer").await;

    assert_eq!(
        received, 0,
        "Expected no messages from a descending computed tracking column, got {received}"
    );

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;
    assert_eq!(
        remaining,
        i64::try_from(IDS.len()).unwrap(),
        "Expected all {} rows to remain in MySQL, found {remaining}",
        IDS.len()
    );

    // The alias has no information_schema row, so a batch reaching the guard at all
    // means the result set supplied the comparison order. A failed open() would
    // satisfy both assertions above without any of that happening.
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("rows arrived out of order by tracking_column 'tracking_id'"),
        "Expected the ordering guard to reject the descending batch, not open() to fail"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn text_tracking_column_keeps_reading_values_below_the_numeric_maximum(
    harness: &TestHarness,
    fixture: MySqlSourceTextTrackingFixture,
) {
    // `code` is a VARCHAR, so MySQL orders it by collation: '100' sorts before '2'
    // and the largest value is '5'. Writing the offset into the query as a bare
    // number makes MySQL convert the column and the literal to a double, filtering
    // numerically while ORDER BY sorts by collation, which walks the cursor up to
    // the numeric maximum '100'. A later '7' is then below that filter forever,
    // even though it sorts after '5' and has never been read.
    const SEEDED: [&str; 6] = ["1", "2", "5", "10", "42", "100"];
    const LATE: &str = "7";

    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    // Seeded in one transaction: the codes are not in collation order, so a poll
    // landing between separate inserts would rightly strand the later ones below
    // its cursor, which is the hazard this test is not about.
    fixture.insert_rows(&pool, &SEEDED).await;

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "text_tracking_consumer".try_into().unwrap();

    let mut seen: Vec<String> = Vec::new();
    let mut inserted_late = false;
    let mut late_seen = false;

    for _ in 0..(POLL_ATTEMPTS * 2) {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 50,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for message in polled.messages {
                if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&message.payload)
                    && let Some(code) = json.get("code").and_then(|code| code.as_str())
                {
                    seen.push(code.to_string());
                }
            }
        }

        // '7' sorts after the collation maximum '5' but sits below the numeric
        // maximum '100', so it is only reachable while the filter stays lexical.
        // It goes in once the seeded rows have been read, so the cursor has
        // already had every chance to climb.
        if !inserted_late && SEEDED.iter().all(|code| seen.iter().any(|s| s == code)) {
            fixture.insert_row(&pool, LATE).await;
            inserted_late = true;
        }
        if inserted_late && seen.iter().any(|code| code == LATE) {
            late_seen = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    pool.close().await;
    assert!(
        inserted_late,
        "Expected every seeded code to be published before inserting '{LATE}', got {seen:?}"
    );
    assert!(
        late_seen,
        "Row '{LATE}' was never published: the offset filter compared numerically \
         while MySQL ordered by collation, so it is stranded below the cursor. Saw {seen:?}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn first_fetch_on_an_aliased_text_cursor_filters_by_the_prepared_type(
    harness: &TestHarness,
    fixture: MySqlSourceAliasedTextTrackingFixture,
) {
    // The alias has no information_schema row. Filtered as a number, `code > 0`
    // would drop '0abc' while ORDER BY sorts it before '500', stranding it below the
    // cursor. Both codes arriving shows the first filter was quoted.
    //
    // There is a filter on the first poll at all only because the connector's sample
    // config.toml, which source.toml points config_dir at, sets initial_offset = "0";
    // the fixture cannot set it, since the env layer parses a numeric string as a
    // number and fails plugin init. Without it the poll is unfiltered, both rows
    // publish in one batch, and the log assertion below is what fails.
    const BELOW_THE_NUMERIC_FILTER: &str = "0abc";
    const ABOVE_IT: &str = "500";

    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for code in [BELOW_THE_NUMERIC_FILTER, ABOVE_IT] {
        fixture.insert_row(&pool, code).await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "stale_kind_consumer".try_into().unwrap();

    let mut seen: BTreeSet<String> = BTreeSet::new();
    for _ in 0..(POLL_ATTEMPTS * 2) {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for message in polled.messages {
                if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&message.payload)
                    && let Some(code) = json.get("code").and_then(|code| code.as_str())
                {
                    seen.insert(code.to_string());
                }
            }
        }
        if seen.len() >= 2 {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    pool.close().await;

    assert!(
        seen.contains(BELOW_THE_NUMERIC_FILTER),
        "Row '{BELOW_THE_NUMERIC_FILTER}' was never published: the first batch was published \
         under a numeric filter the column does not sort by, which parked the cursor at \
         '{ABOVE_IT}'. Saw {seen:?}"
    );
    assert!(
        seen.contains(ABOVE_IT),
        "Row '{ABOVE_IT}' was never published, so the table stopped rather than rebuilding \
         its query from the type the result set reported. Saw {seen:?}"
    );

    // The discard fallback would also deliver both rows, so only its absence shows
    // the prepared query resolved the type first.
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        !logs.contains(
            "tracking_column 'cursor_code' type differs from the one detected at startup"
        ),
        "Expected the prepared query to resolve the type before the first filter"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn custom_query_aliasing_the_tracking_column_publishes_nothing_and_stays_disabled(
    harness: &TestHarness,
    fixture: MySqlSourceAliasedTrackingFixture,
) {
    // `SELECT id AS row_id` returns no `id`, so no row can yield a cursor. Publishing
    // the batch anyway would emit every row and leave the offset unset, replaying the
    // same result set on every poll. The query cannot correct itself, so the table is
    // disabled: rows inserted later must not be published either.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let mut received = count_published_messages(harness, "aliased_tracking_consumer").await;
    // A table that merely skipped a cycle would pick these up, a disabled one stays silent.
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("late_{i}")).await;
    }
    received += count_published_messages(harness, "aliased_tracking_consumer").await;

    let expected_rows = i64::try_from(TEST_MESSAGE_COUNT * 2).unwrap();
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        received, 0,
        "Expected no messages from a query that does not project the tracking column, \
         got {received}"
    );
    assert_eq!(
        remaining, expected_rows,
        "Expected all {expected_rows} rows to remain in MySQL, found {remaining}"
    );

    // Publishing nothing is also what a per-row rejection would produce, so pin down
    // which check fired: only the result-set check can name the columns the query
    // returned, and only it disables the table.
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("the result set has no column 'id'"),
        "Expected the result-set check to reject the batch and name the tracking column"
    );
    assert!(
        logs.contains("row_id, name"),
        "Expected the error to list the columns the query actually returned"
    );
    assert!(
        logs.contains("Table disabled until restart"),
        "Expected the table to be disabled rather than retried, since the query cannot \
         correct itself"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn null_tracking_value_publishes_nothing_until_the_row_is_repaired(
    harness: &TestHarness,
    fixture: MySqlSourceNullTrackingFixture,
) {
    // A NULL tracking value yields no cursor, so the batch must fail before anything
    // is published. Unlike a query that cannot project the column, the row itself can
    // be fixed, so the table stays enabled: once the values are backfilled every row
    // must arrive, which is also what proves the offset never moved while it stalled.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "null_tracking_consumer").await;
    assert_eq!(
        received, 0,
        "Expected no messages while every tracking value is NULL, got {received}"
    );

    fixture.backfill_tracking_values(&pool).await;

    let repaired = count_published_messages(harness, "null_tracking_consumer").await;
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    // At-least-once, so a repaired row may arrive more than once. What the assertion
    // is for is that the rows arrive at all, without restarting the connector: the
    // table was never disabled, and the offset never moved past rows it had not
    // published. The zero above is what makes the pair discriminating.
    assert!(
        repaired >= TEST_MESSAGE_COUNT,
        "Expected all {TEST_MESSAGE_COUNT} rows once the tracking values were repaired, \
         got {repaired}: the table was disabled, or the offset advanced past rows that \
         were never published"
    );
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected all {TEST_MESSAGE_COUNT} rows to remain in MySQL, found {remaining}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn timestamp_tracking_column_resumes_from_the_cursor_it_published(
    harness: &TestHarness,
    fixture: MySqlSourceTimestampTrackingFixture,
) {
    // MySQL prefix-parses the ` UTC` a TIMESTAMP cursor used to carry, so the second
    // wave arrives whichever way the connector renders it and this test does not
    // discriminate that fix: the DML path in
    // `timestamp_primary_key_deletes_the_rows_it_published` does. What is pinned here
    // is the payload keeping chrono's own rendering, trailing zone and all, since that
    // is the published wire format and must not move when the cursor rendering does,
    // plus TIMESTAMP tracking carrying across a cursor boundary at all.
    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..TEST_MESSAGE_COUNT {
        fixture
            .insert_row(&pool, i64::try_from(i).unwrap(), &format!("row_{i}"))
            .await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "timestamp_tracking_consumer".try_into().unwrap();

    let mut received: Vec<serde_json::Value> = Vec::new();
    let mut names: BTreeSet<String> = BTreeSet::new();
    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for msg in polled.messages {
                if let Ok(record) = serde_json::from_slice::<serde_json::Value>(&msg.payload) {
                    if let Some(name) = record["data"]["name"].as_str() {
                        names.insert(name.to_string());
                    }
                    received.push(record);
                }
            }
        }
        if names.len() >= TEST_MESSAGE_COUNT {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert_eq!(
        names.len(),
        TEST_MESSAGE_COUNT,
        "Expected the first {TEST_MESSAGE_COUNT} rows before the cursor is exercised, got {names:?}"
    );

    // Every one of these sits above the cursor the first wave left behind, so they
    // are reachable only through the offset literal the connector wrote from it.
    for i in TEST_MESSAGE_COUNT..TEST_MESSAGE_COUNT * 2 {
        fixture
            .insert_row(&pool, i64::try_from(i).unwrap(), &format!("row_{i}"))
            .await;
    }

    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for msg in polled.messages {
                if let Ok(record) = serde_json::from_slice::<serde_json::Value>(&msg.payload) {
                    if let Some(name) = record["data"]["name"].as_str() {
                        names.insert(name.to_string());
                    }
                    received.push(record);
                }
            }
        }
        if names.len() >= TEST_MESSAGE_COUNT * 2 {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    // Counting distinct rows rather than messages: delivery is at-least-once, so a
    // replay is allowed, but a row stranded below a cursor that did not parse is not.
    assert_eq!(
        names.len(),
        TEST_MESSAGE_COUNT * 2,
        "Expected every row across the cursor boundary, got {names:?}"
    );
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT * 2).unwrap(),
        "Expected all {} rows to remain in MySQL, found {remaining}",
        TEST_MESSAGE_COUNT * 2
    );

    for (i, record) in received.iter().enumerate() {
        let updated_at = record["data"]["updated_at"]
            .as_str()
            .unwrap_or_else(|| panic!("record {i} carries no updated_at: {record}"));
        assert!(
            updated_at.ends_with(" UTC"),
            "record {i} published '{updated_at}': the payload rendering is the wire format \
             every existing deployment already parses, and only the cursor changes"
        );
    }
}

#[tokio::test]
async fn row_a_queue_query_skipped_is_read_after_switching_to_the_built_in_query() {
    let fixture = MySqlSourceQueueSwitchFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_row(&pool, 1, "pending").await;
    fixture.insert_row(&pool, 2, "ready").await;
    pool.close().await;

    let queue = "SELECT * FROM $table WHERE status = 'ready' AND is_processed = FALSE \
                 ORDER BY id LIMIT $limit";
    let mut source = fixture.source(Some(queue), None);
    source.open().await.expect("Failed to open source");
    let first = source.poll().await.expect("Failed to poll");
    assert_eq!(first.messages.len(), 1, "Expected only the ready row");
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .expect("Failed to acknowledge the batch");
    // The next poll runs the mark and returns the state without its cleanup.
    let retired = source.poll().await.expect("Failed to poll");
    source.close().await.expect("Failed to close source");

    let retired = retired
        .state
        .expect("Expected the poll that ran the mark to return the state");
    let mut restarted = fixture.source(None, Some(retired));
    restarted.open().await.expect("Failed to reopen source");
    let second = restarted.poll().await.expect("Failed to poll");
    restarted.close().await.expect("Failed to close source");

    assert_eq!(
        second.messages.len(),
        1,
        "Expected the row the queue skipped, not a cursor past it"
    );
    let second: serde_json::Value = serde_json::from_slice(&second.messages[0].payload).unwrap();
    assert_eq!(second["data"]["id"], 1);
}

#[tokio::test]
async fn offsets_dropped_by_an_idle_queue_query_stay_dropped_after_a_restart() {
    let fixture = MySqlSourceQueueSwitchFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_row(&pool, 100, "ready").await;

    let queue = "SELECT * FROM $table WHERE status = 'ready' AND is_processed = FALSE \
                 ORDER BY id LIMIT $limit";
    let mut saved: Option<ConnectorState> = None;
    let mut delivered = Vec::new();
    for query in [None, Some(queue), None] {
        if query.is_some() {
            // Below the saved offset, and not ready, so the queue publishes nothing.
            fixture.insert_row(&pool, 40, "pending").await;
        }
        let restored = saved.as_ref().map(|state| ConnectorState(state.0.clone()));
        let mut source = fixture.source(query, restored);
        source.open().await.expect("Failed to open source");
        let mut ids = Vec::new();
        // The first poll reads or saves the dropped offsets, the second retires a mark.
        for _ in 0..2 {
            let polled = source.poll().await.expect("Failed to poll");
            for message in &polled.messages {
                let record: serde_json::Value = serde_json::from_slice(&message.payload).unwrap();
                ids.push(record["data"]["id"].as_i64().expect("Expected an id"));
            }
            // Like the runtime, which keeps the last save when a poll returns no state.
            saved = polled.state.or(saved);
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("Failed to acknowledge the batch");
        }
        source.close().await.expect("Failed to close source");
        delivered.push(ids);
    }
    pool.close().await;

    assert_eq!(
        delivered,
        [vec![100], vec![], vec![40]],
        "Expected the built-in query to read the row below the dropped offset"
    );
}

/// Delivers row 100 under a numeric cursor, retypes the cursor column while the source
/// runs, and inserts `new_row`, which the numeric filter `id > 100` does not return.
async fn source_with_retyped_cursor(
    fixture: &MySqlSourceQueueSwitchFixture,
    pool: &Pool<MySql>,
    new_type: &str,
    new_row: &str,
) -> MySqlSource {
    fixture.create_table(pool).await;
    fixture.insert_row(pool, 100, "ready").await;
    let mut source = fixture.source(None, None);
    source.open().await.expect("Failed to open source");
    assert_eq!(poll_idle_source(&source).await, 1, "Expected row 100");

    let table = fixture.table_name();
    for query in [
        format!("ALTER TABLE `{table}` MODIFY id {new_type} NOT NULL"),
        format!("INSERT INTO `{table}` (id, status) VALUES ('{new_row}', 'ready')"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .expect("Failed to retype the cursor column");
    }
    source
}

/// Polls often enough for the idle type recheck to run and its result to be used.
async fn poll_idle_source(source: &MySqlSource) -> usize {
    let mut received = 0;
    for _ in 0..25 {
        let polled = source.poll().await.expect("Failed to poll");
        received += polled.messages.len();
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("Failed to acknowledge the batch");
    }
    received
}

#[tokio::test]
async fn numeric_cursor_retyped_to_text_reads_new_rows_without_a_restart() {
    let fixture = MySqlSourceQueueSwitchFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    let mut source = source_with_retyped_cursor(&fixture, &pool, "VARCHAR(40)", "ord_001").await;

    let received = poll_idle_source(&source).await;
    source.close().await.expect("Failed to close source");
    pool.close().await;

    assert_eq!(received, 1, "Expected the row with the text id");
}

#[tokio::test]
async fn numeric_cursor_retyped_to_binary_disables_the_table() {
    let fixture = MySqlSourceQueueSwitchFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    let mut source = source_with_retyped_cursor(&fixture, &pool, "BINARY(16)", "ord_001").await;
    assert_eq!(poll_idle_source(&source).await, 0);

    // A table that was only skipped would publish this row once its type is back.
    let table = fixture.table_name();
    for query in [
        format!("TRUNCATE TABLE `{table}`"),
        format!("ALTER TABLE `{table}` MODIFY id INT NOT NULL"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(&pool)
            .await
            .expect("Failed to restore the cursor column");
    }
    fixture.insert_row(&pool, 101, "ready").await;
    let received = poll_idle_source(&source).await;
    source.close().await.expect("Failed to close source");
    pool.close().await;

    assert_eq!(received, 0, "Expected the table to stay disabled");
}

#[tokio::test]
async fn cleanup_key_from_a_joined_table_publishes_nothing() {
    let fixture = MySqlSourceQueueSwitchFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    // Customer 7 placed order 50, while order 7 is an unread row with the same id.
    fixture.insert_row(&pool, 7, "pending").await;
    fixture.insert_row(&pool, 50, "ready").await;
    for query in [
        "CREATE TABLE customers (id INT PRIMARY KEY, order_id INT NOT NULL)",
        "INSERT INTO customers VALUES (7, 50)",
    ] {
        sqlx::query(query)
            .execute(&pool)
            .await
            .expect("Failed to set up customers");
    }
    pool.close().await;

    let ready_orders = "FROM $table o JOIN customers c ON c.order_id = o.id \
                        WHERE o.status = 'ready' AND o.is_processed = FALSE";
    for (query, expected) in [
        (
            format!("SELECT c.id, o.status {ready_orders} ORDER BY c.id LIMIT $limit"),
            0,
        ),
        (
            format!("SELECT o.id, o.status {ready_orders} ORDER BY o.id LIMIT $limit"),
            1,
        ),
    ] {
        let mut source = fixture.source(Some(&query), None);
        source.open().await.expect("Failed to open source");
        let polled = source.poll().await.expect("Failed to poll");
        source.close().await.expect("Failed to close source");
        assert_eq!(polled.messages.len(), expected, "Unexpected batch: {query}");
        assert_eq!(
            polled.state.is_some(),
            expected > 0,
            "Only a published batch may stage a cleanup: {query}"
        );
    }
}

#[tokio::test]
async fn pending_cleanup_of_a_table_the_user_cannot_read_is_kept_until_access_returns() {
    let fixture = MySqlSourceRevokedTableFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table_and_user(&pool).await;

    let mut source = fixture.source(None);
    source.open().await.expect("Failed to open source");
    // Not acknowledged, so the state still carries the row's cleanup.
    let first = source.poll().await.expect("Failed to poll");
    source.close().await.expect("Failed to close source");
    assert_eq!(first.messages.len(), 1);
    let saved = first.state.expect("A staged batch carries its state").0;

    fixture.revoke(&pool).await;
    let mut hidden = fixture.source(Some(ConnectorState(saved.clone())));
    let refused = hidden.open().await;
    assert!(
        matches!(&refused, Err(Error::InitError(message)) if message.contains("cannot be read")),
        "Expected startup to keep the cleanup and refuse, got {refused:?}"
    );

    fixture.grant(&pool).await;
    let mut restored = fixture.source(Some(ConnectorState(saved)));
    restored.open().await.expect("Failed to reopen source");
    // The restored cleanup runs on the Ack of the empty batch the next poll returns.
    let _: ProducedMessages = restored.poll().await.expect("Failed to poll");
    restored
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .expect("Failed to run the kept cleanup");
    restored.close().await.expect("Failed to close source");
    let processed = fixture.is_processed(&pool).await;
    pool.close().await;
    assert!(processed, "Expected the kept cleanup to mark the row");
}

#[tokio::test]
async fn pending_cleanup_of_a_table_whose_database_was_dropped_is_dropped() {
    // MySQL answers 1049 rather than 1146 here, which is still a dropped table.
    let fixture = MySqlSourceRevokedTableFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    let table = "gone.events";
    for query in [
        "CREATE DATABASE gone".to_string(),
        format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, is_processed BOOLEAN NOT NULL DEFAULT FALSE)"
        ),
        format!("INSERT INTO {table} (id) VALUES (1)"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(&pool)
            .await
            .expect("Failed to set up the table");
    }

    let mut source = fixture.root_source(table, None);
    source.open().await.expect("Failed to open source");
    // Not acknowledged, so the state still carries the row's cleanup.
    let first = source.poll().await.expect("Failed to poll");
    source.close().await.expect("Failed to close source");
    assert_eq!(first.messages.len(), 1);
    let saved = first.state.expect("A staged batch carries its state");

    sqlx::query("DROP DATABASE gone")
        .execute(&pool)
        .await
        .expect("Failed to drop the database");
    pool.close().await;

    let mut restarted = fixture.root_source(table, Some(saved));
    let reopened = restarted.open().await;
    assert!(
        reopened.is_ok(),
        "Expected the cleanup of the dropped table to be dropped, got {reopened:?}"
    );
    restarted.close().await.expect("Failed to close source");
}

#[tokio::test]
async fn timestamp_cursor_survives_a_restart_with_another_url_time_zone() {
    let fixture = MySqlSourceTimestampTrackingFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_row(&pool, 0, "first").await;

    let mut source = fixture.source("?timezone=%2B08:00", fixture.table_name(), None);
    source.open().await.expect("Failed to open source");
    let first = source.poll().await.expect("Failed to poll");
    assert_eq!(first.messages.len(), 1);
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .expect("Failed to acknowledge the batch");
    source.close().await.expect("Failed to close source");

    // One hour later, so a cursor shifted by the eight hours of the first URL skips it.
    fixture.insert_row(&pool, 3600, "second").await;
    pool.close().await;

    let mut restarted = fixture.source("", fixture.table_name(), first.state);
    restarted.open().await.expect("Failed to reopen source");
    let second = restarted.poll().await.expect("Failed to poll");
    restarted.close().await.expect("Failed to close source");

    assert_eq!(
        second.messages.len(),
        1,
        "Expected only the row inserted after the restart"
    );
    let second: serde_json::Value = serde_json::from_slice(&second.messages[0].payload).unwrap();
    assert_eq!(second["data"]["name"], "second");
    let first: serde_json::Value = serde_json::from_slice(&first.messages[0].payload).unwrap();
    assert_eq!(first["data"]["updated_at"], "2023-11-14 22:13:20 UTC");
}

#[tokio::test]
async fn table_respelled_with_its_database_keeps_its_offset_and_message_ids() {
    let fixture = MySqlSourceTimestampTrackingFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_row(&pool, 0, "first").await;
    let qualified = format!("test.{}", fixture.table_name());

    let mut source = fixture.source("", fixture.table_name(), None);
    source.open().await.expect("Failed to open source");
    let first = source.poll().await.expect("Failed to poll");
    source.close().await.expect("Failed to close source");
    assert_eq!(first.messages.len(), 1);

    let mut replayed = fixture.source("", &qualified, None);
    replayed.open().await.expect("Failed to open source");
    let replay = replayed.poll().await.expect("Failed to poll");
    replayed.close().await.expect("Failed to close source");
    assert_eq!(replay.messages.len(), 1);
    assert_eq!(replay.messages[0].id, first.messages[0].id);

    fixture.insert_row(&pool, 1, "second").await;
    pool.close().await;

    let mut restarted = fixture.source("", &qualified, first.state);
    restarted.open().await.expect("Failed to reopen source");
    let second = restarted.poll().await.expect("Failed to poll");
    restarted.close().await.expect("Failed to close source");
    assert_eq!(
        second.messages.len(),
        1,
        "Expected only the row after the saved offset"
    );
    assert_ne!(second.messages[0].id, first.messages[0].id);
}

#[tokio::test]
async fn zero_dates_are_published_apart_from_null_but_never_track() {
    let fixture = MySqlSourceTimestampTrackingFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    for query in [
        // The default sql_mode refuses zero dates.
        "SET SESSION sql_mode = ''",
        "CREATE TABLE test_zero_dates (
            id INT PRIMARY KEY,
            updated_at TIMESTAMP NOT NULL UNIQUE,
            day DATE,
            local_time DATETIME,
            instant TIMESTAMP NULL
        )",
        "INSERT INTO test_zero_dates VALUES
            (1, '2026-01-01', '0000-00-00', '0000-00-00', '0000-00-00'),
            (2, '2026-01-02', NULL, NULL, NULL)",
    ] {
        sqlx::query(query)
            .execute(&pool)
            .await
            .expect("Failed to prepare zero dates");
    }

    let mut source = fixture.source("", "test_zero_dates", None);
    source.open().await.expect("Failed to open source");
    let polled = source.poll().await.expect("Failed to poll");
    source.close().await.expect("Failed to close source");

    let published: Vec<serde_json::Value> = polled
        .messages
        .iter()
        .map(|message| serde_json::from_slice(&message.payload).unwrap())
        .map(|record: serde_json::Value| {
            serde_json::json!([
                record["data"]["day"],
                record["data"]["local_time"],
                record["data"]["instant"]
            ])
        })
        .collect();
    assert_eq!(
        published,
        [
            serde_json::json!([
                "0000-00-00",
                "0000-00-00 00:00:00",
                "0000-00-00 00:00:00 UTC"
            ]),
            serde_json::json!([null, null, null]),
        ]
    );

    sqlx::query("UPDATE test_zero_dates SET updated_at = '0000-00-00' WHERE id = 1")
        .execute(&pool)
        .await
        .expect("Failed to zero the tracking value");
    pool.close().await;

    let mut stalled = fixture.source("", "test_zero_dates", None);
    stalled.open().await.expect("Failed to open source");
    let unusable = stalled.poll().await.expect("Failed to poll");
    stalled.close().await.expect("Failed to close source");
    assert_eq!(unusable.messages.len(), 0, "A zero date cannot be a cursor");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn timestamp_primary_key_deletes_the_rows_it_published(
    harness: &TestHarness,
    fixture: MySqlSourceTimestampDeleteFixture,
) {
    // `primary_key_column` defaults to `tracking_column`, so this config binds a
    // TIMESTAMP into the delete predicate. That predicate runs inside DML, where the
    // default STRICT_TRANS_TABLES turns a datetime conversion the SELECT path only
    // warns about into a hard error: the delete fails, the batch is dropped before
    // publishing, the offset stays put, and the same rows retry every poll. Nothing
    // arriving and nothing being deleted are the same failure here.
    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..TEST_MESSAGE_COUNT {
        fixture
            .insert_row(&pool, i64::try_from(i).unwrap(), &format!("row_{i}"))
            .await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "timestamp_delete_consumer".try_into().unwrap();

    let mut names: BTreeSet<String> = BTreeSet::new();
    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for msg in polled.messages {
                if let Ok(record) = serde_json::from_slice::<serde_json::Value>(&msg.payload)
                    && let Some(name) = record["data"]["name"].as_str()
                {
                    names.insert(name.to_string());
                }
            }
        }
        if names.len() >= TEST_MESSAGE_COUNT {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    // Rows are deleted only once the runtime acknowledges the batch, which can land
    // after the consumer has already seen it.
    let mut remaining = -1i64;
    for _ in 0..POLL_ATTEMPTS {
        remaining = fixture.count_rows(&pool).await;
        if remaining == 0 {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    pool.close().await;

    assert_eq!(
        names.len(),
        TEST_MESSAGE_COUNT,
        "Expected every row to be published, got {names:?}"
    );
    assert_eq!(
        remaining, 0,
        "Expected the published rows to be deleted by their TIMESTAMP key, {remaining} remain"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn table_listed_again_under_its_qualified_name_fails_startup(
    harness: &TestHarness,
    _fixture: MySqlSourceRepeatedTableFixture,
) {
    let mut refused = false;
    for _ in 0..POLL_ATTEMPTS {
        let (stdout, stderr) = harness
            .connectors_runtime()
            .expect("connectors runtime should be running")
            .collect_logs();
        if format!("{stdout}{stderr}")
            .contains("the same table twice, as 'test_repeated' and 'test.test_repeated'")
        {
            refused = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    assert!(
        refused,
        "Expected open() to refuse the repeated table and name both entries"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn json_tracking_column_fails_startup_even_with_a_custom_query(
    harness: &TestHarness,
    fixture: MySqlSourceJsonTrackingFixture,
) {
    // A JSON column has no ordered scalar form, so it can never produce a cursor. The
    // type is a property of the column that a projection preserves, so a custom_query
    // does not excuse it: the connector must refuse to start rather than poll a table
    // whose offset can never advance. The fixture creates the table before the runtime
    // starts, since a table that does not exist yet defers validation instead.
    let pool = fixture.create_pool().await.expect("Failed to create pool");

    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "json_tracking_consumer").await;

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        received, 0,
        "Expected no messages from a connector that must not start, got {received}"
    );
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected all {TEST_MESSAGE_COUNT} rows to remain in MySQL, found {remaining}"
    );

    // Refusing at startup is what separates this from a connector that runs and
    // rejects every batch; both publish nothing and log the same reason.
    assert!(
        wait_for_log(
            harness,
            "tracking_column 'doc' on table 'test_json_tracking' has type 'json'"
        )
        .await,
        "Expected the JSON tracking column to be refused for its type"
    );
    assert!(
        wait_for_log(harness, "Plugin initialization failed").await,
        "Expected the refusal in open(), not at poll time"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn case_mismatched_tracking_column_publishes_every_row(
    harness: &TestHarness,
    fixture: MySqlSourceCaseMismatchedTrackingFixture,
) {
    // `tracking_column = "ID"` against a column the table declares `id`. MySQL
    // resolves identifiers case-insensitively, so the startup probe finds the column
    // and the query the connector builds selects it - the result set then names it
    // `id`, and this run reaches two of the sites that match it against the
    // configured name: the projection check, which rejects the batch, and the row
    // loop, where no row yields a cursor. Either one comparing exactly publishes
    // nothing, so rows arriving at all separates the fixed connector from both. The
    // result-set kind lookup is a third such site and is not covered here: it needs
    // an unresolved kind to matter, and this table is probed before the first poll.
    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");

    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "case_mismatched_consumer".try_into().unwrap();

    let mut names: BTreeSet<String> = BTreeSet::new();
    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 10,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for msg in polled.messages {
                if let Ok(record) = serde_json::from_slice::<serde_json::Value>(&msg.payload)
                    && let Some(name) = record["data"]["name"].as_str()
                {
                    names.insert(name.to_string());
                }
            }
        }
        if names.len() >= TEST_MESSAGE_COUNT {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    // Counting distinct rows rather than messages: delivery is at-least-once, so a
    // replay is allowed.
    assert_eq!(
        names.len(),
        TEST_MESSAGE_COUNT,
        "Expected every row to be published under a case-mismatched tracking_column, got {names:?}"
    );
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected all {TEST_MESSAGE_COUNT} rows to remain in MySQL, found {remaining}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn tinyint_tracking_value_under_a_custom_query_publishes_nothing(
    harness: &TestHarness,
    fixture: MySqlSourceTinyintTrackingFixture,
) {
    // The startup gate judges the column the table declares, so it never sees this
    // one: the query aliases `is_active` to a name the table does not have, and the
    // probe defers to the result set. sqlx names a width-1 tinyint `BOOLEAN`, which
    // has too few values to order rows by, so the batch must fail before anything is
    // published: a cursor of "true" would advance nothing and re-read the same rows
    // forever. The type belongs to the query rather than to a row, so no row can fix
    // it and the table is disabled.
    let pool = fixture.create_pool().await.expect("Failed to create pool");

    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "tinyint_tracking_consumer").await;

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        received, 0,
        "Expected no messages from a tracking value with no ordered scalar form, got {received}"
    );
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected all {TEST_MESSAGE_COUNT} rows to remain in MySQL, found {remaining}"
    );

    // A connector that failed to start publishes nothing either, and the startup gate
    // rejecting the aliased column would be the wrong reason for this to pass: only
    // the result-set check names the type the query returned.
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("tracking_column 'flag' has type 'BOOLEAN' in the result set"),
        "Expected the result-set check to refuse the BOOLEAN tracking column, not open() to fail"
    );
    assert!(
        logs.contains("Table disabled until restart"),
        "Expected the table to be disabled, since no row can change the column's type"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn non_unique_primary_key_column_publishes_and_deletes_nothing(
    harness: &TestHarness,
    fixture: MySqlSourceNonUniqueKeyDeleteFixture,
) {
    // Deleting by a key every row shares would remove rows that were never read, so
    // the table has to be disabled before anything is published or deleted.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "non_unique_key_consumer").await;

    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        received, 0,
        "Expected no messages from a table keyed by a non-unique column, got {received}"
    );
    assert_eq!(
        remaining,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected every row to survive, {remaining} of {TEST_MESSAGE_COUNT} remain"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn null_cleanup_key_publishes_nothing_until_the_row_is_repaired(
    harness: &TestHarness,
    fixture: MySqlSourceNullKeyDeleteFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_valid_and_null_key(&pool).await;

    let received = count_published_messages(harness, "null_key_consumer").await;
    let remaining = fixture.count_rows(&pool).await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    assert_eq!(
        remaining, 2,
        "Expected both rows to stay, found {remaining}"
    );
    assert!(
        wait_for_log(harness, "no usable value for primary_key_column 'sku'").await,
        "Expected the error to name the key column"
    );

    fixture.repair_null_key(&pool).await;

    let repaired = count_published_messages(harness, "null_key_consumer").await;
    let undeleted = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(
        repaired, 2,
        "Expected both rows once repaired, got {repaired}"
    );
    assert_eq!(
        undeleted, 0,
        "Expected both rows to be deleted, found {undeleted}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn dropped_unique_index_on_primary_key_column_rolls_back_the_mark(
    harness: &TestHarness,
    fixture: MySqlSourceDroppedUniqueKeyFixture,
) {
    // The first poll verifies `sku` as unique and the repeat arrives well inside the
    // re-check interval, so only the rows-affected guard can notice. Marking the
    // repeated `sku` matches more rows than keys it was given, so it has to be rolled
    // back and block reads before a later row is published.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_row(&pool, "sku-a").await;

    let mut first_marked = false;
    for _ in 0..POLL_ATTEMPTS {
        if fixture.is_processed(&pool, "sku-a").await {
            first_marked = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(first_marked, "Expected the first row to be marked");

    fixture.drop_unique_key(&pool).await;
    fixture.insert_row(&pool, "sku-a").await;
    assert!(
        wait_for_log(harness, "hit 2 row(s) for 1 key(s) and was rolled back").await,
        "Expected the mark that matched both rows to be rolled back"
    );

    fixture.insert_row(&pool, "sku-c").await;

    let received = count_published_messages(harness, "dropped_unique_key_consumer").await;
    let processed = fixture.count_processed(&pool).await;
    pool.close().await;

    assert_eq!(
        received, 2,
        "Expected the pending cleanup to block the row inserted after the drop"
    );
    assert_eq!(
        processed, 1,
        "Expected only the row marked before the drop to be marked"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn decimal_tracking_column_publishes_exact_values_and_strands_no_row(
    harness: &TestHarness,
    fixture: MySqlSourceDecimalTrackingFixture,
) {
    // rust_decimal rounds `...060` up to `...0001` at 28 places. That rounded cursor
    // sits above `...080`, so the late row would never be read. The small value pins
    // plain notation: `1E-7` in a payload or cursor is the regression.
    const SEEDED: [&str; 2] = [
        "0.000000100000000000000000000000",
        "1.000000000000000000000000000060",
    ];
    const LATE: &str = "1.000000000000000000000000000080";

    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for amount in SEEDED {
        fixture.insert_row(&pool, amount).await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "decimal_tracking_consumer".try_into().unwrap();

    let mut seen: Vec<String> = Vec::new();
    let mut inserted_late = false;
    let mut late_seen = false;

    for _ in 0..(POLL_ATTEMPTS * 2) {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 50,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for message in polled.messages {
                if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&message.payload)
                    && let Some(amount) = json.get("amount").and_then(|amount| amount.as_str())
                {
                    seen.push(amount.to_string());
                }
            }
        }

        if !inserted_late && SEEDED.iter().all(|amount| seen.iter().any(|s| s == amount)) {
            fixture.insert_row(&pool, LATE).await;
            inserted_late = true;
        }
        if inserted_late && seen.iter().any(|amount| amount == LATE) {
            late_seen = true;
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    pool.close().await;
    assert!(
        inserted_late,
        "Expected every seeded amount published digit for digit, got {seen:?}"
    );
    assert!(
        late_seen,
        "Row '{LATE}' was never published: the cursor was rounded past it. Saw {seen:?}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn time_column_publishes_negative_and_multi_day_values(
    harness: &TestHarness,
    fixture: MySqlSourceTimeColumnFixture,
) {
    // `chrono::NaiveTime` dropped the sign of a negative TIME and failed to decode
    // anything from 24 hours up, which failed the whole batch on every poll.
    const ROWS: [(&str, &str); 8] = [
        ("09:15:00", "9:15:00"),
        ("23:59:59.5", "23:59:59.5"),
        ("00:00:00.000001", "0:00:00.000001"),
        ("-01:30:00", "-1:30:00"),
        ("24:00:00", "24:00:00"),
        ("100:00:00.25", "100:00:00.25"),
        ("838:59:59", "838:59:59"),
        ("-838:59:59", "-838:59:59"),
    ];

    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;

    for (stored, _) in ROWS {
        fixture.insert_row(&pool, stored).await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "time_column_consumer".try_into().unwrap();

    let mut seen: Vec<String> = Vec::new();
    for _ in 0..POLL_ATTEMPTS {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 50,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for message in polled.messages {
                if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&message.payload)
                    && let Some(elapsed) = json.get("elapsed").and_then(|elapsed| elapsed.as_str())
                {
                    seen.push(elapsed.to_string());
                }
            }
        }
        if seen.len() >= ROWS.len() {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    pool.close().await;
    let expected: Vec<&str> = ROWS.iter().map(|(_, published)| *published).collect();
    assert_eq!(
        seen, expected,
        "Expected every TIME value published with its sign and full hour range"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn bin_collation_tracking_column_publishes_text_and_every_row(
    harness: &TestHarness,
    fixture: MySqlSourceBinCollationTrackingAtStartupFixture,
) {
    bin_collation_tracking_publishes_text_and_every_row(harness, &fixture).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn bin_collation_tracking_column_on_a_late_table_publishes_text_and_every_row(
    harness: &TestHarness,
    fixture: MySqlSourceBinCollationTrackingAtPollFixture,
) {
    bin_collation_tracking_publishes_text_and_every_row(harness, &fixture).await;
}

/// A `_bin` text column is reported as `VARBINARY` in result metadata. Decoded as
/// bytes, every value is published as base64 and the cursor becomes base64 text,
/// which MySQL compares against the column's characters: `T1JELTFh` (from `ORD-1a`)
/// sorts above `ORD-3a`, so the row inserted after the first batch is never read.
/// Refusing the column as binary would publish nothing at all.
async fn bin_collation_tracking_publishes_text_and_every_row<const TABLE_AT_STARTUP: bool>(
    harness: &TestHarness,
    fixture: &MySqlSourceBinCollationTrackingFixture<TABLE_AT_STARTUP>,
) {
    const SEEDED: [&str; 2] = ["ORD-1a", "ORD-2a"];
    const LATE: &str = "ORD-3a";

    let client = harness.root_client().await.unwrap();
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    if !TABLE_AT_STARTUP {
        MySqlSourceBinCollationTrackingFixture::<TABLE_AT_STARTUP>::create_table(&pool)
            .await
            .expect("Failed to create table");
    }
    for code in SEEDED {
        fixture.insert_row(&pool, code).await;
    }

    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let consumer_id: Identifier = "bin_collation_consumer".try_into().unwrap();

    let mut seen: Vec<String> = Vec::new();
    let mut inserted_late = false;
    for _ in 0..(POLL_ATTEMPTS * 2) {
        if let Ok(polled) = client
            .poll_messages(
                &stream_id,
                &topic_id,
                DEFAULT_PARTITION_ID,
                &Consumer::new(consumer_id.clone()),
                &PollingStrategy::next(),
                PollOptions {
                    count: 50,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
        {
            for message in polled.messages {
                if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&message.payload)
                    && let Some(code) = json.get("code").and_then(|code| code.as_str())
                {
                    seen.push(code.to_string());
                }
            }
        }

        // Inserted once the seeded rows are out, so it is read with a stored cursor.
        if !inserted_late && SEEDED.iter().all(|code| seen.iter().any(|s| s == code)) {
            fixture.insert_row(&pool, LATE).await;
            inserted_late = true;
        }
        if inserted_late && seen.iter().any(|code| code == LATE) {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }

    pool.close().await;
    assert!(
        inserted_late,
        "Expected the seeded codes {SEEDED:?} to be published as text, got {seen:?}"
    );
    assert!(
        seen.iter().any(|code| code == LATE),
        "Row '{LATE}' was never published, so the cursor did not compare as text. Saw {seen:?}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn binary_tracking_column_on_a_late_table_publishes_nothing_and_disables_it(
    harness: &TestHarness,
    fixture: MySqlSourceLateBinaryTrackingFixture,
) {
    late_unordered_tracking_type_disables_the_table(
        harness,
        &fixture,
        "binary values are compared as base64 text",
    )
    .await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn set_tracking_column_on_a_late_table_publishes_nothing_and_disables_it(
    harness: &TestHarness,
    fixture: MySqlSourceLateSetTrackingFixture,
) {
    late_unordered_tracking_type_disables_the_table(
        harness,
        &fixture,
        "MySQL orders these by declaration index",
    )
    .await;
}

/// `open()` refuses these types on a table that exists, so a table created after
/// startup must be held to the same rule before its first batch moves the cursor.
async fn late_unordered_tracking_type_disables_the_table<const SET_COLUMN: bool>(
    harness: &TestHarness,
    fixture: &MySqlSourceLateTrackingTypeFixture<SET_COLUMN>,
    reason: &str,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    for seq in ["a", "b", "c"] {
        fixture.insert_row(&pool, seq).await;
    }

    let received = count_published_messages(harness, "late_tracking_type_consumer").await;
    pool.close().await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains(reason),
        "Expected the late table's tracking column to be refused with '{reason}'"
    );
    assert!(
        logs.contains("Table disabled until restart"),
        "Expected the table to be disabled, since its column type cannot change by itself"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn computed_binary_tracking_column_publishes_nothing_and_disables_the_table(
    harness: &TestHarness,
    fixture: MySqlSourceComputedBinaryTrackingFixture,
) {
    // `information_schema` has no column to type, so only the result set can show
    // that the cursor would be taken from bytes.
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    let received = count_published_messages(harness, "computed_binary_consumer").await;
    pool.close().await;

    assert_eq!(received, 0, "Expected no messages, got {received}");
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("connectors runtime should be running")
        .collect_logs();
    let logs = format!("{stdout}{stderr}");
    assert!(
        logs.contains("tracking_column 'seq' has type 'VARBINARY' in the result set"),
        "Expected the result-set check to refuse the computed binary tracking column"
    );
    assert!(
        logs.contains("Table disabled until restart"),
        "Expected the table to be disabled, since the query cannot correct itself"
    );
}

/// The runtime Nacks a batch whose checkpoint it could not save, although Iggy already
/// holds it. Deleting the rows then would leave a restart nothing to replay from.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn failed_checkpoint_save_keeps_rows_until_their_replay_is_saved(
    harness: &TestHarness,
    fixture: MySqlSourceFailingStateFixture,
) {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    for i in 0..TEST_MESSAGE_COUNT {
        fixture.insert_row(&pool, &format!("row_{i}")).await;
    }

    assert!(
        wait_for_log(harness, "Failed to save state for source connector").await,
        "Expected the runtime to fail the checkpoint save after delivering the batch"
    );
    // Several rounds, so a delete on the Nack would have run by now.
    for _ in 0..POLL_ATTEMPTS {
        if fixture.failed_saves() >= 6 {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    assert!(
        fixture.failed_saves() >= 6,
        "Expected repeated failed saves"
    );
    assert_eq!(
        fixture.count_rows(&pool).await,
        i64::try_from(TEST_MESSAGE_COUNT).unwrap(),
        "Expected every row to stay while no checkpoint is saved"
    );

    fixture.restore_saves();
    let mut remaining = -1i64;
    for _ in 0..POLL_ATTEMPTS {
        remaining = fixture.count_rows(&pool).await;
        if remaining == 0 {
            break;
        }
        sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
    pool.close().await;
    assert_eq!(
        remaining, 0,
        "Expected the rows deleted once the replay's checkpoint is saved"
    );

    let ids: Vec<u128> = poll_published_messages(harness, "failing_state_consumer", None)
        .await
        .iter()
        .map(|message| message.header.id)
        .collect();
    let distinct: BTreeSet<u128> = ids.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        TEST_MESSAGE_COUNT,
        "Expected each row under one message id across the replay, got {ids:?}"
    );
    assert!(
        ids.len() > TEST_MESSAGE_COUNT,
        "Expected the Nacked batch to be sent again, got {ids:?}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mysql/source.toml")),
    seed = seeds::connector_stream
)]
async fn text_payload_column_publishes_utf8_and_an_empty_payload_for_null(
    harness: &TestHarness,
    fixture: MySqlSourceTextPayloadFixture,
) {
    const TEXT: &str = "zażółć gęślą jaźń, 日本語, ✓";
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_body(&pool, Some(TEXT)).await;
    fixture.insert_body(&pool, None).await;
    pool.close().await;

    let payloads: Vec<Vec<u8>> = poll_published_messages(harness, "text_payload_consumer", Some(2))
        .await
        .into_iter()
        .map(|message| message.payload.to_vec())
        .collect();

    assert_eq!(
        payloads,
        [TEXT.as_bytes().to_vec(), Vec::new()],
        "Expected the UTF-8 bytes of the text, then an empty payload for NULL"
    );
}

#[tokio::test]
async fn boolean_column_publishes_stored_values_other_than_zero_and_one_as_numbers() {
    let fixture = MySqlSourceBooleanFixture::setup()
        .await
        .expect("Failed to start MySQL");

    // MySQL reports a `TINYINT(1)` as `BOOLEAN`, but it stores any value from -128 to 127.
    let signed = published_flags(
        &fixture,
        "TINYINT(1) NOT NULL",
        &[(1, 0), (2, 1), (3, 2), (4, -1)],
    )
    .await;
    assert_eq!(
        signed,
        [
            serde_json::json!(false),
            serde_json::json!(true),
            serde_json::json!(2),
            serde_json::json!(-1)
        ],
        "Expected 0 and 1 as booleans and every other stored value unchanged"
    );

    let unsigned = published_flags(&fixture, "TINYINT(1) UNSIGNED NOT NULL", &[(1, 200)]).await;
    assert_eq!(
        unsigned,
        [serde_json::json!(200)],
        "Expected an unsigned value above 127 not to wrap"
    );
}

/// The `flag` of each row a fresh source publishes from a table with `flag_type`.
async fn published_flags(
    fixture: &MySqlSourceBooleanFixture,
    flag_type: &str,
    rows: &[(i32, i16)],
) -> Vec<serde_json::Value> {
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool, flag_type).await;
    for &(id, flag) in rows {
        fixture.insert_row(&pool, id, flag).await;
    }
    pool.close().await;

    let mut source = fixture.source(false);
    source.open().await.expect("Failed to open source");
    let polled = source.poll().await.expect("Failed to poll");
    source.close().await.expect("Failed to close source");

    polled
        .messages
        .iter()
        .map(|message| {
            let record: serde_json::Value = serde_json::from_slice(&message.payload).unwrap();
            record["data"]["flag"].clone()
        })
        .collect()
}

#[tokio::test]
async fn boolean_cleanup_key_deletes_the_rows_it_published() {
    let fixture = MySqlSourceBooleanFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool, "BOOLEAN NOT NULL UNIQUE").await;
    fixture.insert_row(&pool, 1, 0).await;
    fixture.insert_row(&pool, 2, 1).await;

    let mut source = fixture.source(true);
    source.open().await.expect("Failed to open source");
    let polled = source.poll().await.expect("Failed to poll");
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .expect("Failed to acknowledge the batch");
    source.close().await.expect("Failed to close source");
    let remaining = fixture.count_rows(&pool).await;
    pool.close().await;

    assert_eq!(polled.messages.len(), 2, "Expected both rows");
    assert_eq!(remaining, 0, "Expected both rows deleted by their keys");
}

#[tokio::test]
async fn non_unique_tracking_column_fails_startup_under_the_built_in_query() {
    let fixture = MySqlSourceNonUniqueTrackingFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    pool.close().await;

    // A batch ending inside two rows with the same `seq` stores that value, and
    // `seq > offset` then skips the other row, whatever key the cleanup uses.
    let mut built_in = fixture.source(None);
    let refused = built_in.open().await;
    assert!(
        matches!(
            &refused,
            Err(Error::InitError(message))
                if message.contains("tracking_column 'seq'")
                    && message.contains("single-column PRIMARY KEY or UNIQUE index")
        ),
        "Expected startup to refuse the non-unique tracking column, got {refused:?}"
    );

    // A custom_query can order by more than the cursor, so it is only warned about.
    let mut custom = fixture.source(Some(
        "SELECT * FROM $table WHERE seq > $offset ORDER BY seq LIMIT $limit",
    ));
    custom
        .open()
        .await
        .expect("Expected a custom_query to start despite the non-unique column");
    custom.close().await.expect("Failed to close source");
}

#[tokio::test]
async fn cursor_retyped_to_text_while_its_cleanup_is_pending_rolls_the_cleanup_back() {
    let fixture = MySqlSourceQueueSwitchFixture::setup()
        .await
        .expect("Failed to start MySQL");
    let pool = fixture.create_pool().await.expect("Failed to create pool");
    fixture.create_table(&pool).await;
    fixture.insert_row(&pool, 100, "ready").await;

    let mut source = fixture.source(None, None);
    source.open().await.expect("Failed to open source");
    let polled = source.poll().await.expect("Failed to poll");
    assert_eq!(polled.messages.len(), 1, "Expected row 100");

    // The staged cleanup is bounded by the number 100. Compared with a text column it
    // runs in doubles, where distinct values above 2^53 round together.
    let table = fixture.table_name();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE `{table}` MODIFY id VARCHAR(40) NOT NULL"
    )))
    .execute(&pool)
    .await
    .expect("Failed to retype the cursor column");

    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .expect("Expected the failed cleanup to stay pending, not stop the source");
    source.close().await.expect("Failed to close source");
    let processed: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT is_processed FROM `{table}` WHERE id = '100'"
    )))
    .fetch_one(&pool)
    .await
    .expect("Failed to read the row");
    pool.close().await;

    assert!(
        !processed,
        "Expected the cleanup compared under the old type to be rolled back"
    );
}
