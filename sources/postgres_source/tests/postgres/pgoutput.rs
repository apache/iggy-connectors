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

use std::time::{Duration, Instant};

use iggy_connector_postgres_source::{PostgresSource, PostgresSourceConfig};
use iggy_connector_sdk::{ConnectorState, Source, source::SourceBatchResult};
use iggy_connector_testing::postgres::PostgresContainer;
use serde_json::{Value, json};

#[tokio::test]
async fn given_pgoutput_transaction_when_replayed_should_keep_ids_and_advance_only_on_ack() {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        r#"CREATE TABLE products (id bigint PRIMARY KEY, label text, price numeric, details jsonb);
           ALTER TABLE products ALTER COLUMN label SET STORAGE EXTERNAL;
           CREATE TABLE ignored (id bigint PRIMARY KEY);
           CREATE PUBLICATION "Product Events" FOR TABLE products;"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "connection_string": postgres.connection_string, "tables": [], "mode": "cdc", "cdc_backend": "pgoutput",
        "publication": "Product Events", "replication_slot": "products_slot", "batch_size": 1, "poll_interval": "1ms"
    })).unwrap();
    let mut source = PostgresSource::new(1, config.clone(), None);
    source.open().await.unwrap();
    let slot_lsn = || {
        sqlx::query_scalar::<_, String>(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='products_slot'",
    ).fetch_one(&pool)
    };
    let initial_lsn = slot_lsn().await.unwrap();
    sqlx::raw_sql(
        r#"BEGIN;
           INSERT INTO products VALUES (7, repeat('x', 50000), 12345678901234567890.1234, '{"count":42, "exact":0.12345678901234567890123456789}');
           INSERT INTO ignored VALUES (8);
           UPDATE products SET id=9 WHERE id=7;
           UPDATE products SET label=NULL WHERE id=9;
           DELETE FROM products WHERE id=9;
           COMMIT;"#,
    ).execute(&pool).await.unwrap();
    let first = source.poll().await.unwrap();
    let records = first
        .messages
        .iter()
        .map(|message| serde_json::from_slice::<Value>(&message.payload).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 4);
    assert_eq!(records[0]["data"]["price"], "12345678901234567890.1234");
    assert_eq!(records[0]["data"]["details"]["count"], 42);
    assert!(
        std::str::from_utf8(&first.messages[0].payload)
            .unwrap()
            .contains("0.12345678901234567890123456789")
    );
    assert_eq!(records[1]["old_data"], json!({"id":7}));
    assert_eq!(records[1]["data"]["id"], 9);
    assert!(records[1]["data"].get("label").is_none());
    assert_eq!(records[2]["data"].get("label"), Some(&Value::Null));
    assert_eq!(records[3]["data"], json!({"id":9}));
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record["commit_lsn"], records[0]["commit_lsn"]);
        assert_eq!(record["transaction_event_index"], index);
        assert_eq!(record["schema_name"], "public");
        assert_eq!(record["table_name"], "products");
    }
    source
        .on_batch_result(SourceBatchResult::Nack)
        .await
        .unwrap();
    assert_eq!(slot_lsn().await.unwrap(), initial_lsn);
    let replay = source.poll().await.unwrap();
    assert_eq!(first.messages.len(), replay.messages.len());
    for (first, replay) in first.messages.iter().zip(&replay.messages) {
        assert_eq!(first.id, replay.id);
        assert_eq!(first.payload, replay.payload);
        assert_eq!(first.timestamp, replay.timestamp);
    }
    assert_ne!(replay.messages[0].id, replay.messages[1].id);
    source.close().await.unwrap();
    let mut wrong_config = config.clone();
    wrong_config.replication_slot = Some("other_slot".into());
    let mut wrong = PostgresSource::new(
        1,
        wrong_config,
        replay
            .state
            .as_ref()
            .map(|state| ConnectorState(state.0.clone())),
    );
    assert!(wrong.open().await.is_err());
    let mut restarted = PostgresSource::new(1, config.clone(), replay.state);
    restarted.open().await.unwrap();
    assert!(restarted.poll().await.unwrap().messages.is_empty());
    restarted
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    assert_ne!(slot_lsn().await.unwrap(), initial_lsn);
    let retirement = restarted.poll().await.unwrap();
    assert!(retirement.messages.is_empty());
    assert!(retirement.state.is_some());
    restarted
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    assert!(restarted.poll().await.unwrap().messages.is_empty());
    restarted.close().await.unwrap();
    sqlx::query("SELECT pg_drop_replication_slot('products_slot')")
        .execute(&pool)
        .await
        .unwrap();
    let mut missing = PostgresSource::new(1, config, retirement.state);
    assert!(
        missing.open().await.is_err(),
        "a saved source cannot start from a fresh slot"
    );
}

#[tokio::test]
#[ignore = "manual CDC throughput measurement with PostgreSQL"]
async fn measure_cdc_backlog_throughput_and_ack_latency() {
    const TRANSACTIONS: i64 = 512;
    const ROWS_PER_TRANSACTION: i64 = 128;
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE events (id bigint PRIMARY KEY, label text, price numeric, data jsonb);
         CREATE PUBLICATION bench_events FOR TABLE events",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut sources = Vec::new();
    for backend in ["builtin", "pgoutput"] {
        let slot = format!("bench_{backend}");
        let mut config = json!({
            "connection_string": postgres.connection_string, "tables":["events"], "mode":"cdc",
            "cdc_backend":backend, "replication_slot":slot, "poll_interval":"1ms",
            "backlog_poll_interval":"0ms", "batch_size":1024
        });
        if backend == "pgoutput" {
            config["publication"] = "bench_events".into();
        }
        let mut source = PostgresSource::new(1, serde_json::from_value(config).unwrap(), None);
        source.open().await.unwrap();
        sources.push((backend, slot, source));
    }
    for transaction in 0..TRANSACTIONS {
        sqlx::query("INSERT INTO events SELECT id, repeat('x', 64), 123456789.123456, jsonb_build_object('sequence', id) FROM generate_series($1::bigint, $2::bigint) AS id")
            .bind(transaction * ROWS_PER_TRANSACTION + 1)
            .bind((transaction + 1) * ROWS_PER_TRANSACTION)
            .execute(&pool).await.unwrap();
    }
    for (backend, slot, mut source) in sources {
        let lag = || {
            sqlx::query_scalar::<_, i64>("SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), confirmed_flush_lsn)::bigint FROM pg_replication_slots WHERE slot_name=$1")
            .bind(&slot).fetch_one(&pool)
        };
        let lag_before = lag().await.unwrap();
        let start = Instant::now();
        let mut messages = 0usize;
        let mut bytes = 0usize;
        let mut times = Vec::new();
        while messages < (TRANSACTIONS * ROWS_PER_TRANSACTION) as usize {
            let begin = Instant::now();
            let batch = source.poll().await.unwrap();
            let count = batch.messages.len();
            bytes += batch
                .messages
                .iter()
                .map(|message| message.payload.len())
                .sum::<usize>();
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .unwrap();
            messages += count;
            if count > 0 {
                times.push(begin.elapsed());
            }
            assert!(
                start.elapsed() < Duration::from_secs(120),
                "CDC did not drain"
            );
        }
        let elapsed = start.elapsed();
        assert_eq!(messages, (TRANSACTIONS * ROWS_PER_TRANSACTION) as usize);
        let lag_after = lag().await.unwrap();
        times.sort();
        let percentile =
            |p: usize| times[(times.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
        println!(
            "{backend} rows={messages} payload_bytes={bytes} batches={} seconds={:.3} rows_per_second={:.0} poll_ack_ms_p50={:.2} poll_ack_ms_p95={:.2} poll_ack_ms_p99={:.2} lag_before_bytes={lag_before} lag_after_bytes={lag_after}",
            times.len(),
            elapsed.as_secs_f64(),
            messages as f64 / elapsed.as_secs_f64(),
            percentile(50),
            percentile(95),
            percentile(99)
        );
        source.close().await.unwrap();
    }
}

#[tokio::test]
async fn given_published_tables_when_schema_changes_should_refresh_columns_and_filter_by_schema() {
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA app;
         CREATE TABLE app.events(id int PRIMARY KEY, label text);
         ALTER TABLE app.events REPLICA IDENTITY FULL;
         CREATE TABLE public.events (id int PRIMARY KEY);
         CREATE PUBLICATION events FOR TABLE app.events, public.events",
    )
    .execute(&pool)
    .await
    .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "connection_string": postgres.connection_string, "tables":["app.events"], "mode":"cdc",
        "cdc_backend":"pgoutput", "publication":"events", "replication_slot":"events_slot",
        "create_replication_slot":false, "poll_interval":"1ms",
        "capture_operations":["INSERT", "UPDATE", "TRUNCATE"]
    }))
    .unwrap();
    let mut source = PostgresSource::new(1, config, None);
    assert!(source.open().await.is_err());
    sqlx::query("SELECT pg_create_logical_replication_slot('events_slot','pgoutput')")
        .execute(&pool)
        .await
        .unwrap();
    source.open().await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO public.events VALUES (2); INSERT INTO app.events VALUES (1,'before');",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ALTER TABLE app.events ADD COLUMN available boolean")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE app.events SET available=true WHERE id=1")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("TRUNCATE app.events, public.events")
        .execute(&pool)
        .await
        .unwrap();
    let batch = source.poll().await.unwrap();
    let records = batch
        .messages
        .iter()
        .map(|message| serde_json::from_slice::<Value>(&message.payload).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["data"], json!({"id":1, "label":"before"}));
    assert_eq!(
        records[1]["data"],
        json!({"id":1, "label":"before", "available":true})
    );
    assert_eq!(
        records[1]["old_data"],
        json!({"id":1, "label":"before", "available":null})
    );
    assert_eq!(records[2]["operation_type"], "TRUNCATE");
    assert_eq!(records[2]["data"], json!({}));
    assert!(records.iter().all(|record| record["schema_name"] == "app"));
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    source.close().await.unwrap();
}
