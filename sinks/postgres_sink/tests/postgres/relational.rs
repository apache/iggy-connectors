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

use iggy_connector_postgres_sink::{PostgresSink, PostgresSinkConfig};
use iggy_connector_sdk::{ConsumedMessage, MessagesMetadata, Payload, Schema, Sink, TopicMetadata};
use iggy_connector_testing::postgres::PostgresContainer;
use serde_json::{Value, json};

#[tokio::test]
async fn given_vector_rows_when_upsert_repeats_a_key_should_keep_last_typed_row() {
    let postgres = PostgresContainer::start_with_pgvector().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE EXTENSION vector;
         CREATE SCHEMA target;
         CREATE DOMAIN target.required_boolean AS boolean NOT NULL;
         CREATE TABLE target.items (tenant text COLLATE \"C\", id int, embedding vector(3), included target.required_boolean DEFAULT true, PRIMARY KEY (tenant,id))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut sink = open(
        &postgres,
        json!({
            "write_mode":"upsert", "target_schema":"target", "target_table":"items",
            "columns":["tenant","id","embedding"], "key_columns":["tenant","id"]
        }),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    let rows = [
        json!({"tenant":"a","id":1,"embedding":[1,2,3]}),
        json!({"tenant":"b","id":1,"embedding":[3,2,1]}),
        json!({"tenant":"a","id":1,"embedding":[4,5,6],"included":false}),
    ];
    for _ in 0..2 {
        send(&sink, 0, &rows).await.unwrap();
    }
    let stored: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT tenant, embedding::text, included FROM target.items ORDER BY tenant",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        [
            ("a".to_owned(), "[4,5,6]".to_owned(), true),
            ("b".to_owned(), "[3,2,1]".to_owned(), true)
        ]
    );
    let error = send(&sink, 3, &[json!({"tenant":"a","id":2,"embedding":[1,2]})])
        .await
        .unwrap_err();
    assert!(error.is_permanent());
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_cdc_batch_when_replayed_should_keep_key_changes_and_checkpoint_atomic() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE DOMAIN required_text AS text NOT NULL;
         CREATE TABLE items (id int PRIMARY KEY, label text, detail text, extra required_text DEFAULT 'defaulted');
         CREATE TABLE offsets (stream text, topic text, partition_id bigint, last_offset bigint NOT NULL, last_commit_lsn pg_lsn, last_event_index bigint, PRIMARY KEY (stream,topic,partition_id))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut sink = open(
        &postgres,
        json!({
            "write_mode":"cdc","target_table":"items","columns":["id","label","detail"],
            "key_columns":["id"],"checkpoint_table":"offsets","source_schema":"public"
        }),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    let mut changes = [
        event(
            "INSERT",
            json!({"id":1,"label":"original","detail":"large"}),
            Value::Null,
        ),
        event("UPDATE", json!({"id":2,"label":null}), json!({"id":1})),
        event(
            "INSERT",
            json!({"id":1,"label":"other","detail":"replacement"}),
            Value::Null,
        ),
    ];
    for (index, change) in changes.iter_mut().enumerate() {
        change["commit_lsn"] = json!("2/AB");
        change["transaction_event_index"] = json!(index);
    }
    send(&sink, 0, &changes).await.unwrap();
    send(&sink, 0, &changes).await.unwrap();
    send(&sink, 3, &changes).await.unwrap();
    let stored: Vec<(i32, Option<String>, String)> =
        sqlx::query_as("SELECT id,label,detail FROM items ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored,
        [
            (1, Some("other".to_owned()), "replacement".to_owned()),
            (2, None, "large".to_owned())
        ]
    );
    let mut invalid = [
        event("DELETE", json!({"id":1}), Value::Null),
        event(
            "UPDATE",
            json!({"id":20,"label":"no such row"}),
            Value::Null,
        ),
    ];
    for (index, change) in invalid.iter_mut().enumerate() {
        change["commit_lsn"] = json!("10/1");
        change["transaction_event_index"] = json!(index);
    }
    assert!(send(&sink, 6, &invalid).await.unwrap_err().is_permanent());
    let saved: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM items),last_offset FROM offsets")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(saved, (2, 5));
    send(&sink, 6, &invalid[..1]).await.unwrap();
    send(&sink, 6, &invalid[..1]).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM items")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    sqlx::raw_sql(
        "CREATE TABLE audit(seq bigint GENERATED ALWAYS AS IDENTITY, label text);
         CREATE FUNCTION audit_label() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO audit(label) VALUES (NEW.label);
             RETURN NEW;
         END $$;
         CREATE TRIGGER record_label AFTER INSERT OR UPDATE ON items FOR EACH ROW EXECUTE FUNCTION audit_label()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut run = (0..100)
        .map(|index| {
            let mut change = event(
                "INSERT",
                json!({"id":index+10,"label":index.to_string()}),
                Value::Null,
            );
            change["commit_lsn"] = json!("10/2");
            change["transaction_event_index"] = json!(index);
            change
        })
        .collect::<Vec<_>>();
    run[5]["data"]["id"] = json!("010");
    send(&sink, 7, &run).await.unwrap();
    let labels: Vec<String> = sqlx::query_scalar("SELECT label FROM audit ORDER BY seq")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(
        labels,
        (0..100).map(|index| index.to_string()).collect::<Vec<_>>()
    );
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_ignored_envelope_conflicts_when_replayed_should_preserve_new_ids() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    let mut sink = open(
        &postgres,
        json!({
            "write_mode": "ignore",
            "auto_create_table": true,
            "target_schema": "public",
            "target_table": "item.logs",
            "payload_format": "json"
        }),
    )
    .await;
    sink.enable_at_least_once().unwrap();
    send(&sink, 0, &[json!("first")]).await.unwrap();
    send(&sink, 0, &[json!("duplicate"), json!("new")])
        .await
        .unwrap();
    let stored: Vec<(Value, String, i32)> = sqlx::query_as(
        "SELECT payload,iggy_topic,iggy_partition_id FROM public.\"item.logs\" ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        [
            (json!("first"), "changes".to_owned(), 7),
            (json!("new"), "changes".to_owned(), 7)
        ]
    );
    sink.close().await.unwrap();
}

#[tokio::test]
async fn given_read_only_session_when_writer_recovers_should_reconnect_and_retry() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE items (id numeric PRIMARY KEY, payload bytea);
         CREATE ROLE sink_writer LOGIN PASSWORD 'test_writer';
         GRANT INSERT, SELECT ON items TO sink_writer;
         ALTER ROLE sink_writer SET default_transaction_read_only = on",
    )
    .execute(&pool)
    .await
    .unwrap();
    let writer_url =
        postgres
            .connection_string
            .replacen("postgres:postgres@", "sink_writer:test_writer@", 1);
    let options = json!({
        "connection_string":format!("{writer_url}/postgres"),"target_table":"items","write_mode":"ignore",
        "include_metadata":false,"include_checksum":false,"include_origin_timestamp":false,
        "max_connections":1,"retry_delay":"1ms"
    });
    let config: PostgresSinkConfig = serde_json::from_value(options).unwrap();
    let mut sink = PostgresSink::new(1, config);
    sink.open().await.unwrap();
    let initial: i32 =
        sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE usename='sink_writer'")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("ALTER ROLE sink_writer RESET default_transaction_read_only")
        .execute(&pool)
        .await
        .unwrap();
    send(&sink, 0, &[json!("delivered")]).await.unwrap();
    let (writer_pid, count): (i32, i64) = sqlx::query_as(
        "SELECT pid, (SELECT count(*) FROM items)
         FROM pg_stat_activity WHERE usename = 'sink_writer' AND pid <> $1",
    )
    .bind(initial)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_ne!(writer_pid, initial);
    assert_eq!(count, 1);
    sink.close().await.unwrap();
}

fn event(operation: &str, data: Value, old: Value) -> Value {
    json!({"table_name":"items","schema_name":"public","operation_type":operation,"data":data,"old_data":old})
}

async fn open(postgres: &PostgresContainer, mut options: Value) -> PostgresSink {
    options["connection_string"] = Value::String(postgres.connection_string.clone());
    let config: PostgresSinkConfig = serde_json::from_value(options).unwrap();
    let mut sink = PostgresSink::new(1, config);
    sink.open().await.unwrap();
    sink
}

async fn send(
    sink: &PostgresSink,
    offset: u64,
    rows: &[Value],
) -> Result<(), iggy_connector_sdk::Error> {
    let messages = rows
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let offset = offset + index as u64;
            ConsumedMessage {
                id: offset as u128 + 1,
                offset,
                checksum: 0,
                timestamp: 0,
                origin_timestamp: 0,
                headers: None,
                payload: Payload::Raw(serde_json::to_vec(row).unwrap()),
            }
        })
        .collect();
    sink.consume(
        &TopicMetadata {
            stream: "events".into(),
            topic: "changes".into(),
        },
        MessagesMetadata {
            partition_id: 7,
            current_offset: offset,
            schema: Schema::Json,
        },
        messages,
    )
    .await
}
