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

use std::error::Error as StdError;
use std::io;

use base64::Engine;
use criterion::{Criterion, criterion_group, criterion_main};
use iggy_connector_postgres_source::{PostgresSource, PostgresSourceConfig};
use iggy_connector_sdk::Source;
use iggy_connector_testing::benchmark::{
    BATCH_SIZES, BenchmarkFixture, FixtureShape, benchmark_source,
};
use iggy_connector_testing::postgres::PostgresContainer;
use secrecy::SecretString;
use serde_json::Value;
use sqlx::{Pool, Postgres, QueryBuilder};
use tokio::runtime::Builder;

const TABLE_NAME: &str = "connector_benchmark_records";
const MAX_BATCH_SIZE: usize = 100_000;
const INSERT_CHUNK_SIZE: usize = 1_000;

fn postgres_source(c: &mut Criterion) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("failed to create benchmark runtime: {error}"));
    let container = runtime
        .block_on(PostgresContainer::start())
        .unwrap_or_else(|error| panic!("failed to start PostgreSQL fixture: {error}"));
    let pool = runtime
        .block_on(container.create_pool())
        .unwrap_or_else(|error| panic!("failed to connect to PostgreSQL fixture: {error}"));

    for shape in FixtureShape::ALL {
        let fixture = BenchmarkFixture::new(shape, MAX_BATCH_SIZE);
        runtime
            .block_on(seed_fixture(&pool, &fixture))
            .unwrap_or_else(|error| panic!("failed to seed {shape:?} fixture: {error}"));

        for batch_size in BATCH_SIZES {
            let benchmark_fixture = BenchmarkFixture::new(shape, batch_size);
            let mut source = runtime
                .block_on(open_source(
                    &container.connection_string,
                    TABLE_NAME,
                    batch_size,
                ))
                .unwrap_or_else(|error| {
                    panic!("failed to open source for {shape:?}/{batch_size}: {error}")
                });

            benchmark_source(c, &runtime, "postgres_source", &benchmark_fixture, &source);

            runtime.block_on(source.close()).unwrap_or_else(|error| {
                panic!("failed to close source for {shape:?}/{batch_size}: {error}")
            });
        }
    }

    runtime.block_on(async move {
        pool.close().await;
        drop(pool);
        drop(container);
    });
}

async fn open_source(
    connection_string: &str,
    table_name: &str,
    batch_size: usize,
) -> Result<PostgresSource, iggy_connector_sdk::Error> {
    let config = PostgresSourceConfig {
        connection_string: SecretString::from(connection_string.to_string()),
        mode: "polling".to_string(),
        tables: vec![table_name.to_string()],
        poll_interval: Some("0s".to_string()),
        batch_size: Some(batch_size as u32),
        tracking_column: Some("id".to_string()),
        initial_offset: None,
        max_connections: Some(1),
        custom_query: None,
        snake_case_columns: Some(false),
        include_metadata: Some(true),
        replication_slot: None,
        capture_operations: None,
        cdc_backend: None,
        delete_after_read: Some(false),
        processed_column: None,
        primary_key_column: None,
        payload_column: None,
        payload_format: None,
        verbose_logging: Some(false),
        max_retries: Some(0),
        retry_delay: Some("0ms".to_string()),
    };
    let mut source = PostgresSource::new(1, config, None);
    source.open().await?;
    Ok(source)
}

async fn seed_fixture(
    pool: &Pool<Postgres>,
    fixture: &BenchmarkFixture,
) -> Result<(), Box<dyn StdError + Send + Sync>> {
    sqlx::query("DROP TABLE IF EXISTS connector_benchmark_records")
        .execute(pool)
        .await?;
    sqlx::query(
        "CREATE TABLE connector_benchmark_records \
         (id BIGINT PRIMARY KEY, record JSONB NOT NULL, text_value TEXT, binary_value BYTEA)",
    )
    .execute(pool)
    .await?;

    let mut fields = fixture
        .record(0)
        .as_object()
        .cloned()
        .ok_or_else(|| io::Error::other("benchmark fixture must be a JSON object"))?;
    fields.remove("id");
    let text_value = fields
        .remove("text_value")
        .and_then(|value| value.as_str().map(str::to_owned));
    let binary_value = fields
        .remove("binary_value")
        .and_then(|value| value.as_str().map(str::to_owned))
        .map(|value| base64::engine::general_purpose::STANDARD.decode(value))
        .transpose()?;
    let record = Value::Object(fields);
    let mut transaction = pool.begin().await?;

    for start in (0..fixture.batch_size()).step_by(INSERT_CHUNK_SIZE) {
        let end = (start + INSERT_CHUNK_SIZE).min(fixture.batch_size());
        let mut query = QueryBuilder::<Postgres>::new(
            "INSERT INTO connector_benchmark_records \
             (id, record, text_value, binary_value) ",
        );
        query.push_values(start..end, |mut row, index| {
            row.push_bind(index as i64)
                .push_bind(record.clone())
                .push_bind(text_value.clone())
                .push_bind(binary_value.clone());
        });
        query.build().execute(&mut *transaction).await?;
    }
    transaction.commit().await?;
    Ok(())
}

criterion_group!(benches, postgres_source);
criterion_main!(benches);
