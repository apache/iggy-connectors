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

use std::collections::HashSet;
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
const MAX_POSTGRES_PARAMETERS: usize = 65_535;

#[derive(Clone)]
enum FixtureColumnValue {
    Id,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    Text(String),
    Binary(Vec<u8>),
    Json(Value),
}

struct FixtureColumn {
    name: String,
    sql_type: &'static str,
    value: FixtureColumnValue,
}

fn postgres_source(c: &mut Criterion) {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("failed to create benchmark runtime: {error}"));
    let _runtime_guard = runtime.enter();
    let mut container = None;
    let mut pool = None;
    let mut seeded_shapes = HashSet::new();

    for shape in FixtureShape::ALL {
        for batch_size in BATCH_SIZES {
            let benchmark_fixture = BenchmarkFixture::new(shape, batch_size);
            benchmark_source(c, &runtime, "postgres_source", &benchmark_fixture, || {
                if container.is_none() {
                    container = Some(runtime.block_on(PostgresContainer::start()).unwrap_or_else(
                        |error| panic!("failed to start PostgreSQL fixture: {error}"),
                    ));
                }
                if pool.is_none() {
                    pool = Some(
                        runtime
                            .block_on(
                                container
                                    .as_ref()
                                    .expect("PostgreSQL container was just initialized")
                                    .create_pool(),
                            )
                            .unwrap_or_else(|error| {
                                panic!("failed to connect to PostgreSQL fixture: {error}")
                            }),
                    );
                }
                if seeded_shapes.insert(shape) {
                    let fixture = BenchmarkFixture::new(shape, MAX_BATCH_SIZE);
                    runtime
                        .block_on(seed_fixture(
                            pool.as_ref().expect("PostgreSQL pool was just initialized"),
                            &fixture,
                        ))
                        .unwrap_or_else(|error| {
                            panic!("failed to seed {shape:?} fixture: {error}")
                        });
                }

                runtime
                    .block_on(open_source(
                        &container
                            .as_ref()
                            .expect("PostgreSQL container was just initialized")
                            .connection_string,
                        TABLE_NAME,
                        batch_size,
                    ))
                    .unwrap_or_else(|error| {
                        panic!("failed to open source for {shape:?}/{batch_size}: {error}")
                    })
            });
        }
    }

    if let Some(pool) = pool {
        runtime.block_on(pool.close());
        drop(pool);
    }
    drop(container);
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
        backlog_poll_interval: None,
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
        publication: None,
        create_replication_slot: None,
        delete_after_read: Some(false),
        processed_column: None,
        primary_key_column: None,
        payload_column: None,
        payload_format: None,
        json_as_raw: false,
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
    let columns = fixture_columns(fixture)?;
    let definitions = columns
        .iter()
        .map(|column| format!("\"{}\" {}", column.name, column.sql_type))
        .collect::<Vec<_>>()
        .join(", ");
    let create_table = format!("CREATE TABLE {TABLE_NAME} ({definitions})");
    sqlx::query(sqlx::AssertSqlSafe(create_table.as_str()))
        .execute(pool)
        .await?;

    let column_names = columns
        .iter()
        .map(|column| format!("\"{}\"", column.name))
        .collect::<Vec<_>>()
        .join(", ");
    let rows_per_insert = (MAX_POSTGRES_PARAMETERS / columns.len())
        .max(1)
        .min(INSERT_CHUNK_SIZE);
    let mut transaction = pool.begin().await?;

    for start in (0..fixture.batch_size()).step_by(rows_per_insert) {
        let end = (start + rows_per_insert).min(fixture.batch_size());
        let mut query =
            QueryBuilder::<Postgres>::new(format!("INSERT INTO {TABLE_NAME} ({column_names}) "));
        query.push_values(start..end, |mut row, index| {
            for column in &columns {
                match &column.value {
                    FixtureColumnValue::Id => {
                        row.push_bind(index as i64);
                    }
                    FixtureColumnValue::Boolean(value) => {
                        row.push_bind(*value);
                    }
                    FixtureColumnValue::Integer(value) => {
                        row.push_bind(*value);
                    }
                    FixtureColumnValue::Float(value) => {
                        row.push_bind(*value);
                    }
                    FixtureColumnValue::Text(value) => {
                        row.push_bind(value.as_str());
                    }
                    FixtureColumnValue::Binary(value) => {
                        row.push_bind(value.as_slice());
                    }
                    FixtureColumnValue::Json(value) => {
                        row.push_bind(value);
                    }
                }
            }
        });
        query.build().execute(&mut *transaction).await?;
    }
    transaction.commit().await?;
    Ok(())
}

fn fixture_columns(
    fixture: &BenchmarkFixture,
) -> Result<Vec<FixtureColumn>, Box<dyn StdError + Send + Sync>> {
    let mut fields = fixture
        .record(0)
        .as_object()
        .cloned()
        .ok_or_else(|| io::Error::other("benchmark fixture must be a JSON object"))?;
    if fields.remove("id").is_none() {
        return Err(io::Error::other("benchmark fixture must include an id").into());
    }

    let mut columns = vec![FixtureColumn {
        name: "id".to_string(),
        sql_type: "BIGINT PRIMARY KEY",
        value: FixtureColumnValue::Id,
    }];
    for (name, value) in fields {
        let (sql_type, value) = match value {
            Value::Bool(value) => ("BOOLEAN", FixtureColumnValue::Boolean(value)),
            Value::Number(value) => match value.as_i64() {
                Some(value) => ("BIGINT", FixtureColumnValue::Integer(value)),
                None => {
                    let value = value.as_f64().ok_or_else(|| {
                        io::Error::other(format!("unsupported number in fixture column '{name}'"))
                    })?;
                    ("DOUBLE PRECISION", FixtureColumnValue::Float(value))
                }
            },
            Value::String(value) if name == "binary_value" => {
                let binary = base64::engine::general_purpose::STANDARD.decode(value)?;
                ("BYTEA", FixtureColumnValue::Binary(binary))
            }
            Value::String(value) => ("TEXT", FixtureColumnValue::Text(value)),
            value @ (Value::Array(_) | Value::Object(_)) => {
                ("JSONB", FixtureColumnValue::Json(value))
            }
            Value::Null => {
                return Err(io::Error::other(format!(
                    "null fixture column '{name}' has no inferred PostgreSQL type"
                ))
                .into());
            }
        };
        columns.push(FixtureColumn {
            name,
            sql_type,
            value,
        });
    }
    Ok(columns)
}

criterion_group!(benches, postgres_source);
criterion_main!(benches);
