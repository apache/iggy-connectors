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

use std::collections::HashMap;
use std::ops::Deref;
use std::time::Duration;

use async_trait::async_trait;
use integration::harness::{TestBinaryError, TestFixture};
use reqwest::Client;
use serde_json::{Value as JsonValue, json};
use tokio::time::sleep;

use super::container::IotdbContainer;

const USERNAME: &str = "root";
const PASSWORD: &str = "root";
const DATABASE: &str = "iggy_iotdb_test";
const TABLE: &str = "readings";
const TEST_STREAM: &str = "test_stream";
const TEST_TOPIC: &str = "test_topic";
const TEST_COLUMNS: &str = "[device_id, region, model, temperature, humidity, status]";
const SCHEMA_CREATE_ATTEMPTS: usize = 60;
const SCHEMA_RETRY_DELAY: Duration = Duration::from_millis(500);
const POLL_ATTEMPTS: usize = 120;
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(10);

pub struct IotdbSinkFixture {
    container: IotdbContainer,
    client: Client,
}

pub struct IotdbUsSinkFixture(IotdbSinkFixture);

pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<JsonValue>>,
}

impl QueryResult {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
    }

    pub fn time_at(&self, row: usize) -> Option<i64> {
        let index = self.column_index("time")?;
        let value = self.rows.get(row)?.get(index)?;
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    }
}

impl IotdbSinkFixture {
    async fn start(timestamp_precision: Option<&str>) -> Result<Self, TestBinaryError> {
        let container = IotdbContainer::start(timestamp_precision).await?;
        let client = Client::builder()
            .timeout(CLIENT_TIMEOUT)
            .build()
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "IotdbSinkFixture".to_string(),
                message: format!("Failed to build IoTDB test HTTP client: {error}"),
            })?;
        let fixture = Self { container, client };
        fixture.create_schema().await?;
        Ok(fixture)
    }

    fn runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = HashMap::new();
        let entries = [
            ("PATH", "libiggy_connector_iotdb_sink".to_owned()),
            ("PLUGIN_CONFIG_URL", self.container.base_url.clone()),
            ("PLUGIN_CONFIG_USERNAME", USERNAME.to_owned()),
            ("PLUGIN_CONFIG_PASSWORD", PASSWORD.to_owned()),
            ("PLUGIN_CONFIG_DATABASE", DATABASE.to_owned()),
            ("PLUGIN_CONFIG_TABLE", TABLE.to_owned()),
            ("PLUGIN_CONFIG_COLUMNS", TEST_COLUMNS.to_owned()),
            ("PLUGIN_CONFIG_TIMESTAMP_PRECISION", "auto".to_owned()),
            ("PLUGIN_CONFIG_BATCH_SIZE", "2".to_owned()),
            ("PLUGIN_CONFIG_MAX_CONNECTIONS", "2".to_owned()),
            ("PLUGIN_CONFIG_TIMEOUT", "10s".to_owned()),
            ("DELIVERY_GUARANTEE", "at_least_once".to_owned()),
            ("STREAMS_0_STREAM", TEST_STREAM.to_owned()),
            ("STREAMS_0_TOPICS", format!("[{TEST_TOPIC}]")),
            ("STREAMS_0_SCHEMA", "json".to_owned()),
            ("STREAMS_0_CONSUMER_GROUP", "iotdb_sink_test".to_owned()),
        ];
        for (key, value) in entries {
            envs.insert(format!("IGGY_CONNECTORS_SINK_IOTDB_{key}"), value);
        }
        envs
    }

    pub async fn wait_for_query(
        &self,
        sql: &str,
        expected: usize,
    ) -> Result<QueryResult, TestBinaryError> {
        let mut last_status = String::from("no query attempted");
        for _ in 0..POLL_ATTEMPTS {
            match self.query(sql).await {
                Ok(result) if result.rows.len() >= expected => return Ok(result),
                Ok(result) => {
                    last_status = format!(
                        "found {} rows, expected at least {expected}",
                        result.rows.len()
                    );
                }
                Err(error) => last_status = error,
            }
            sleep(POLL_INTERVAL).await;
        }
        Err(TestBinaryError::InvalidState {
            message: format!("Timed out waiting for {expected} rows from IoTDB: {last_status}"),
        })
    }

    async fn create_schema(&self) -> Result<(), TestBinaryError> {
        let mut last_error = String::new();
        for _ in 0..SCHEMA_CREATE_ATTEMPTS {
            match self.create_schema_once().await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    last_error = error;
                    sleep(SCHEMA_RETRY_DELAY).await;
                }
            }
        }
        Err(TestBinaryError::FixtureSetup {
            fixture_type: "IotdbSinkFixture".to_string(),
            message: format!("Failed to create IoTDB test schema: {last_error}"),
        })
    }

    async fn create_schema_once(&self) -> Result<(), String> {
        let ping = self
            .client
            .get(format!("{}/ping", self.container.base_url))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        if !ping.status().is_success() {
            return Err(format!("IoTDB REST ping returned {}", ping.status()));
        }
        self.non_query(&format!("CREATE DATABASE IF NOT EXISTS {DATABASE}"), "")
            .await?;
        self.non_query(
            &format!(
                "CREATE TABLE IF NOT EXISTS {TABLE} (
                    device_id STRING TAG,
                    region STRING TAG,
                    model STRING ATTRIBUTE,
                    temperature FLOAT FIELD,
                    humidity DOUBLE FIELD,
                    status BOOLEAN FIELD
                )"
            ),
            DATABASE,
        )
        .await?;
        Ok(())
    }

    async fn non_query(&self, sql: &str, database: &str) -> Result<(), String> {
        let response = self
            .client
            .post(format!(
                "{}/rest/table/v1/nonQuery",
                self.container.base_url
            ))
            .basic_auth(USERNAME, Some(PASSWORD))
            .json(&json!({"sql": sql, "database": database}))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        let text = response.text().await.map_err(|error| error.to_string())?;
        if !status.is_success() {
            return Err(format!("IoTDB nonQuery returned HTTP {status}: {text}"));
        }
        let value: JsonValue = serde_json::from_str(&text)
            .map_err(|error| format!("Invalid IoTDB nonQuery response: {error}"))?;
        if let Some(code) = value.get("code").and_then(JsonValue::as_i64)
            && code != 200
        {
            return Err(format!(
                "IoTDB nonQuery failed with code {code}: {}",
                value
                    .get("message")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("unknown error")
            ));
        }
        Ok(())
    }

    async fn query(&self, sql: &str) -> Result<QueryResult, String> {
        let response = self
            .client
            .post(format!("{}/rest/table/v1/query", self.container.base_url))
            .basic_auth(USERNAME, Some(PASSWORD))
            .json(&json!({"database": DATABASE, "sql": sql}))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        let text = response.text().await.map_err(|error| error.to_string())?;
        if !status.is_success() {
            return Err(format!("IoTDB query returned HTTP {status}: {text}"));
        }
        let value: JsonValue = serde_json::from_str(&text)
            .map_err(|error| format!("Invalid IoTDB query response: {error}"))?;
        if let Some(code) = value.get("code").and_then(JsonValue::as_i64)
            && code != 200
        {
            return Err(format!(
                "IoTDB query failed with code {code}: {}",
                value
                    .get("message")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("unknown error")
            ));
        }
        let column_values = value
            .get("column_names")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| "IoTDB query response has no column_names".to_string())?;
        let mut columns = Vec::with_capacity(column_values.len());
        for column in column_values {
            let column = column
                .as_str()
                .ok_or_else(|| "IoTDB query response has a non-string column".to_string())?;
            columns.push(column.to_owned());
        }
        let raw_rows = value
            .get("values")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| "IoTDB query response has no values".to_string())?;
        let mut rows = Vec::with_capacity(raw_rows.len());
        for row in raw_rows {
            let values = row
                .as_array()
                .ok_or_else(|| "IoTDB query response has a non-array row".to_string())?;
            if values.len() != columns.len() {
                return Err(format!(
                    "IoTDB query response row has {} values for {} columns",
                    values.len(),
                    columns.len()
                ));
            }
            rows.push(values.clone());
        }
        Ok(QueryResult { columns, rows })
    }
}

#[async_trait]
impl TestFixture for IotdbSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Self::start(None).await
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.runtime_envs()
    }
}

impl Deref for IotdbUsSinkFixture {
    type Target = IotdbSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[async_trait]
impl TestFixture for IotdbUsSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self(IotdbSinkFixture::start(Some("us")).await?))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.runtime_envs()
    }
}
