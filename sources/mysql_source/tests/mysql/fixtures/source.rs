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

use super::container::{
    DEFAULT_TEST_STREAM, DEFAULT_TEST_TOPIC, ENV_SOURCE_CONNECTION_STRING, ENV_SOURCE_CUSTOM_QUERY,
    ENV_SOURCE_DELETE_AFTER_READ, ENV_SOURCE_INCLUDE_METADATA, ENV_SOURCE_INITIAL_OFFSET,
    ENV_SOURCE_PATH, ENV_SOURCE_PAYLOAD_COLUMN, ENV_SOURCE_PAYLOAD_FORMAT, ENV_SOURCE_PLUGIN_PATH,
    ENV_SOURCE_POLL_INTERVAL, ENV_SOURCE_PRIMARY_KEY_COLUMN, ENV_SOURCE_PROCESSED_COLUMN,
    ENV_SOURCE_STREAMS_0_SCHEMA, ENV_SOURCE_STREAMS_0_STREAM, ENV_SOURCE_STREAMS_0_TOPIC,
    ENV_SOURCE_TABLES, ENV_SOURCE_TRACKING_COLUMN, MySqlContainer, MySqlOps, MySqlSourceOps,
};
use async_trait::async_trait;
use iggy_connector_mysql_source::MySqlSource;
use iggy_connector_sdk::ConnectorState;
use iggy_connector_testing::TestMessage;
use integration::harness::{TestBinaryError, TestFixture};
use sqlx::{MySql, Pool};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use wiremock::http::Method;
use wiremock::matchers::path;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

fn base_envs(container: &MySqlContainer, table: &str, schema: &str) -> HashMap<String, String> {
    let mut envs = HashMap::new();
    envs.insert(
        ENV_SOURCE_CONNECTION_STRING.to_string(),
        container.connection_string.clone(),
    );
    envs.insert(ENV_SOURCE_TABLES.to_string(), format!("[{table}]"));
    envs.insert(
        ENV_SOURCE_STREAMS_0_STREAM.to_string(),
        DEFAULT_TEST_STREAM.to_string(),
    );
    envs.insert(
        ENV_SOURCE_STREAMS_0_TOPIC.to_string(),
        DEFAULT_TEST_TOPIC.to_string(),
    );
    envs.insert(ENV_SOURCE_STREAMS_0_SCHEMA.to_string(), schema.to_string());
    envs.insert(ENV_SOURCE_POLL_INTERVAL.to_string(), "10ms".to_string());
    envs.insert(
        ENV_SOURCE_PATH.to_string(),
        ENV_SOURCE_PLUGIN_PATH.to_string(),
    );
    envs
}

async fn insert_message(pool: &Pool<MySql>, table: &str, row: &TestMessage) {
    let query = format!(
        "INSERT INTO `{table}` (id, name, `count`, amount, active, `timestamp`) VALUES (?, ?, ?, ?, ?, ?)"
    );
    sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(row.id)
        .bind(&row.name)
        .bind(row.count)
        .bind(row.amount)
        .bind(row.active)
        .bind(row.timestamp)
        .execute(pool)
        .await
        .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
}

/// MySQL source fixture for JSON rows with metadata.
///
/// Creates a table with typed columns that get serialized as JSON with metadata.
/// The boolean column is declared `BOOLEAN` (i.e. `tinyint(1)`) so `sqlx-mysql`
/// reports it as `"BOOLEAN"` and the source emits JSON `true`/`false`, letting the
/// shared `TestMessage { active: bool }` deserialize unchanged.
pub struct MySqlSourceJsonFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceJsonFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceJsonFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceJsonFixture {
    const TABLE: &'static str = "test_messages";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                `count` INT NOT NULL,
                amount DOUBLE NOT NULL,
                active BOOLEAN NOT NULL,
                `timestamp` BIGINT NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, row: &TestMessage) {
        insert_message(pool, Self::TABLE, row).await;
    }
}

#[async_trait]
impl TestFixture for MySqlSourceJsonFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        // The runtime types `0` as a number, which a string-only field refused.
        envs.insert(ENV_SOURCE_INITIAL_OFFSET.to_string(), "0".to_string());
        envs
    }
}

/// MySQL source fixture with `include_metadata = false`.
///
/// Same typed table as [`MySqlSourceJsonFixture`], but the connector is configured
/// to emit the bare column map with no `DatabaseRecord` envelope.
pub struct MySqlSourceNoMetadataFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceNoMetadataFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceNoMetadataFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceNoMetadataFixture {
    const TABLE: &'static str = "test_no_metadata";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                `count` INT NOT NULL,
                amount DOUBLE NOT NULL,
                active BOOLEAN NOT NULL,
                `timestamp` BIGINT NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, row: &TestMessage) {
        insert_message(pool, Self::TABLE, row).await;
    }
}

#[async_trait]
impl TestFixture for MySqlSourceNoMetadataFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture for a `BLOB` payload column.
pub struct MySqlSourceRawFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceRawFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceRawFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceRawFixture {
    const TABLE: &'static str = "test_payloads";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                payload BLOB NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_payload(&self, pool: &Pool<MySql>, id: i32, payload: &[u8]) {
        let query = format!("INSERT INTO `{}` (id, payload) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .bind(payload)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert payload: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceRawFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "raw");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PAYLOAD_COLUMN.to_string(), "payload".to_string());
        envs.insert(ENV_SOURCE_PAYLOAD_FORMAT.to_string(), "bytea".to_string());
        envs
    }
}

/// MySQL source fixture whose `payload_column` names a column the table does not
/// have, so the source must fail the table instead of falling back to whole-row
/// JSON that would contradict the `raw` schema the stream is configured with.
///
/// The built-in query selects the column by name, so its schema check refuses the
/// table first. A `custom_query` is not checked that way, which leaves the refusal
/// to the row loop.
pub struct MySqlSourceMissingPayloadColumnFixture<const CUSTOM_QUERY: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceMissingPayloadColumnAtStartupFixture =
    MySqlSourceMissingPayloadColumnFixture<false>;
pub type MySqlSourceMissingPayloadColumnAtPollFixture =
    MySqlSourceMissingPayloadColumnFixture<true>;

impl<const CUSTOM_QUERY: bool> MySqlOps for MySqlSourceMissingPayloadColumnFixture<CUSTOM_QUERY> {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const CUSTOM_QUERY: bool> MySqlSourceOps
    for MySqlSourceMissingPayloadColumnFixture<CUSTOM_QUERY>
{
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const CUSTOM_QUERY: bool> MySqlSourceMissingPayloadColumnFixture<CUSTOM_QUERY> {
    const TABLE: &'static str = "test_missing_payload";
    const MISSING_PAYLOAD_COLUMN: &'static str = "missing_payload";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                payload BLOB NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_payload(&self, pool: &Pool<MySql>, id: i32, payload: &[u8]) {
        let query = format!("INSERT INTO `{}` (id, payload) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .bind(payload)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert payload: {e}"));
    }
}

#[async_trait]
impl<const CUSTOM_QUERY: bool> TestFixture
    for MySqlSourceMissingPayloadColumnFixture<CUSTOM_QUERY>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "raw");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_PAYLOAD_COLUMN.to_string(),
            Self::MISSING_PAYLOAD_COLUMN.to_string(),
        );
        envs.insert(ENV_SOURCE_PAYLOAD_FORMAT.to_string(), "bytea".to_string());
        if CUSTOM_QUERY {
            envs.insert(
                ENV_SOURCE_CUSTOM_QUERY.to_string(),
                "SELECT id FROM $table WHERE id > $offset ORDER BY id LIMIT $limit".to_string(),
            );
            envs.insert(ENV_SOURCE_INITIAL_OFFSET.to_string(), "0".to_string());
        }
        envs
    }
}

/// MySQL source fixture for a native `JSON` payload column.
pub struct MySqlSourceJsonDirectFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceJsonDirectFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceJsonDirectFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceJsonDirectFixture {
    const TABLE: &'static str = "test_json_payloads";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                data JSON NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_json(&self, pool: &Pool<MySql>, id: i32, data: &serde_json::Value) {
        let query = format!("INSERT INTO `{}` (id, data) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .bind(data)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert json: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceJsonDirectFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PAYLOAD_COLUMN.to_string(), "data".to_string());
        envs.insert(
            ENV_SOURCE_PAYLOAD_FORMAT.to_string(),
            "json_direct".to_string(),
        );
        envs
    }
}

/// MySQL source fixture with `delete_after_read` enabled.
pub struct MySqlSourceDeleteFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceDeleteFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceDeleteFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceDeleteFixture {
    const TABLE: &'static str = "test_delete_rows";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                `value` INT NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str, value: i32) {
        let query = format!(
            "INSERT INTO `{}` (name, `value`) VALUES (?, ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .bind(value)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceDeleteFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture that deletes by a `primary_key_column` with no unique index.
///
/// Every row shares one `batch_no`, so `DELETE ... WHERE batch_no IN (...)` would wipe
/// rows the connector never read. The table is created after the runtime starts,
/// which leaves the check to the first poll that reads from it.
pub struct MySqlSourceNonUniqueKeyDeleteFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceNonUniqueKeyDeleteFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceNonUniqueKeyDeleteFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceNonUniqueKeyDeleteFixture {
    const TABLE: &'static str = "test_non_unique_key_delete";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                batch_no INT NOT NULL,
                name VARCHAR(255) NOT NULL,
                INDEX (batch_no)
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!(
            "INSERT INTO `{}` (batch_no, name) VALUES (1, ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceNonUniqueKeyDeleteFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(),
            "batch_no".to_string(),
        );
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture that deletes by a nullable `UNIQUE` key, which passes the
/// unique-index check but can hold rows no cleanup can address.
pub struct MySqlSourceNullKeyDeleteFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceNullKeyDeleteFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceNullKeyDeleteFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceNullKeyDeleteFixture {
    const TABLE: &'static str = "test_null_key_delete";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        self.execute(
            pool,
            "CREATE TABLE `{table}` (id INT AUTO_INCREMENT PRIMARY KEY, sku VARCHAR(32) NULL UNIQUE)",
        )
        .await;
    }

    /// One statement, so no poll can read the valid row alone.
    pub async fn insert_valid_and_null_key(&self, pool: &Pool<MySql>) {
        self.execute(pool, "INSERT INTO `{table}` (sku) VALUES ('sku-a'), (NULL)")
            .await;
    }

    pub async fn repair_null_key(&self, pool: &Pool<MySql>) {
        self.execute(pool, "UPDATE `{table}` SET sku = 'sku-b' WHERE sku IS NULL")
            .await;
    }

    async fn execute(&self, pool: &Pool<MySql>, query: &str) {
        let query = query.replace("{table}", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to run fixture query: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceNullKeyDeleteFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "sku".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture that deletes by a natural key while tracking an auto-increment.
///
/// `sku` is the primary key and `seq` the tracking column, so a `REPLACE` keeps the
/// key but gives the row a new tracking value. A trigger can block deletes, which
/// keeps a delivered batch's cleanup pending in the saved state across a restart.
/// `QUEUE_QUERY` swaps the built query for a `custom_query` with no `$offset`, where
/// deleting the rows is the only thing that moves the poll forward.
pub struct MySqlSourceReusedKeyFixture<const QUEUE_QUERY: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceReusedKeyDeleteFixture = MySqlSourceReusedKeyFixture<false>;
pub type MySqlSourceReusedKeyQueueFixture = MySqlSourceReusedKeyFixture<true>;

impl<const QUEUE_QUERY: bool> MySqlOps for MySqlSourceReusedKeyFixture<QUEUE_QUERY> {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const QUEUE_QUERY: bool> MySqlSourceOps for MySqlSourceReusedKeyFixture<QUEUE_QUERY> {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const QUEUE_QUERY: bool> MySqlSourceReusedKeyFixture<QUEUE_QUERY> {
    const TABLE: &'static str = "test_reused_key_delete";
    const TRIGGER: &'static str = "test_reused_key_block_delete";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                sku VARCHAR(32) NOT NULL PRIMARY KEY,
                seq BIGINT NOT NULL AUTO_INCREMENT UNIQUE,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    /// One statement, so a poll cannot catch only some of the rows.
    pub async fn replace_rows(&self, pool: &Pool<MySql>, rows: &[(&str, &str)]) {
        let values = vec!["(?, ?)"; rows.len()].join(", ");
        let query = format!("REPLACE INTO `{}` (sku, name) VALUES {values}", Self::TABLE);
        let mut statement = sqlx::query(sqlx::AssertSqlSafe(query));
        for (sku, name) in rows {
            statement = statement.bind(*sku).bind(*name);
        }
        statement
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to replace rows: {e}"));
    }

    pub async fn has_row(&self, pool: &Pool<MySql>, sku: &str) -> bool {
        let query = format!("SELECT COUNT(*) FROM `{}` WHERE sku = ?", Self::TABLE);
        let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query))
            .bind(sku)
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to count rows: {e}"));
        count.0 > 0
    }

    // CREATE TRIGGER is not allowed through PREPARE, so these go over the text protocol.
    pub async fn block_deletes(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TRIGGER `{}` BEFORE DELETE ON `{}` FOR EACH ROW \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'delete blocked by test'",
            Self::TRIGGER,
            Self::TABLE
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create trigger: {e}"));
    }

    pub async fn allow_deletes(&self, pool: &Pool<MySql>) {
        let query = format!("DROP TRIGGER `{}`", Self::TRIGGER);
        sqlx::raw_sql(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to drop trigger: {e}"));
    }
}

#[async_trait]
impl<const QUEUE_QUERY: bool> TestFixture for MySqlSourceReusedKeyFixture<QUEUE_QUERY> {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "seq".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "sku".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        if QUEUE_QUERY {
            envs.insert(
                ENV_SOURCE_CUSTOM_QUERY.to_string(),
                "SELECT * FROM $table ORDER BY seq LIMIT $limit".to_string(),
            );
        }
        envs
    }
}

/// MySQL source fixture whose `custom_query` computes the tracking column while
/// `delete_after_read` is set.
///
/// The cleanup bounds the rows it deletes by the tracking column, which a computed
/// column cannot back. `TABLE_AT_STARTUP` decides which check sees it: `open()` when
/// the table already exists, or the first poll after it is created when it does not.
pub struct MySqlSourceComputedTrackingDeleteFixture<const TABLE_AT_STARTUP: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceComputedTrackingDeleteAtStartupFixture =
    MySqlSourceComputedTrackingDeleteFixture<true>;
pub type MySqlSourceComputedTrackingDeleteAtPollFixture =
    MySqlSourceComputedTrackingDeleteFixture<false>;

impl<const TABLE_AT_STARTUP: bool> MySqlOps
    for MySqlSourceComputedTrackingDeleteFixture<TABLE_AT_STARTUP>
{
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const TABLE_AT_STARTUP: bool> MySqlSourceOps
    for MySqlSourceComputedTrackingDeleteFixture<TABLE_AT_STARTUP>
{
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const TABLE_AT_STARTUP: bool> MySqlSourceComputedTrackingDeleteFixture<TABLE_AT_STARTUP> {
    const TABLE: &'static str = "test_computed_tracking_delete";

    pub async fn create_table(pool: &Pool<MySql>) -> Result<(), sqlx::Error> {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .map(|_| ())
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl<const TABLE_AT_STARTUP: bool> TestFixture
    for MySqlSourceComputedTrackingDeleteFixture<TABLE_AT_STARTUP>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        if TABLE_AT_STARTUP {
            let pool = container.create_pool().await?;
            Self::create_table(&pool)
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "MySqlSourceComputedTrackingDeleteFixture".to_string(),
                    message: format!("Failed to create table: {e}"),
                })?;
            pool.close().await;
        }
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(
            ENV_SOURCE_TRACKING_COLUMN.to_string(),
            "cursor_key".to_string(),
        );
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT *, id * 10 AS cursor_key FROM $table ORDER BY cursor_key LIMIT $limit"
                .to_string(),
        );
        envs
    }
}

/// MySQL source fixture with `processed_column` marking.
pub struct MySqlSourceMarkFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceMarkFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceMarkFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceMarkFixture {
    const TABLE: &'static str = "test_mark_rows";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                `value` INT NOT NULL,
                is_processed BOOLEAN NOT NULL DEFAULT FALSE
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str, value: i32) {
        let query = format!(
            "INSERT INTO `{}` (name, `value`, is_processed) VALUES (?, ?, ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .bind(value)
            .bind(false)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }

    pub async fn count_unprocessed(&self, pool: &Pool<MySql>) -> i64 {
        let query = format!(
            "SELECT COUNT(*) FROM `{}` WHERE is_processed = FALSE",
            Self::TABLE
        );
        let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query))
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to count rows: {e}"));
        count.0
    }

    pub async fn count_processed(&self, pool: &Pool<MySql>) -> i64 {
        let query = format!(
            "SELECT COUNT(*) FROM `{}` WHERE is_processed = TRUE",
            Self::TABLE
        );
        let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query))
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to count rows: {e}"));
        count.0
    }
}

#[async_trait]
impl TestFixture for MySqlSourceMarkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_PROCESSED_COLUMN.to_string(),
            "is_processed".to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose `processed_column` does not exist while its `custom_query`
/// filters on the real column.
///
/// The query works, so without a schema check the rows are published before the mark
/// fails. `TABLE_AT_STARTUP` decides which check sees it: `open()` when the table
/// already exists, or the first poll after it is created when it does not.
pub struct MySqlSourceWrongProcessedColumnFixture<const TABLE_AT_STARTUP: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceWrongProcessedColumnAtStartupFixture =
    MySqlSourceWrongProcessedColumnFixture<true>;
pub type MySqlSourceWrongProcessedColumnAtPollFixture =
    MySqlSourceWrongProcessedColumnFixture<false>;

impl<const TABLE_AT_STARTUP: bool> MySqlOps
    for MySqlSourceWrongProcessedColumnFixture<TABLE_AT_STARTUP>
{
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const TABLE_AT_STARTUP: bool> MySqlSourceOps
    for MySqlSourceWrongProcessedColumnFixture<TABLE_AT_STARTUP>
{
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const TABLE_AT_STARTUP: bool> MySqlSourceWrongProcessedColumnFixture<TABLE_AT_STARTUP> {
    const TABLE: &'static str = "test_wrong_processed_column";

    pub async fn create_table(pool: &Pool<MySql>) -> Result<(), sqlx::Error> {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                is_processed BOOLEAN NOT NULL DEFAULT FALSE
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .map(|_| ())
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl<const TABLE_AT_STARTUP: bool> TestFixture
    for MySqlSourceWrongProcessedColumnFixture<TABLE_AT_STARTUP>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        if TABLE_AT_STARTUP {
            let pool = container.create_pool().await?;
            Self::create_table(&pool)
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "MySqlSourceWrongProcessedColumnFixture".to_string(),
                    message: format!("Failed to create table: {e}"),
                })?;
            pool.close().await;
        }
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_PROCESSED_COLUMN.to_string(),
            "processed".to_string(),
        );
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT * FROM $table WHERE is_processed = FALSE ORDER BY id LIMIT $limit".to_string(),
        );
        envs
    }
}

/// MySQL source fixture with `delete_after_read` on a parent and its child table.
///
/// `TABLES_AT_STARTUP` decides which check sees the foreign key: `open()`, or the first
/// poll after the child is created.
pub struct MySqlSourceCascadeFixture<const TABLES_AT_STARTUP: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceCascadeAtStartupFixture = MySqlSourceCascadeFixture<true>;
pub type MySqlSourceCascadeAtPollFixture = MySqlSourceCascadeFixture<false>;

impl<const TABLES_AT_STARTUP: bool> MySqlOps for MySqlSourceCascadeFixture<TABLES_AT_STARTUP> {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const TABLES_AT_STARTUP: bool> MySqlSourceOps
    for MySqlSourceCascadeFixture<TABLES_AT_STARTUP>
{
    fn table_name(&self) -> &str {
        Self::PARENT
    }
}

impl<const TABLES_AT_STARTUP: bool> MySqlSourceCascadeFixture<TABLES_AT_STARTUP> {
    const PARENT: &'static str = "test_customers";
    const CHILD: &'static str = "test_orders";

    pub async fn create_parent(pool: &Pool<MySql>) -> Result<(), sqlx::Error> {
        let query = format!("CREATE TABLE `{}` (id INT PRIMARY KEY)", Self::PARENT);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .map(|_| ())
    }

    pub async fn create_child(pool: &Pool<MySql>, delete_rule: &str) -> Result<(), sqlx::Error> {
        let query = format!(
            "CREATE TABLE `{}` (
                id INT PRIMARY KEY,
                customer_id INT,
                FOREIGN KEY (customer_id) REFERENCES `{}` (id) ON DELETE {delete_rule}
            )",
            Self::CHILD,
            Self::PARENT
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .map(|_| ())
    }

    pub async fn insert_parent(&self, pool: &Pool<MySql>, id: i32) {
        let query = format!("INSERT INTO `{}` (id) VALUES (?)", Self::PARENT);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert parent: {e}"));
    }
}

#[async_trait]
impl<const TABLES_AT_STARTUP: bool> TestFixture for MySqlSourceCascadeFixture<TABLES_AT_STARTUP> {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        if TABLES_AT_STARTUP {
            let pool = container.create_pool().await?;
            let failed = |e: sqlx::Error| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceCascadeFixture".to_string(),
                message: format!("Failed to create tables: {e}"),
            };
            Self::create_parent(&pool).await.map_err(failed)?;
            Self::create_child(&pool, "CASCADE").await.map_err(failed)?;
            pool.close().await;
        }
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let tables = format!("{},{}", Self::PARENT, Self::CHILD);
        let mut envs = base_envs(&self.container, &tables, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture with `delete_after_read` on a parent and a child that references
/// it through a `RESTRICT` foreign key, both configured.
///
/// An unread child row would fail the parent's delete, and the pending cleanup keeps
/// that row from being read, so `open()` has to refuse.
pub struct MySqlSourceRestrictFixture {
    container: MySqlContainer,
}

#[async_trait]
impl TestFixture for MySqlSourceRestrictFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        let failed = |e: sqlx::Error| TestBinaryError::FixtureSetup {
            fixture_type: "MySqlSourceRestrictFixture".to_string(),
            message: format!("Failed to create tables: {e}"),
        };
        MySqlSourceCascadeAtStartupFixture::create_parent(&pool)
            .await
            .map_err(failed)?;
        MySqlSourceCascadeAtStartupFixture::create_child(&pool, "RESTRICT")
            .await
            .map_err(failed)?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let tables = format!(
            "{},{}",
            MySqlSourceCascadeAtStartupFixture::PARENT,
            MySqlSourceCascadeAtStartupFixture::CHILD
        );
        let mut envs = base_envs(&self.container, &tables, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` filters with `id >= $offset`.
///
/// Every poll returns the row the cursor came from again. Without cleanup nothing
/// removes it, so only skipping it keeps idle polls from publishing it again.
pub struct MySqlSourceInclusiveOffsetFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceInclusiveOffsetFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceInclusiveOffsetFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceInclusiveOffsetFixture {
    const TABLE: &'static str = "test_inclusive_offset";

    /// One statement, so a poll sees every row or none of them.
    pub async fn create_table_with_rows(&self, pool: &Pool<MySql>, count: usize) {
        let create = format!(
            "CREATE TABLE `{}` (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255) NOT NULL)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(create))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
        let values = (0..count)
            .map(|i| format!("('row_{i}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let insert = format!("INSERT INTO `{}` (name) VALUES {values}", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(insert))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert rows: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceInclusiveOffsetFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT * FROM $table WHERE id >= $offset ORDER BY id LIMIT $limit".to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture with `delete_after_read` on a parent and a child that get their
/// `ON DELETE CASCADE` foreign key only after the connector verified the parent.
pub struct MySqlSourceLateForeignKeyFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceLateForeignKeyFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceLateForeignKeyFixture {
    fn table_name(&self) -> &str {
        Self::PARENT
    }
}

impl MySqlSourceLateForeignKeyFixture {
    const PARENT: &'static str = "test_customers";
    const CHILD: &'static str = "test_orders";

    async fn create_tables(pool: &Pool<MySql>) -> Result<(), sqlx::Error> {
        let parent = format!("CREATE TABLE `{}` (id INT PRIMARY KEY)", Self::PARENT);
        let child = format!(
            "CREATE TABLE `{}` (id INT PRIMARY KEY, customer_id INT)",
            Self::CHILD
        );
        for query in [parent, child] {
            sqlx::query(sqlx::AssertSqlSafe(query))
                .execute(pool)
                .await?;
        }
        Ok(())
    }

    pub async fn add_foreign_key(&self, pool: &Pool<MySql>) {
        let query = format!(
            "ALTER TABLE `{}` ADD FOREIGN KEY (customer_id) REFERENCES `{}` (id) \
             ON DELETE CASCADE",
            Self::CHILD,
            Self::PARENT
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to add foreign key: {e}"));
    }

    pub async fn insert_parent(&self, pool: &Pool<MySql>, id: i32) {
        let query = format!("INSERT INTO `{}` (id) VALUES (?)", Self::PARENT);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert parent: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceLateForeignKeyFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        Self::create_tables(&pool)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceLateForeignKeyFixture".to_string(),
                message: format!("Failed to create tables: {e}"),
            })?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let tables = format!("{},{}", Self::PARENT, Self::CHILD);
        let mut envs = base_envs(&self.container, &tables, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture with `processed_column` on a parent and a child whose foreign
/// key includes that column with `ON UPDATE CASCADE`, so marking a parent marks its
/// children too.
pub struct MySqlSourceUpdateCascadeFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceUpdateCascadeFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceUpdateCascadeFixture {
    fn table_name(&self) -> &str {
        Self::PARENT
    }
}

impl MySqlSourceUpdateCascadeFixture {
    const PARENT: &'static str = "test_parents";
    const CHILD: &'static str = "test_children";

    async fn create_tables(pool: &Pool<MySql>) -> Result<(), sqlx::Error> {
        let parent = format!(
            "CREATE TABLE `{}` (
                id INT PRIMARY KEY,
                is_processed BOOLEAN NOT NULL DEFAULT FALSE,
                UNIQUE (id, is_processed)
            )",
            Self::PARENT
        );
        let child = format!(
            "CREATE TABLE `{}` (
                id INT PRIMARY KEY,
                parent_id INT,
                is_processed BOOLEAN NOT NULL DEFAULT FALSE,
                FOREIGN KEY (parent_id, is_processed)
                    REFERENCES `{}` (id, is_processed) ON UPDATE CASCADE
            )",
            Self::CHILD,
            Self::PARENT
        );
        for query in [parent, child] {
            sqlx::query(sqlx::AssertSqlSafe(query))
                .execute(pool)
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl TestFixture for MySqlSourceUpdateCascadeFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        Self::create_tables(&pool)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceUpdateCascadeFixture".to_string(),
                message: format!("Failed to create tables: {e}"),
            })?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let tables = format!("{},{}", Self::PARENT, Self::CHILD);
        let mut envs = base_envs(&self.container, &tables, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_PROCESSED_COLUMN.to_string(),
            "is_processed".to_string(),
        );
        envs
    }
}

/// MySQL source fixture that marks by a natural key whose unique index can be dropped.
///
/// `sku` is the `primary_key_column` and `seq` the tracking column. The table is
/// created after the runtime starts, so the first poll verifies `sku` as unique and
/// caches that, which a later `DROP INDEX` leaves stale.
pub struct MySqlSourceDroppedUniqueKeyFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceDroppedUniqueKeyFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceDroppedUniqueKeyFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceDroppedUniqueKeyFixture {
    const TABLE: &'static str = "test_dropped_unique_key";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                seq INT AUTO_INCREMENT PRIMARY KEY,
                sku VARCHAR(64) NOT NULL,
                is_processed BOOLEAN NOT NULL DEFAULT FALSE,
                UNIQUE KEY sku_unique (sku)
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn drop_unique_key(&self, pool: &Pool<MySql>) {
        let query = format!("ALTER TABLE `{}` DROP INDEX sku_unique", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to drop unique key: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, sku: &str) {
        let query = format!("INSERT INTO `{}` (sku) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(sku)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }

    pub async fn is_processed(&self, pool: &Pool<MySql>, sku: &str) -> bool {
        let query = format!(
            "SELECT COUNT(*) FROM `{}` WHERE sku = ? AND is_processed = TRUE",
            Self::TABLE
        );
        let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query))
            .bind(sku)
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to count rows: {e}"));
        count.0 > 0
    }

    pub async fn count_processed(&self, pool: &Pool<MySql>) -> i64 {
        let query = format!(
            "SELECT COUNT(*) FROM `{}` WHERE is_processed = TRUE",
            Self::TABLE
        );
        let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(query))
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to count rows: {e}"));
        count.0
    }
}

#[async_trait]
impl TestFixture for MySqlSourceDroppedUniqueKeyFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "seq".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "sku".to_string());
        envs.insert(
            ENV_SOURCE_PROCESSED_COLUMN.to_string(),
            "is_processed".to_string(),
        );
        envs
    }
}

/// MySQL source fixture tracking a `VARCHAR` column that holds digit-like values.
///
/// MySQL orders this column by collation, so `'100'` sorts before `'2'`. If the
/// offset is written into the query as a bare number, MySQL converts the column and
/// the literal to a double and the filter compares numerically while `ORDER BY`
/// compares by collation. The cursor then climbs to the numeric maximum and every
/// value below it becomes unreachable, however far its collation order says it
/// should still be read.
///
/// `ALIASED_CURSOR` tracks a `custom_query` alias of `code` instead of the column
/// itself. The table has no column of that name, so `information_schema` cannot
/// type it and the first poll filters with a kind nothing has resolved yet.
pub struct MySqlSourceTextTrackingFixture<const ALIASED_CURSOR: bool = false> {
    container: MySqlContainer,
}

pub type MySqlSourceAliasedTextTrackingFixture = MySqlSourceTextTrackingFixture<true>;

impl<const ALIASED_CURSOR: bool> MySqlOps for MySqlSourceTextTrackingFixture<ALIASED_CURSOR> {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const ALIASED_CURSOR: bool> MySqlSourceOps for MySqlSourceTextTrackingFixture<ALIASED_CURSOR> {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const ALIASED_CURSOR: bool> MySqlSourceTextTrackingFixture<ALIASED_CURSOR> {
    const TABLE: &'static str = "test_text_tracking";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                code VARCHAR(8) NOT NULL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, code: &str) {
        let query = format!("INSERT INTO `{}` (code, name) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(code)
            .bind(format!("row_{code}"))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }

    /// One transaction, so a poll sees every code or none of them.
    pub async fn insert_rows(&self, pool: &Pool<MySql>, codes: &[&str]) {
        let query = format!("INSERT INTO `{}` (code, name) VALUES (?, ?)", Self::TABLE);
        let mut tx = pool
            .begin()
            .await
            .unwrap_or_else(|e| panic!("Failed to begin transaction: {e}"));
        for code in codes {
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .bind(code)
                .bind(format!("row_{code}"))
                .execute(&mut *tx)
                .await
                .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
        }
        tx.commit()
            .await
            .unwrap_or_else(|e| panic!("Failed to commit rows: {e}"));
    }
}

#[async_trait]
impl<const ALIASED_CURSOR: bool> TestFixture for MySqlSourceTextTrackingFixture<ALIASED_CURSOR> {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        if ALIASED_CURSOR {
            envs.insert(
                ENV_SOURCE_TRACKING_COLUMN.to_string(),
                "cursor_code".to_string(),
            );
            envs.insert(
                ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(),
                "code".to_string(),
            );
            envs.insert(
                ENV_SOURCE_CUSTOM_QUERY.to_string(),
                "SELECT *, code AS cursor_code FROM $table WHERE code > $offset ORDER BY code \
                 LIMIT $limit"
                    .to_string(),
            );
        } else {
            envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "code".to_string());
        }
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture tracking a `DECIMAL(65,30)` column, wider than `rust_decimal`'s
/// 28 places. A cursor rounded up past an unread value strands that row forever.
pub struct MySqlSourceDecimalTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceDecimalTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceDecimalTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceDecimalTrackingFixture {
    const TABLE: &'static str = "test_decimal_tracking";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                amount DECIMAL(65,30) NOT NULL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, amount: &str) {
        let query = format!("INSERT INTO `{}` (amount, name) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(amount)
            .bind(format!("row_{amount}"))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceDecimalTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "amount".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture with a `TIME(6)` column holding values outside one day.
///
/// `TIME` is a signed interval of up to 838 hours, so a negative or multi-day value
/// is as valid as a time of day. The tracking column is an auto-increment `id`.
pub struct MySqlSourceTimeColumnFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceTimeColumnFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceTimeColumnFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceTimeColumnFixture {
    const TABLE: &'static str = "test_time_column";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                elapsed TIME(6) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, elapsed: &str) {
        let query = format!("INSERT INTO `{}` (elapsed) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(elapsed)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceTimeColumnFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` orders rows descending by a computed
/// column that does not exist on the table.
///
/// `information_schema` has no row for `tracking_id`, so the comparison order can
/// only come from the type MySQL reports for it in the result set. Without that,
/// descending values like 100, 99 read as a decrease numerically and an increase by
/// collation, the two disagree, and the batch is let through - skipping every row
/// below the top of the first batch, permanently.
pub struct MySqlSourceComputedTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceComputedTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceComputedTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceComputedTrackingFixture {
    const TABLE: &'static str = "test_computed_tracking";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    /// Takes explicit ids because which ids are used is the point of the test.
    pub async fn insert_rows(&self, pool: &Pool<MySql>, ids: &[i32]) {
        let query = format!("INSERT INTO `{}` (id, name) VALUES (?, ?)", Self::TABLE);
        let mut tx = pool
            .begin()
            .await
            .unwrap_or_else(|e| panic!("Failed to begin transaction: {e}"));
        for id in ids {
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .bind(id)
                .bind(format!("row_{id}"))
                .execute(&mut *tx)
                .await
                .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
        }
        tx.commit()
            .await
            .unwrap_or_else(|e| panic!("Failed to commit rows: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceComputedTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(
            ENV_SOURCE_TRACKING_COLUMN.to_string(),
            "tracking_id".to_string(),
        );
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT *, id AS tracking_id FROM $table WHERE id > $offset \
             ORDER BY tracking_id DESC LIMIT $limit"
                .to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` orders rows descending.
///
/// The rows are correctly readable, but the batch's tracking values decrease, so
/// the cursor would move backwards and skip rows. Exercises the ordering guard:
/// the connector must publish nothing and disable the table rather than advance
/// its offset.
pub struct MySqlSourceDescendingQueryFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceDescendingQueryFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceDescendingQueryFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceDescendingQueryFixture {
    const TABLE: &'static str = "test_descending_rows";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    /// One transaction, so a poll sees every row or none of them.
    pub async fn insert_rows(&self, pool: &Pool<MySql>, names: &[String]) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        let mut tx = pool
            .begin()
            .await
            .unwrap_or_else(|e| panic!("Failed to begin transaction: {e}"));
        for name in names {
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .bind(name)
                .execute(&mut *tx)
                .await
                .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
        }
        tx.commit()
            .await
            .unwrap_or_else(|e| panic!("Failed to commit rows: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceDescendingQueryFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT * FROM $table WHERE id > $offset ORDER BY id DESC LIMIT $limit".to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` opens with `WITH` but deletes rows.
///
/// The startup check reads only the first token, so the query passes it. No cleanup
/// option is set, so any row that disappears was deleted by the poll itself.
pub struct MySqlSourceWritingQueryFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceWritingQueryFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceWritingQueryFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceWritingQueryFixture {
    const TABLE: &'static str = "test_writing_query";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (id INT AUTO_INCREMENT PRIMARY KEY)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    /// One statement, so a poll sees every row or none of them.
    pub async fn insert_rows(&self, pool: &Pool<MySql>, count: usize) {
        let values = vec!["()"; count].join(", ");
        let query = format!("INSERT INTO `{}` () VALUES {values}", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert rows: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceWritingQueryFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "WITH batch AS (SELECT id FROM $table WHERE id > $offset ORDER BY id) \
             DELETE FROM $table WHERE id IN (SELECT id FROM batch)"
                .to_string(),
        );
        envs
    }
}

/// MySQL source fixture that lists one table twice, once qualified with the default
/// database, so only a check that knows that database can notice.
pub struct MySqlSourceRepeatedTableFixture {
    container: MySqlContainer,
}

#[async_trait]
impl TestFixture for MySqlSourceRepeatedTableFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, "test_repeated,test.test_repeated", "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` aliases the tracking column away.
///
/// `SELECT id AS row_id` returns a result set with no `id` in it, so no row can yield
/// a cursor. The connector would otherwise publish every row and leave the offset
/// unset, replaying the same result set on every poll forever. The column exists on
/// the table, so the startup probe passes and only the result set can catch this.
pub struct MySqlSourceAliasedTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceAliasedTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceAliasedTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceAliasedTrackingFixture {
    const TABLE: &'static str = "test_aliased_tracking";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceAliasedTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT id AS row_id, name FROM $table WHERE id > $offset \
             ORDER BY row_id LIMIT $limit"
                .to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose tracking column is projected but NULL.
///
/// A NULL yields no cursor, so publishing the row would advance nothing and the same
/// rows would be re-read forever. Unlike a missing column this is the row's own value,
/// which an `UPDATE` can fix, so the table must stay enabled and recover on its own
/// once it is. The column is nullable and a `custom_query` is set, which is exactly
/// the combination the startup probe cannot decide: a query can filter NULLs out of a
/// nullable column just as easily as a join can put them into a `NOT NULL` one.
pub struct MySqlSourceNullTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceNullTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceNullTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceNullTrackingFixture {
    const TABLE: &'static str = "test_null_tracking";
    /// Any fixed point in the past; `+ id` spreads the repaired rows out in `id`
    /// order so the batch that follows the repair is ascending.
    const BACKFILL_EPOCH: i64 = 1_700_000_000;
    /// Below every repaired value.
    const INITIAL_OFFSET: &'static str = "2000-01-01 00:00:00";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                updated_at DATETIME NULL,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    /// Inserts a row whose tracking column is NULL.
    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!(
            "INSERT INTO `{}` (updated_at, name) VALUES (NULL, ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }

    /// Gives every row a usable tracking value, as an operator repairing the data
    /// would. Distinct and ascending by `id`, so the repaired batch is ordered. The
    /// table was never disabled, so the next poll must pick every row up.
    pub async fn backfill_tracking_values(&self, pool: &Pool<MySql>) {
        let query = format!(
            "UPDATE `{}` SET updated_at = FROM_UNIXTIME({} + id) WHERE updated_at IS NULL",
            Self::TABLE,
            Self::BACKFILL_EPOCH
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to backfill tracking values: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceNullTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(
            ENV_SOURCE_TRACKING_COLUMN.to_string(),
            "updated_at".to_string(),
        );
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_INITIAL_OFFSET.to_string(),
            Self::INITIAL_OFFSET.to_string(),
        );
        // `IS NULL` is what puts the unusable rows in the result set at all: a NULL
        // fails every comparison, so the $offset filter alone would hide them and the
        // connector would have nothing to reject.
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT * FROM $table WHERE (updated_at > $offset OR updated_at IS NULL) \
             ORDER BY updated_at LIMIT $limit"
                .to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture for a queue `custom_query` that skips a row by its status,
/// followed by a restart with the built-in query.
pub struct MySqlSourceQueueSwitchFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceQueueSwitchFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceQueueSwitchFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceQueueSwitchFixture {
    const TABLE: &'static str = "test_queue_switch";

    /// A source outside the runtime, whose config the harness cannot change on a restart.
    pub fn source(&self, custom_query: Option<&str>, state: Option<ConnectorState>) -> MySqlSource {
        let mut config = serde_json::json!({
            "connection_string": self.container.connection_string,
            "tables": [Self::TABLE],
            "poll_interval": "10ms",
            "tracking_column": "id",
            "processed_column": "is_processed",
        });
        if let Some(query) = custom_query {
            config["custom_query"] = query.into();
        }
        let config = serde_json::from_value(config).expect("Failed to build source config");
        MySqlSource::new(1, config, state)
    }

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE `{}` (
                id INT PRIMARY KEY,
                status VARCHAR(16) NOT NULL,
                is_processed BOOLEAN NOT NULL DEFAULT FALSE
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, id: i32, status: &str) {
        let query = format!("INSERT INTO `{}` (id, status) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .bind(status)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceQueueSwitchFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        base_envs(&self.container, Self::TABLE, "json")
    }
}

/// MySQL source fixture whose connector user can lose access to the table while a
/// cleanup is pending.
pub struct MySqlSourceRevokedTableFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceRevokedTableFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceRevokedTableFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceRevokedTableFixture {
    const TABLE: &'static str = "test_revoked";
    const USER: &'static str = "connector";

    /// A source outside the runtime that connects as the restricted user.
    pub fn source(&self, state: Option<ConnectorState>) -> MySqlSource {
        let connection_string = self.container.connection_string.replacen(
            "mysql://root@",
            &format!("mysql://{0}:{0}@", Self::USER),
            1,
        );
        Self::build_source(&connection_string, Self::TABLE, state)
    }

    /// A source outside the runtime that connects as root and reads `table`.
    pub fn root_source(&self, table: &str, state: Option<ConnectorState>) -> MySqlSource {
        Self::build_source(&self.container.connection_string, table, state)
    }

    fn build_source(
        connection_string: &str,
        table: &str,
        state: Option<ConnectorState>,
    ) -> MySqlSource {
        let config = serde_json::json!({
            "connection_string": connection_string,
            "tables": [table],
            "poll_interval": "10ms",
            "tracking_column": "id",
            "processed_column": "is_processed",
        });
        let config = serde_json::from_value(config).expect("Failed to build source config");
        MySqlSource::new(1, config, state)
    }

    pub async fn create_table_and_user(&self, pool: &Pool<MySql>) {
        for query in [
            format!(
                "CREATE TABLE `{}` (id INT PRIMARY KEY, is_processed BOOLEAN NOT NULL DEFAULT FALSE)",
                Self::TABLE
            ),
            format!("INSERT INTO `{}` (id) VALUES (1)", Self::TABLE),
            format!("CREATE USER '{0}' IDENTIFIED BY '{0}'", Self::USER),
            // Access to another table keeps the database usable once this one is revoked.
            "CREATE TABLE `test_revoked_other` (id INT PRIMARY KEY)".to_string(),
            format!(
                "GRANT SELECT ON test.`test_revoked_other` TO '{}'",
                Self::USER
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(query))
                .execute(pool)
                .await
                .unwrap_or_else(|e| panic!("Failed to set up the table: {e}"));
        }
        self.grant(pool).await;
    }

    pub async fn grant(&self, pool: &Pool<MySql>) {
        self.set_access(pool, "GRANT", "TO").await;
    }

    pub async fn revoke(&self, pool: &Pool<MySql>) {
        self.set_access(pool, "REVOKE", "FROM").await;
    }

    async fn set_access(&self, pool: &Pool<MySql>, statement: &str, preposition: &str) {
        let query = format!(
            "{statement} SELECT, UPDATE ON test.`{}` {preposition} '{}'",
            Self::TABLE,
            Self::USER
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to {statement} access: {e}"));
    }

    pub async fn is_processed(&self, pool: &Pool<MySql>) -> bool {
        let query = format!("SELECT is_processed FROM `{}` WHERE id = 1", Self::TABLE);
        sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .fetch_one(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to read the row: {e}"))
    }
}

#[async_trait]
impl TestFixture for MySqlSourceRevokedTableFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        base_envs(&self.container, Self::TABLE, "json")
    }
}

/// MySQL source fixture whose tracking column is a `TIMESTAMP`.
///
/// `TIMESTAMP` is the one temporal type sqlx decodes into `DateTime<Utc>`, whose
/// display appends a ` UTC` no other column type carries. `DATETIME` decodes into
/// `NaiveDateTime` and renders without a suffix, which is why every other temporal
/// fixture here misses this path: the two are one keyword apart.
///
/// MySQL prefix-parses that suffix in a `SELECT`, so resuming works whichever way
/// the cursor is rendered and this fixture cannot discriminate that fix. It covers
/// the payload rendering, which must not move when the cursor rendering does, and
/// `TIMESTAMP` tracking working across a cursor boundary at all. The rendering that
/// only a `DELETE` can tell apart is covered by
/// `MySqlSourceTimestampDeleteFixture`.
pub struct MySqlSourceTimestampTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceTimestampTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceTimestampTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceTimestampTrackingFixture {
    const TABLE: &'static str = "test_timestamp_tracking";
    /// Any fixed point inside the `TIMESTAMP` range. Rows take `EPOCH + sequence`
    /// so their tracking values are distinct and ascending without depending on
    /// insert timing, which whole-second resolution would otherwise collide on.
    const EPOCH: i64 = 1_700_000_000;
    /// Below every row.
    const INITIAL_OFFSET: &'static str = "2000-01-01 00:00:00";

    /// A source outside the runtime, whose config the harness cannot change on a restart.
    pub fn source(
        &self,
        url_query: &str,
        table: &str,
        state: Option<ConnectorState>,
    ) -> MySqlSource {
        let config = serde_json::json!({
            "connection_string": format!("{}{url_query}", self.container.connection_string),
            "tables": [table],
            "poll_interval": "10ms",
            "tracking_column": "updated_at",
            "primary_key_column": "id",
        });
        let config = serde_json::from_value(config).expect("Failed to build source config");
        MySqlSource::new(1, config, state)
    }

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        // NOT NULL is explicit because `explicit_defaults_for_timestamp` (ON since
        // MySQL 8.0) makes a bare TIMESTAMP nullable, which the built-query path
        // refuses. No ON UPDATE clause either: a value that moves under the cursor
        // is the mutable-column case the connector documents as unsupported. UNIQUE
        // because the built-in query refuses a tracking column that can repeat.
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                updated_at TIMESTAMP(6) NOT NULL UNIQUE,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, sequence: i64, name: &str) {
        let query = format!(
            "INSERT INTO `{}` (updated_at, name) VALUES (FROM_UNIXTIME(?), ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(Self::EPOCH + sequence)
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceTimestampTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(
            ENV_SOURCE_TRACKING_COLUMN.to_string(),
            "updated_at".to_string(),
        );
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_INITIAL_OFFSET.to_string(),
            Self::INITIAL_OFFSET.to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture that deletes rows keyed by a `TIMESTAMP` tracking column.
///
/// `primary_key_column` is deliberately unset so it defaults to `tracking_column`,
/// which is the configuration that sends a `TIMESTAMP` value into the mark/delete
/// `WHERE pk IN (...)`. That predicate runs inside DML, where the default
/// `STRICT_TRANS_TABLES` turns a datetime conversion that a `SELECT` only warns
/// about into a hard error, so a value rendered with a zone suffix fails the
/// statement outright and the batch is never published. The column carries a
/// `UNIQUE` index because the connector refuses to delete by a key without one.
pub struct MySqlSourceTimestampDeleteFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceTimestampDeleteFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceTimestampDeleteFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceTimestampDeleteFixture {
    const TABLE: &'static str = "test_timestamp_delete";
    const EPOCH: i64 = 1_700_000_000;
    const INITIAL_OFFSET: &'static str = "2000-01-01 00:00:00";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                updated_at TIMESTAMP(6) NOT NULL UNIQUE,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, sequence: i64, name: &str) {
        let query = format!(
            "INSERT INTO `{}` (updated_at, name) VALUES (FROM_UNIXTIME(?), ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(Self::EPOCH + sequence)
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceTimestampDeleteFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(
            ENV_SOURCE_TRACKING_COLUMN.to_string(),
            "updated_at".to_string(),
        );
        envs.insert(
            ENV_SOURCE_INITIAL_OFFSET.to_string(),
            Self::INITIAL_OFFSET.to_string(),
        );
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose tracking column is a `JSON` column, with a
/// `custom_query` set.
///
/// A `JSON` column has no ordered scalar form, so it can never yield a cursor. The
/// startup probe rejects the type whether or not a `custom_query` is set, because a
/// projection cannot change it, and the connector must refuse to start rather than
/// poll a table it can never advance.
///
/// Unlike every other fixture here, the table is created during `setup()`: the
/// harness starts the connectors runtime before the test body runs, and a table that
/// does not exist yet defers validation instead of failing it.
pub struct MySqlSourceJsonTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceJsonTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceJsonTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceJsonTrackingFixture {
    const TABLE: &'static str = "test_json_tracking";

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!(
            "INSERT INTO `{}` (doc, name) VALUES (JSON_OBJECT('name', ?), ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceJsonTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                doc JSON NOT NULL,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(&pool)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceJsonTrackingFixture".to_string(),
                message: format!("Failed to create table: {e}"),
            })?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "doc".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit".to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose `tracking_column` differs in case from the column the
/// table declares.
///
/// MySQL matches column identifiers case-insensitively and so does the startup
/// probe, so `tracking_column = "ID"` against a column declared `id` starts up. The
/// result set then carries `id`, and the two sites this fixture reaches - the
/// projection check and the row loop that reads the tracking value - each leave the
/// table publishing nothing if they compare exactly.
///
/// The table is created during `setup()`, before the runtime starts, so the probe
/// runs against the real column instead of deferring. That also means the kind is
/// already resolved when the first query is built, which is why the result-set kind
/// lookup is out of reach here: matching exactly there would fall back to the
/// resolved kind and change nothing.
pub struct MySqlSourceCaseMismatchedTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceCaseMismatchedTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceCaseMismatchedTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceCaseMismatchedTrackingFixture {
    const TABLE: &'static str = "test_case_mismatched_tracking";

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceCaseMismatchedTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(&pool)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceCaseMismatchedTrackingFixture".to_string(),
                message: format!("Failed to create table: {e}"),
            })?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "ID".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` aliases a `tinyint(1)` column onto the
/// tracking column name.
///
/// The startup gate judges the column the table declares, so a `tinyint` named
/// directly is refused there. Under an alias the table has no such column at all,
/// the probe defers to the result set, and the value reaches the row loop: sqlx
/// names a width-1 tinyint `BOOLEAN` and decodes it to `true`/`false`, which has no
/// ordered scalar form and cannot be a cursor. That is caught per row rather than at
/// startup, which is the whole of what this fixture pins.
pub struct MySqlSourceTinyintTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceTinyintTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceTinyintTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceTinyintTrackingFixture {
    const TABLE: &'static str = "test_tinyint_tracking";

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!(
            "INSERT INTO `{}` (is_active, name) VALUES (TRUE, ?)",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceTinyintTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        // Created before the runtime starts so the probe takes the "the table has no
        // such column, assume custom_query projects it" branch rather than the one
        // for a table that does not exist yet.
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                is_active BOOLEAN NOT NULL,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(&pool)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceTinyintTrackingFixture".to_string(),
                message: format!("Failed to create table: {e}"),
            })?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "flag".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        // Ordered and filtered by `id`, so the only thing wrong with the batch is the
        // value the cursor would be taken from.
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT *, is_active AS flag FROM $table WHERE id > $offset ORDER BY id LIMIT $limit"
                .to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs
    }
}

/// MySQL source fixture tracking a `VARCHAR` declared `COLLATE utf8mb4_bin`, the
/// collation the README recommends for text tracking columns.
///
/// MySQL sets the BINARY flag on a `_bin` text column's result metadata, so sqlx
/// names it `VARBINARY` although it holds characters. `TABLE_AT_STARTUP` decides
/// whether `open()` types the column or the first poll of a table created later does.
pub struct MySqlSourceBinCollationTrackingFixture<const TABLE_AT_STARTUP: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceBinCollationTrackingAtStartupFixture =
    MySqlSourceBinCollationTrackingFixture<true>;
pub type MySqlSourceBinCollationTrackingAtPollFixture =
    MySqlSourceBinCollationTrackingFixture<false>;

impl<const TABLE_AT_STARTUP: bool> MySqlOps
    for MySqlSourceBinCollationTrackingFixture<TABLE_AT_STARTUP>
{
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const TABLE_AT_STARTUP: bool> MySqlSourceOps
    for MySqlSourceBinCollationTrackingFixture<TABLE_AT_STARTUP>
{
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const TABLE_AT_STARTUP: bool> MySqlSourceBinCollationTrackingFixture<TABLE_AT_STARTUP> {
    const TABLE: &'static str = "test_bin_collation_tracking";

    pub async fn create_table(pool: &Pool<MySql>) -> Result<(), sqlx::Error> {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                code VARCHAR(16) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .map(|_| ())
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, code: &str) {
        let query = format!("INSERT INTO `{}` (code, name) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(code)
            .bind(format!("row_{code}"))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl<const TABLE_AT_STARTUP: bool> TestFixture
    for MySqlSourceBinCollationTrackingFixture<TABLE_AT_STARTUP>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        if TABLE_AT_STARTUP {
            let pool = container.create_pool().await?;
            Self::create_table(&pool)
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "MySqlSourceBinCollationTrackingFixture".to_string(),
                    message: format!("Failed to create table: {e}"),
                })?;
            pool.close().await;
        }
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "code".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture whose table, created only after the runtime starts, tracks a
/// column of a type that has no usable cursor order.
///
/// `open()` cannot see the column, so the type has to be refused when the table
/// appears. `SET_COLUMN` picks `SET`, which result metadata reports as `CHAR` and
/// only `information_schema` can identify, over `VARBINARY`, whose base64 cursor
/// compares against raw bytes.
pub struct MySqlSourceLateTrackingTypeFixture<const SET_COLUMN: bool> {
    container: MySqlContainer,
}

pub type MySqlSourceLateBinaryTrackingFixture = MySqlSourceLateTrackingTypeFixture<false>;
pub type MySqlSourceLateSetTrackingFixture = MySqlSourceLateTrackingTypeFixture<true>;

impl<const SET_COLUMN: bool> MySqlOps for MySqlSourceLateTrackingTypeFixture<SET_COLUMN> {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl<const SET_COLUMN: bool> MySqlSourceOps for MySqlSourceLateTrackingTypeFixture<SET_COLUMN> {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl<const SET_COLUMN: bool> MySqlSourceLateTrackingTypeFixture<SET_COLUMN> {
    const TABLE: &'static str = "test_late_tracking_type";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let seq_type = if SET_COLUMN {
            "SET('a', 'b', 'c')"
        } else {
            "VARBINARY(16)"
        };
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                seq {seq_type} NOT NULL PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    /// `seq` takes one of the labels `a`, `b`, `c`, which both column types accept.
    pub async fn insert_row(&self, pool: &Pool<MySql>, seq: &str) {
        let query = format!("INSERT INTO `{}` (seq, name) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(seq)
            .bind(format!("row_{seq}"))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl<const SET_COLUMN: bool> TestFixture for MySqlSourceLateTrackingTypeFixture<SET_COLUMN> {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "seq".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture whose `custom_query` tracks `CAST(name AS BINARY)`.
///
/// The table exists at startup but has no column of that name, so `open()` defers the
/// type to the result set, which is the only place a computed column's type exists.
pub struct MySqlSourceComputedBinaryTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceComputedBinaryTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceComputedBinaryTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceComputedBinaryTrackingFixture {
    const TABLE: &'static str = "test_computed_binary_tracking";

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceComputedBinaryTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let pool = container.create_pool().await?;
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(&pool)
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "MySqlSourceComputedBinaryTrackingFixture".to_string(),
                message: format!("Failed to create table: {e}"),
            })?;
        pool.close().await;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "seq".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        // Filtered and ordered by `id`, so the only thing wrong with the batch is the
        // type of the column the cursor would be taken from.
        envs.insert(
            ENV_SOURCE_CUSTOM_QUERY.to_string(),
            "SELECT *, CAST(name AS BINARY) AS seq FROM $table WHERE id > $offset ORDER BY id \
             LIMIT $limit"
                .to_string(),
        );
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "false".to_string());
        envs
    }
}

/// MySQL source fixture publishing a nullable `TEXT` column as the payload.
pub struct MySqlSourceTextPayloadFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceTextPayloadFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceTextPayloadFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceTextPayloadFixture {
    const TABLE: &'static str = "test_text_payload";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                body TEXT CHARACTER SET utf8mb4 NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_body(&self, pool: &Pool<MySql>, body: Option<&str>) {
        let query = format!("INSERT INTO `{}` (body) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(body)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert body: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceTextPayloadFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "text");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PAYLOAD_COLUMN.to_string(), "body".to_string());
        envs.insert(ENV_SOURCE_PAYLOAD_FORMAT.to_string(), "text".to_string());
        envs
    }
}

/// MySQL source fixture with `TINYINT(1)` columns, which MySQL reports as `BOOLEAN`
/// whatever integer they store.
pub struct MySqlSourceBooleanFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceBooleanFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceBooleanFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceBooleanFixture {
    const TABLE: &'static str = "test_boolean";

    /// A source outside the runtime. With `delete_by_flag` it deletes by the unique
    /// `BOOLEAN` column.
    pub fn source(&self, delete_by_flag: bool) -> MySqlSource {
        let mut config = serde_json::json!({
            "connection_string": self.container.connection_string,
            "tables": [Self::TABLE],
            "poll_interval": "10ms",
            "tracking_column": "id",
        });
        if delete_by_flag {
            config["primary_key_column"] = "flag".into();
            config["delete_after_read"] = true.into();
        }
        let config = serde_json::from_value(config).expect("Failed to build source config");
        MySqlSource::new(1, config, None)
    }

    /// Replaces any table an earlier call created, so one container serves each type.
    pub async fn create_table(&self, pool: &Pool<MySql>, flag_type: &str) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE IF EXISTS `{}`",
            Self::TABLE
        )))
        .execute(pool)
        .await
        .unwrap_or_else(|e| panic!("Failed to drop table: {e}"));
        let query = format!(
            "CREATE TABLE `{}` (id INT PRIMARY KEY, flag {flag_type})",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, id: i32, flag: i16) {
        let query = format!("INSERT INTO `{}` (id, flag) VALUES (?, ?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(id)
            .bind(flag)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceBooleanFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        base_envs(&self.container, Self::TABLE, "json")
    }
}

/// MySQL source fixture whose tracking column has an index that is not unique, so two
/// rows can share a tracking value.
pub struct MySqlSourceNonUniqueTrackingFixture {
    container: MySqlContainer,
}

impl MySqlOps for MySqlSourceNonUniqueTrackingFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceNonUniqueTrackingFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceNonUniqueTrackingFixture {
    const TABLE: &'static str = "test_non_unique_tracking";

    /// A source outside the runtime that tracks the non-unique `seq` column.
    pub fn source(&self, custom_query: Option<&str>) -> MySqlSource {
        let mut config = serde_json::json!({
            "connection_string": self.container.connection_string,
            "tables": [Self::TABLE],
            "poll_interval": "10ms",
            "tracking_column": "seq",
            "primary_key_column": "id",
            "batch_size": 2,
            "initial_offset": "0",
        });
        if let Some(query) = custom_query {
            config["custom_query"] = query.into();
        }
        let config = serde_json::from_value(config).expect("Failed to build source config");
        MySqlSource::new(1, config, None)
    }

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE `{}` (id INT PRIMARY KEY, seq INT NOT NULL, INDEX (seq))",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }
}

#[async_trait]
impl TestFixture for MySqlSourceNonUniqueTrackingFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        Ok(Self { container })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        base_envs(&self.container, Self::TABLE, "json")
    }
}

/// HTTP state server whose saves answer `503` until the test restores them. A failed
/// save after a send makes the runtime Nack the batch that Iggy already holds.
struct FailingStateStore {
    body: StdMutex<Option<Vec<u8>>>,
    version: AtomicU64,
    failing: AtomicBool,
    failed_saves: AtomicU64,
}

struct FailingStateResponder(Arc<FailingStateStore>);

impl Respond for FailingStateResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let store = &self.0;
        if request.method == Method::GET {
            let body = store.body.lock().expect("state store lock").clone();
            return body.map_or_else(
                || ResponseTemplate::new(404),
                |body| {
                    let etag = format!("\"v{}\"", store.version.load(Ordering::SeqCst));
                    ResponseTemplate::new(200)
                        .insert_header("etag", etag.as_str())
                        .set_body_bytes(body)
                },
            );
        }
        if store.failing.load(Ordering::SeqCst) {
            store.failed_saves.fetch_add(1, Ordering::SeqCst);
            return ResponseTemplate::new(503);
        }
        *store.body.lock().expect("state store lock") = Some(request.body.clone());
        let version = store.version.fetch_add(1, Ordering::SeqCst) + 1;
        ResponseTemplate::new(200).insert_header("etag", format!("\"v{version}\"").as_str())
    }
}

/// MySQL source fixture that deletes after read while its checkpoint saves fail.
pub struct MySqlSourceFailingStateFixture {
    container: MySqlContainer,
    state_server: MockServer,
    store: Arc<FailingStateStore>,
}

impl MySqlOps for MySqlSourceFailingStateFixture {
    fn container(&self) -> &MySqlContainer {
        &self.container
    }
}

impl MySqlSourceOps for MySqlSourceFailingStateFixture {
    fn table_name(&self) -> &str {
        Self::TABLE
    }
}

impl MySqlSourceFailingStateFixture {
    const TABLE: &'static str = "test_failing_state";

    pub async fn create_table(&self, pool: &Pool<MySql>) {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS `{}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(255) NOT NULL
            )",
            Self::TABLE
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to create table: {e}"));
    }

    pub async fn insert_row(&self, pool: &Pool<MySql>, name: &str) {
        let query = format!("INSERT INTO `{}` (name) VALUES (?)", Self::TABLE);
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(name)
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
    }

    pub fn failed_saves(&self) -> u64 {
        self.store.failed_saves.load(Ordering::SeqCst)
    }

    pub fn restore_saves(&self) {
        self.store.failing.store(false, Ordering::SeqCst);
    }
}

#[async_trait]
impl TestFixture for MySqlSourceFailingStateFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = MySqlContainer::start().await?;
        let state_server = MockServer::start().await;
        let store = Arc::new(FailingStateStore {
            body: StdMutex::new(None),
            version: AtomicU64::new(0),
            failing: AtomicBool::new(true),
            failed_saves: AtomicU64::new(0),
        });
        Mock::given(path("/source_mysql"))
            .respond_with(FailingStateResponder(store.clone()))
            .mount(&state_server)
            .await;
        Ok(Self {
            container,
            state_server,
            store,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = base_envs(&self.container, Self::TABLE, "json");
        envs.insert(ENV_SOURCE_TRACKING_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_PRIMARY_KEY_COLUMN.to_string(), "id".to_string());
        envs.insert(ENV_SOURCE_DELETE_AFTER_READ.to_string(), "true".to_string());
        envs.insert(ENV_SOURCE_INCLUDE_METADATA.to_string(), "true".to_string());
        envs.insert(
            "IGGY_CONNECTORS_STATE_HTTP_URL".to_string(),
            self.state_server.uri(),
        );
        // Short retries, so each failed save is Nacked quickly.
        for (name, value) in [
            ("IGGY_CONNECTORS_STATE_STORAGE", "http"),
            ("IGGY_CONNECTORS_STATE_HTTP_RETRY_MAX_ATTEMPTS", "1"),
            ("IGGY_CONNECTORS_STATE_HTTP_RETRY_INITIAL_BACKOFF", "10ms"),
            ("IGGY_CONNECTORS_STATE_HTTP_RETRY_MAX_BACKOFF", "50ms"),
        ] {
            envs.insert(name.to_string(), value.to_string());
        }
        envs
    }
}
