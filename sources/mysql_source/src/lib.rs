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

//! Polls MySQL tables into Iggy with a tracking-column cursor.

use async_trait::async_trait;
use base64::Engine;
use chrono::{NaiveDate, NaiveDateTime};
use futures::{StreamExt, TryStreamExt};
use humantime::Duration as HumanDuration;
use iggy_common::{DateTime, MAX_PAYLOAD_SIZE, Utc};
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source,
    source::SourceBatchResult, source_connector,
};
use secrecy::{ExposeSecret, SecretString};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sqlx::mysql::types::MySqlTime;
use sqlx::mysql::{MySqlColumn, MySqlConnection, MySqlDatabaseError, MySqlQueryResult, MySqlRow};
use sqlx::types::BigDecimal;
use sqlx::{
    AssertSqlSafe, Column, Connection, Decode, Executor, MySql, Pool, Row, SqlSafeStr, Statement,
    Type, TypeInfo, ValueRef, mysql::MySqlPoolOptions,
};
use std::borrow::Cow;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

source_connector!(MySqlSource);

const DEFAULT_BATCH_SIZE: u32 = 1000;
const DEFAULT_MAX_CONNECTIONS: u32 = 10;
const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_RETRY_DELAY: &str = "1s";
const DEFAULT_POLL_INTERVAL: &str = "10s";

/// Fixed namespace so a given (source, table, key) always hashes to the same message id
/// across restarts. This is what makes a replayed row idempotent for downstream
/// dedup, so the value must never change once connectors are in the field.
const MESSAGE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x8f3b_1e6a_4c9d_4f2a_9b7c_0d1e_2f3a_4b5c);

/// A disabled table is skipped before anything is logged, so without a reminder the
/// only evidence a connector went dark is the single line written when it happened.
/// At the default 10s poll interval this repeats it every ten minutes.
const DISABLED_TABLES_LOG_INTERVAL: u64 = 60;

/// How many consecutive polls a table may end in `CursorRegression` before the repeat
/// stops reading as transient. Nothing is published in the meantime, so past this it
/// is a stall the operator has to see.
const CURSOR_REGRESSION_ERROR_THRESHOLD: u32 = 3;

/// Upper bound on applying a batch's staged mark/delete after its Ack. Keeps the Ack
/// inside the SDK's `BATCH_RESULT_TIMEOUT` (30s), past which it logs a warning.
const ACK_BATCH_TIMEOUT: Duration = Duration::from_secs(10);

/// MySQL rejects a prepared statement with more placeholders than this (error 1390), and
/// the mark/delete binds one per row of the batch.
const MAX_CLEANUP_BATCH_SIZE: u32 = 65_535;

/// How long a passed uniqueness check on the mark/delete key is trusted. A unique index
/// dropped while the connector runs is caught by the next check after this. In between,
/// a mark/delete that hits more rows than its keys is rolled back.
const CLEANUP_KEY_RECHECK_INTERVAL: Duration = Duration::from_secs(60);

/// Every how many polls an empty result makes the source ask for the cursor's type. A
/// type change is otherwise only seen on a returned row, and the stale filter may
/// return none.
const IDLE_TYPE_RECHECK_INTERVAL: u64 = 10;
const ER_NO_SUCH_TABLE: u16 = 1146;
const ER_BAD_DB_ERROR: u16 = 1049;

/// How many Acks in a row may leave mark/delete operations behind before the connector
/// stops. The operations stay in the persisted state and run again on restart.
const MAX_CONSECUTIVE_CLEANUP_FAILURES: u32 = 3;

/// Stages `MySQL` rows and advances the cursor once the batch is acknowledged.
#[derive(Debug)]
pub struct MySqlSource {
    id: u32,
    pool: Option<Pool<MySql>>,
    config: MySqlSourceConfig,
    state: Mutex<State>,
    /// A checkpoint was handed over but could not be decoded.
    unreadable_state: bool,
    pending_batch: Mutex<Option<PendingBatch>>,
    consecutive_cleanup_failures: AtomicU32,
    /// When each table was last confirmed safe to mark or delete from.
    verified_cleanup_keys: Mutex<HashMap<String, Instant>>,
    ignore_table_case: bool,
    verbose: bool,
    retry_delay: Duration,
    poll_interval: Duration,
    last_batch_full: AtomicBool,
    poisoned_tables: Mutex<HashSet<String>>,
    tracking_columns: Mutex<HashMap<String, TrackingColumn>>,
    /// Tables that did not exist at `open()`, so their tracking column is still unjudged.
    deferred_tracking_checks: Mutex<HashSet<String>>,
    polls: AtomicU64,
    cursor_regressions: Mutex<HashMap<String, u32>>,
    /// (table, column, MySQL type) already warned about, so a schema change warns again.
    reported_fallback_columns: Mutex<HashSet<(String, String, String)>>,
}

/// Runtime configuration of the polling source.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MySqlSourceConfig {
    /// `MySQL` connection URL, including authentication details.
    pub connection_string: SecretString,
    /// Tables to poll, each optionally qualified as `database.table`.
    pub tables: Vec<String>,
    /// Delay between polls when caught up.
    pub poll_interval: Option<String>,
    /// Row limit per table and poll.
    pub batch_size: Option<u32>,
    /// Unique, increasing column used to order rows and resume polling.
    pub tracking_column: Option<String>,
    /// Starting cursor for tables without a saved offset.
    #[serde(default, deserialize_with = "deserialize_offset")]
    pub initial_offset: Option<String>,
    /// Upper bound on open connections in the database pool.
    pub max_connections: Option<u32>,
    /// Read query that replaces the built-in polling query.
    pub custom_query: Option<String>,
    /// Convert column names to snake case when building the payload.
    pub snake_case_columns: Option<bool>,
    /// Include table and operation details in the emitted record.
    pub include_metadata: Option<bool>,
    /// Delete delivered rows. Takes precedence over marking them.
    pub delete_after_read: Option<bool>,
    /// Boolean column set on delivered rows.
    pub processed_column: Option<String>,
    /// Unique key used to delete or mark rows. Defaults to the tracking column.
    pub primary_key_column: Option<String>,
    /// Read message bytes from this column instead of serializing the row.
    pub payload_column: Option<String>,
    /// How `payload_column` is encoded: `bytea`, `text` or `json_direct`.
    pub payload_format: Option<String>,
    /// Log per-batch progress at info level instead of debug.
    pub verbose_logging: Option<bool>,
    /// Total attempts for a transient database failure, including the first.
    pub max_retries: Option<u32>,
    /// Base delay multiplied by the number of failed attempts.
    pub retry_delay: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum PayloadFormat {
    #[default]
    Json,
    Bytea,
    Text,
    JsonDirect,
}

struct ProcessedRow {
    message: ProducedMessage,
    tracking_value: Option<String>,
    row_pk: Option<PkValue>,
}

/// Why a table's batch could not be produced.
enum FetchError {
    Ordering(String),
    /// The batch opened below the cursor it was told to resume from, so the query's
    /// filter and the cursor disagree about what "past the offset" means. Retried
    /// rather than latched, because unlike a within-batch decrease it depends on the
    /// rows as much as on the query: a `custom_query` whose WHERE admits rows the
    /// cursor does not gate (an OR branch is the usual one) only fails while such a
    /// row is there, so it can clear without a config change.
    CursorRegression(String),
    MissingTrackingColumn(String),
    /// A name resolves to more than one projected column, so the last match would
    /// silently win. A property of the query, so it cannot clear.
    AmbiguousColumns(String),
    /// The cleanup key or cursor is not the configured table's own column, so it can
    /// name another row. A property of the query, so it cannot clear.
    ForeignCleanupColumn(String),
    /// The result set types the tracking column as something `open()` would have
    /// refused. A property of the query rather than of a row, so it cannot clear.
    UnusableTrackingType(String),
    UnusableTrackingValue(String),
    /// The row could be published but never deleted or marked.
    UnusableCleanupKey(String),
    /// Iggy would refuse the message, and with it the batch of every table.
    OversizedPayload(String),
    StaleOffsetKind(String),
    Other(Error),
}

impl From<Error> for FetchError {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

#[derive(Debug, Clone, Copy)]
struct TrackingColumn {
    kind: OffsetKind,
    /// Text under a collation `lexically_decreased` reproduces.
    verifiable_collation: bool,
}

impl TrackingColumn {
    const UNKNOWN: Self = Self {
        kind: OffsetKind::Unknown,
        verifiable_collation: false,
    };
}

/// A tracking column as `information_schema` describes it.
struct TrackingColumnSchema {
    is_nullable: String,
    data_type: String,
    column_type: String,
    /// `None` for every type that is not text.
    collation_name: Option<String>,
}

/// What the schema probe learned about a table's tracking column.
enum TrackingColumnProbe {
    TableMissing,
    Resolved(TrackingColumn),
}

/// Why the schema probe produced no kind.
enum ProbeError {
    /// The probe could not ask, which says nothing about the table.
    Query(String),
    /// The column cannot back a cursor, or the configuration cannot work with it.
    Rejected(String),
}

impl From<ProbeError> for Error {
    fn from(error: ProbeError) -> Self {
        match error {
            ProbeError::Query(reason) | ProbeError::Rejected(reason) => Self::InitError(reason),
        }
    }
}

/// How MySQL ordered a tracking column, which offsets alone cannot reveal: they are
/// carried as strings, so an `INT` 10 and a `VARCHAR` "10" are indistinguishable by
/// content while the server orders them differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum OffsetKind {
    Numeric,
    Lexical,
    Unknown,
}

/// Reads `initial_offset` from a string as written, or from an integer, because the
/// runtime types an environment value such as `0` as a number. A float is refused:
/// by then `1.50` is already `1.5` and a long decimal has lost digits.
fn deserialize_offset<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::<OffsetInput>::deserialize(deserializer).map(|input| input.map(|input| input.0))
}

struct OffsetInput(String);

impl<'de> Deserialize<'de> for OffsetInput {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(OffsetVisitor).map(Self)
    }
}

struct OffsetVisitor;

impl Visitor<'_> for OffsetVisitor {
    type Value = String;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "a string or an integer; set a decimal offset as a string in the config file",
        )
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<String, E> {
        Ok(value.to_owned())
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<String, E> {
        Ok(value)
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<String, E> {
        Ok(value.to_string())
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<String, E> {
        Ok(value.to_string())
    }
}

/// Maps an `information_schema.columns.data_type` to the order MySQL sorts it in.
/// `decimal` belongs with the numbers even though `extract_column_value` renders it
/// as a string to preserve precision.
fn offset_kind_for_data_type(data_type: &str) -> OffsetKind {
    const NUMERIC: &[&str] = &[
        "tinyint",
        "smallint",
        "mediumint",
        "int",
        "integer",
        "bigint",
        "decimal",
        "numeric",
        "float",
        "double",
        "real",
        "bit",
        "year",
    ];
    if NUMERIC
        .iter()
        .any(|numeric| data_type.eq_ignore_ascii_case(numeric))
    {
        OffsetKind::Numeric
    } else {
        OffsetKind::Lexical
    }
}

/// Whether MySQL orders the column by its collation. The other lexically compared
/// types are the temporal ones, which render fixed-width and so compare the same way
/// as text no matter what the collation is.
fn is_collation_ordered(data_type: &str) -> bool {
    const TEXT: &[&str] = &[
        "char",
        "varchar",
        "tinytext",
        "text",
        "mediumtext",
        "longtext",
    ];
    TEXT.iter().any(|text| data_type.eq_ignore_ascii_case(text))
}

/// Whether `lexically_decreased` reproduces the collation's order of ASCII letters
/// and digits. Locale collations reorder even those (Czech sorts `ch` after `h`,
/// Danish `aa` after `z`), so a collation not listed here is treated as unknown.
fn is_verifiable_collation(collation: &str) -> bool {
    const ROOT_ORDER: &[&str] = &[
        "bin",
        "general_ci",
        "general_cs",
        "unicode_ci",
        "unicode_520_ci",
        "0900_ai_ci",
        "0900_as_ci",
        "0900_as_cs",
        "0900_bin",
        "uca1400_ai_ci",
        "uca1400_ai_cs",
        "uca1400_as_ci",
        "uca1400_as_cs",
    ];
    collation.split_once('_').is_some_and(|(_charset, order)| {
        ROOT_ORDER
            .iter()
            .any(|known| order.eq_ignore_ascii_case(known))
    })
}

fn offset_kind_for_type_name(type_name: &str) -> OffsetKind {
    match type_name {
        "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "BIGINT" | "TINYINT UNSIGNED"
        | "SMALLINT UNSIGNED" | "MEDIUMINT UNSIGNED" | "INT UNSIGNED" | "BIGINT UNSIGNED"
        | "FLOAT" | "DOUBLE" | "DECIMAL" | "BIT" | "YEAR" => OffsetKind::Numeric,
        "DATE" | "TIME" | "DATETIME" | "TIMESTAMP" | "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT"
        | "MEDIUMTEXT" | "LONGTEXT" => OffsetKind::Lexical,
        _ => OffsetKind::Unknown,
    }
}

fn unusable_tracking_type(data_type: &str) -> Option<&'static str> {
    const BINARY: &[&str] = &[
        "binary",
        "varbinary",
        "tinyblob",
        "blob",
        "mediumblob",
        "longblob",
    ];

    if data_type.eq_ignore_ascii_case("json") {
        return Some("it yields no ordered scalar cursor");
    }
    // Judged on `data_type` rather than on the `tinyint(1)` display width that spells
    // BOOLEAN, because that width is not reliably reported: MySQL 8.0.19 and later drop
    // it for unsigned columns while MariaDB keeps it.
    if data_type.eq_ignore_ascii_case("tinyint") {
        return Some("it has too few distinct values to be unique per row");
    }
    if BINARY
        .iter()
        .any(|binary| data_type.eq_ignore_ascii_case(binary))
    {
        return Some("binary values are compared as base64 text, which does not keep byte order");
    }
    if data_type.eq_ignore_ascii_case("enum") || data_type.eq_ignore_ascii_case("set") {
        return Some("MySQL orders these by declaration index, not by label");
    }
    if data_type.eq_ignore_ascii_case("time") {
        return Some("a time of day repeats daily and a duration does not follow insertion order");
    }
    None
}

/// What a `custom_query` may begin with. `TABLE` is MySQL 8.0.19's table statement,
/// and `(` opens a parenthesized query such as `(SELECT ...) UNION (SELECT ...)`.
const READ_STATEMENT_STARTS: &[&str] = &["SELECT", "WITH", "TABLE", "("];

/// The token that decides which statement a query is, skipping leading comments in
/// all three MySQL spellings. Returns a single character when the statement does not
/// open with a word, so a parenthesized query is still recognisable.
fn leading_statement_token(query: &str) -> Option<String> {
    let mut rest = query.trim_start();
    loop {
        rest = if let Some(after) = rest.strip_prefix("/*") {
            after.split_once("*/")?.1.trim_start()
        } else if rest.starts_with("--") || rest.starts_with('#') {
            rest.split_once('\n')?.1.trim_start()
        } else {
            break;
        };
    }

    let word: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    if word.is_empty() {
        return rest.chars().next().map(String::from);
    }
    Some(word.to_uppercase())
}

fn result_column_kind(column: &MySqlColumn) -> Option<OffsetKind> {
    let kind = if is_bin_collated_text(column) {
        OffsetKind::Lexical
    } else {
        offset_kind_for_type_name(column.type_info().name())
    };
    (kind != OffsetKind::Unknown).then_some(kind)
}

fn find_column<'a>(columns: &'a [MySqlColumn], name: &str) -> Option<&'a MySqlColumn> {
    columns
        .iter()
        .find(|column| column.name().eq_ignore_ascii_case(name))
}

/// Preparing reports column types without running the query, so the kind is known
/// before any rows exist.
async fn prepared_tracking_column(
    pool: &Pool<MySql>,
    query: &str,
    tracking_column: &str,
) -> Option<MySqlColumn> {
    let mut connection = match pool.acquire().await {
        Ok(connection) => connection,
        Err(error) => {
            debug!("Could not acquire a connection to prepare the polling query: {error}");
            return None;
        }
    };
    let prepared = (&mut *connection)
        .prepare(AssertSqlSafe(query).into_sql_str())
        .await;
    // The text embeds the offset, so the statement sqlx caches would never be reused.
    if let Err(error) = connection.clear_cached_statements().await {
        debug!("Could not close the prepared polling query: {error}");
    }
    match prepared {
        Ok(statement) => find_column(statement.columns(), tracking_column).cloned(),
        Err(error) => {
            debug!("Could not prepare the polling query to read the tracking column type: {error}");
            None
        }
    }
}

/// Refuses a tracking column the result set types as `open()` would have refused it
/// in `information_schema`. A table created after startup and a `custom_query`
/// computing the column both reach the first batch with nothing else having judged
/// the type, and the cursor must not be taken from it.
fn ensure_tracking_type_usable(column: &MySqlColumn) -> Result<(), FetchError> {
    let tracking_column = column.name();
    unusable_result_type(column).map_or(Ok(()), |reason| {
        Err(FetchError::UnusableTrackingType(format!(
            "tracking_column '{tracking_column}' has type '{}' in the result set: {reason}",
            column.type_info().name()
        )))
    })
}

/// `unusable_tracking_type` for a result-set column, which sqlx names from the wire
/// protocol rather than as `information_schema` spells the type.
fn unusable_result_type(column: &MySqlColumn) -> Option<&'static str> {
    if is_bin_collated_text(column) {
        return None;
    }
    match column.type_info().name() {
        "BOOLEAN" | "TINYINT UNSIGNED" => unusable_tracking_type("tinyint"),
        type_name => unusable_tracking_type(type_name),
    }
}

/// `Clone` so the passing case, which is every batch, walks the names without collecting.
fn ensure_tracking_column_projected<'a>(
    projected: impl IntoIterator<Item = &'a str> + Clone,
    tracking_column: &str,
) -> Result<(), FetchError> {
    if projected
        .clone()
        .into_iter()
        .any(|column| column.eq_ignore_ascii_case(tracking_column))
    {
        return Ok(());
    }
    Err(FetchError::MissingTrackingColumn(format!(
        "the result set has no column '{tracking_column}', it returned [{}]",
        projected.into_iter().collect::<Vec<_>>().join(", ")
    )))
}

/// Every row of a result set shares its columns, so the first row settles them for
/// the batch.
#[derive(Default)]
struct ResultColumns {
    published_names: Vec<String>,
    observed_kind: Option<OffsetKind>,
    /// False for `_bin` text, which reports a binary type name and sorts by bytes.
    collated_text: bool,
    /// Decoded columns that fall back to text or bytes, as (column, MySQL type).
    fallback_columns: Vec<(String, String)>,
}

fn inspect_result_columns(
    first: &MySqlRow,
    config: &RowProcessingConfig,
    ignore_table_case: bool,
) -> Result<ResultColumns, FetchError> {
    let columns = first.columns();
    let projected: Vec<&str> = columns.iter().map(Column::name).collect();
    ensure_tracking_column_projected(projected.iter().copied(), config.tracking_column)?;
    ensure_bound_columns_unique(
        &projected,
        &[
            ("tracking_column", config.tracking_column),
            ("primary_key_column", config.pk_column),
            ("payload_column", config.payload_col),
        ],
    )?;
    if config.cleanup {
        for (option, name) in [
            ("tracking_column", config.tracking_column),
            ("primary_key_column", config.pk_column),
        ] {
            if let Some(column) = find_column(columns, name) {
                let origin = column.origin();
                let source = origin
                    .table_column()
                    .map(|source| (&*source.table, &*source.name));
                ensure_cleanup_column_origin(
                    option,
                    name,
                    source,
                    config.full_table_name,
                    ignore_table_case,
                )?;
            }
        }
    }
    let published_names: Vec<String> = projected
        .iter()
        .map(|name| {
            if config.snake_case_columns {
                to_snake_case(name)
            } else {
                name.to_string()
            }
        })
        .collect();
    // Payload mode publishes no column names.
    if config.payload_col.is_empty() {
        ensure_output_names_unique(&projected, &published_names)?;
    }
    let tracking = find_column(columns, config.tracking_column);
    if let Some(column) = tracking {
        ensure_tracking_type_usable(column)?;
    }
    // Payload mode decodes only the cursor and the key, the payload has its own format.
    let fallback_columns = columns
        .iter()
        .filter(|column| {
            config.payload_col.is_empty()
                || column.name().eq_ignore_ascii_case(config.tracking_column)
                || column.name().eq_ignore_ascii_case(config.pk_column)
        })
        .filter(|column| !has_native_decoder(column.type_info().name()))
        .map(|column| {
            (
                column.name().to_string(),
                column.type_info().name().to_string(),
            )
        })
        .collect();
    Ok(ResultColumns {
        published_names,
        observed_kind: tracking.and_then(result_column_kind),
        collated_text: tracking
            .is_some_and(|column| is_collation_ordered(column.type_info().name())),
        fallback_columns,
    })
}

/// Rows are read by name with the last match winning, so a second `id` from a join
/// would become the cursor or the cleanup key and skip or delete unread rows.
fn ensure_bound_columns_unique(
    projected: &[&str],
    bound: &[(&str, &str)],
) -> Result<(), FetchError> {
    for &(option, column) in bound {
        if column.is_empty() {
            continue;
        }
        let matches = projected
            .iter()
            .filter(|name| name.eq_ignore_ascii_case(column))
            .count();
        if matches > 1 {
            return Err(FetchError::AmbiguousColumns(format!(
                "{option} '{column}' matches {matches} columns of the result set [{}]; alias \
                 all but one",
                projected.join(", ")
            )));
        }
    }
    Ok(())
}

/// A join can return another table's `id` under the key's name, and the cleanup would
/// then delete or mark an unread row that happens to have that id. A self-join passes,
/// because sqlx does not expose which alias a column came from. `origin` is the qualified
/// table and the column name, `None` for a computed column. It must match exactly: through
/// a CTE MySQL can report an alias or drop the database, which proves nothing.
fn ensure_cleanup_column_origin(
    option: &str,
    column: &str,
    origin: Option<(&str, &str)>,
    table: &str,
    ignore_table_case: bool,
) -> Result<(), FetchError> {
    let actual = match origin {
        Some((origin_table, origin_column)) => {
            let same_table = if ignore_table_case {
                origin_table.to_lowercase() == table
            } else {
                origin_table == table
            };
            if same_table && origin_column.eq_ignore_ascii_case(column) {
                return Ok(());
            }
            format!("column '{origin_column}' of '{origin_table}'")
        }
        None => "an expression or a UNION".to_string(),
    };
    Err(FetchError::ForeignCleanupColumn(format!(
        "{option} '{column}' comes from {actual} in the result set, not from that column of \
         '{table}', so delete_after_read or processed_column could hit rows that were never \
         read; select the table's own column directly, not through a CTE or subquery"
    )))
}

/// A collision would let one value overwrite another in the JSON object. JSON keys
/// are case-sensitive, so only exact matches collide.
fn ensure_output_names_unique(projected: &[&str], published: &[String]) -> Result<(), FetchError> {
    let mut first_index: HashMap<&str, usize> = HashMap::with_capacity(published.len());
    for (index, name) in published.iter().enumerate() {
        let Some(&earlier) = first_index.get(name.as_str()) else {
            let _: Option<usize> = first_index.insert(name, index);
            continue;
        };
        let cause = if projected[earlier] == projected[index] {
            "the query projects that name twice"
        } else {
            "snake_case_columns maps both to it"
        };
        return Err(FetchError::AmbiguousColumns(format!(
            "columns '{}' and '{}' are both published as '{name}' ({cause}), so one value \
             would overwrite the other; alias one of them",
            projected[earlier], projected[index]
        )));
    }
    Ok(())
}

fn unusable_cleanup_key(pk_column: &str, tracking_value: &str) -> FetchError {
    FetchError::UnusableCleanupKey(format!(
        "row (tracking value {tracking_value}) has no usable value for primary_key_column \
         '{pk_column}', so it could not be deleted or marked after delivery: it is NULL, a zero \
         date, not projected or not a scalar"
    ))
}

fn unusable_tracking_value(tracking_column: &str, pk: &str) -> FetchError {
    FetchError::UnusableTrackingValue(format!(
        "row (pk {pk}) has no usable value for tracking_column '{tracking_column}': it is NULL \
         or a zero date"
    ))
}

const fn exceeds_payload_limit(payload_len: usize) -> bool {
    payload_len > MAX_PAYLOAD_SIZE as usize
}

fn oversized_payload(payload_len: usize, pk: &str) -> FetchError {
    FetchError::OversizedPayload(format!(
        "row (pk {pk}) makes a {payload_len}-byte message, above Iggy's limit of \
         {MAX_PAYLOAD_SIZE} bytes"
    ))
}

/// Verifies rows arrive non-decreasing in the tracking column, which is what makes
/// "cursor = last row's value" correct. The built polling query orders ascending by
/// construction, so this only ever fires on a `custom_query`, where the operator
/// owns the `ORDER BY`.
struct OrderingGuard<'a> {
    tracking_column: &'a str,
    kind: OffsetKind,
    /// False for text under a collation `lexically_decreased` cannot reproduce, where
    /// a reported decrease could be a correctly ordered pair.
    check_order: bool,
    last: Option<String>,
    /// True while `last` still holds the cursor carried in from the previous poll
    /// rather than a value from this batch. Distinguishes the two violations, and
    /// keeps an empty batch from re-persisting the offset it started with.
    at_cursor: bool,
    /// The cursor is a delivered row's value rather than `initial_offset`, and no
    /// cleanup removes that row.
    cursor_delivered: bool,
}

enum OrderingViolation {
    WithinBatch(String),
    BelowCursor(String),
}

impl<'a> OrderingGuard<'a> {
    const fn new(
        tracking_column: &'a str,
        kind: OffsetKind,
        check_order: bool,
        cursor: Option<String>,
        cursor_delivered: bool,
    ) -> Self {
        Self {
            tracking_column,
            kind,
            check_order,
            at_cursor: cursor.is_some(),
            last: cursor,
            cursor_delivered,
        }
    }

    /// A `>= $offset` query returns the row the cursor came from again. Publishing it
    /// would repeat it and save the same cursor on every idle poll. Rendered the same
    /// way on every read, so only that row matches exactly.
    fn repeats_delivered_cursor(&self, value: &str) -> bool {
        self.at_cursor && self.cursor_delivered && self.last.as_deref() == Some(value)
    }

    fn accept(&mut self, value: String) -> Result<(), OrderingViolation> {
        if self.check_order
            && let Some(previous) = &self.last
            && offset_decreased(previous, &value, self.kind)
        {
            let column = self.tracking_column;
            return Err(if self.at_cursor {
                OrderingViolation::BelowCursor(format!(
                    "row '{value}' is below the stored offset '{previous}' for tracking_column \
                     '{column}'. Filter the query with `{column} > $offset`"
                ))
            } else {
                OrderingViolation::WithinBatch(format!(
                    "rows arrived out of order by tracking_column '{column}': '{previous}' \
                     preceded '{value}'. Order the query ascending by '{column}'"
                ))
            });
        }
        self.last = Some(value);
        self.at_cursor = false;
        Ok(())
    }

    /// `None` when no row was accepted, so an empty batch leaves the stored offset
    /// untouched rather than rewriting the cursor it was seeded with.
    fn into_cursor(self) -> Option<String> {
        if self.at_cursor { None } else { self.last }
    }
}

struct TableBatch {
    table: String,
    messages: Vec<ProducedMessage>,
    processed_ids: Vec<PkValue>,
    max_offset: Option<String>,
    /// The query hit its limit, so more rows may be waiting.
    full: bool,
}

impl PayloadFormat {
    fn from_config(s: Option<&str>) -> Self {
        match s.map(str::to_lowercase).as_deref() {
            Some("bytea" | "raw") => Self::Bytea,
            Some("text") => Self::Text,
            Some("json_direct" | "jsonb") => Self::JsonDirect,
            _ => Self::Json,
        }
    }
}

/// A primary-key value in a form the mark/delete `WHERE pk IN (...)` can bind
/// faithfully. `Text` covers ints/strings/dates/decimals (MySQL implicitly
/// converts the bound string to the column type). `Bytes` carries raw binary
/// (BINARY/VARBINARY/BLOB) so a UUID stored as bytes matches the row instead of
/// being compared as its base64 text, which never matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum PkValue {
    Text(String),
    Bytes(Vec<u8>),
}

impl PkValue {
    fn as_key(&self) -> Cow<'_, str> {
        match self {
            Self::Text(text) => Cow::Borrowed(text),
            Self::Bytes(bytes) => {
                Cow::Owned(base64::engine::general_purpose::STANDARD.encode(bytes))
            }
        }
    }
}

/// Borrows the names, which would otherwise be copied for every row.
#[derive(Serialize)]
struct DatabaseRecord<'a> {
    table_name: &'a str,
    operation_type: &'static str,
    timestamp: DateTime<Utc>,
    data: ColumnValues<'a>,
    old_data: Option<serde_json::Value>,
}

/// A row as a JSON object in column order. `ensure_output_names_unique` keeps the
/// names distinct.
struct ColumnValues<'a>(Vec<(&'a str, serde_json::Value)>);

impl Serialize for ColumnValues<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(name, value)| (name, value)))
    }
}

#[derive(Clone, Copy)]
struct RowProcessingConfig<'a> {
    source: &'a SourceIdentity,
    table: &'a str,
    /// See `MySqlSource::full_table_name`.
    full_table_name: &'a str,
    tracking_column: &'a str,
    pk_column: &'a str,
    payload_format: PayloadFormat,
    payload_col: &'a str,
    snake_case_columns: bool,
    include_metadata: bool,
    /// Delivered rows are deleted or marked, so every row needs its key.
    cleanup: bool,
}

impl RowProcessingConfig<'_> {
    const fn pk_is_tracking(&self) -> bool {
        self.pk_column.eq_ignore_ascii_case(self.tracking_column)
    }

    /// The message id needs the key only when it is not the tracking value.
    const fn needs_pk(&self) -> bool {
        self.cleanup || !self.pk_is_tracking()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    /// The column `tracking_offsets` were read from. They mean nothing for another one.
    tracking_column: String,
    /// Keyed by `MySqlSource::full_table_name`.
    tracking_offsets: HashMap<String, String>,
    processed_rows: u64,
    /// Mark/delete work for a batch the runtime has already sent. It is persisted with
    /// the batch's offsets so a crash between the send and the cleanup reruns it.
    pending_operations: Vec<PendingOperation>,
    /// `None` until `open()` connects. Every saved state has it.
    source_identity: Option<SourceIdentity>,
}

/// `@@server_uuid`, not the host: a hostname can be repointed, the UUID cannot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SourceIdentity {
    server_uuid: String,
    database: String,
}

impl fmt::Display for SourceIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "server_uuid {} database '{}'",
            self.server_uuid, self.database
        )
    }
}

/// The rows of one table to mark or delete once their batch is acknowledged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PendingOperation {
    table: String,
    ids: Vec<PkValue>,
    target: CleanupTarget,
    tracking_bound: Option<TrackingBound>,
}

/// The highest tracking value of the batch. Cleanup only touches rows at or below
/// it, and a monotonic tracking column puts any replacement row above it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TrackingBound {
    column: String,
    offset: String,
    /// Saved with the bound because text `'2'` is above `'100'` but number 2 is below 100.
    kind: OffsetKind,
}

impl TrackingBound {
    /// Rendered like the polling query's `>` filter, so `<=` is its exact complement
    /// under the same type coercion and collation.
    fn filter(&self) -> Result<String, Error> {
        Ok(format!(
            "{} <= {}",
            quote_identifier(&self.column)?,
            format_offset_value(&self.offset, self.kind)
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CleanupTarget {
    key_column: String,
    action: CleanupAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum CleanupAction {
    Delete,
    MarkProcessed { column: String },
}

/// The candidate state of the batch most recently handed to the runtime. Live state
/// only takes it over on Ack, so a Nack leaves offsets and rows where they were.
#[derive(Debug, Clone)]
struct PendingBatch {
    state: State,
    /// The runtime has delivered the batch but its cleanup has not finished yet.
    acknowledged: bool,
    /// Cleanup finished and the next poll must persist `state` without the operations,
    /// so a restart does not run them again.
    retiring: bool,
}

/// Database and table name.
type TableKey = (String, String);

/// A foreign key and what its rules do to the child's rows.
struct ForeignKey {
    parent: TableKey,
    child: TableKey,
    /// Each referenced parent column with the child column that holds it, lowercase
    /// because MySQL column names ignore case.
    columns: Vec<(String, String)>,
    on_delete: ReferentialAction,
    on_update: ReferentialAction,
}

/// What a foreign key does to the child's rows when their parent row is deleted or a
/// referenced column of it changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReferentialAction {
    Cascade,
    SetNull,
    /// `RESTRICT` or `NO ACTION`, which never change the child's rows but make a delete
    /// of a parent row they reference fail.
    Restrict,
}

impl From<&str> for ReferentialAction {
    fn from(rule: &str) -> Self {
        match rule {
            "CASCADE" => Self::Cascade,
            "SET NULL" => Self::SetNull,
            _ => Self::Restrict,
        }
    }
}

struct PolledBatch {
    messages: Vec<ProducedMessage>,
    pending: Option<PendingBatch>,
}

enum CleanupKeyCheck {
    Unique,
    NotUnique,
    TrackingColumnMissing,
    TableMissing,
}

const CONNECTOR_NAME: &str = "MySQL source";

#[async_trait]
impl Source for MySqlSource {
    async fn open(&mut self) -> Result<(), Error> {
        info!(
            "Opening MySQL source connector with ID: {}, Tables: {:?}",
            self.id, self.config.tables
        );

        self.validate_config()?;
        // Starting over would drop its pending cleanup and re-read or skip rows.
        if self.unreadable_state {
            return Err(Error::InitError(
                "the saved state cannot be decoded, see the warning above; restore it, or remove \
                 this connector's state to re-read from initial_offset"
                    .to_string(),
            ));
        }
        self.validate_saved_tracking_column()?;
        self.validate_pending_cleanup()?;
        self.drop_offsets_unused_by_queue();
        let identity = self.connect().await?;
        let ignore_case = table_names_ignore_case(self.get_pool()?)
            .await
            .map_err(|e| Error::InitError(format!("Failed to read lower_case_table_names: {e}")))?;
        ensure_tables_unique(&self.config.tables, &identity.database, ignore_case)?;
        self.ignore_table_case = ignore_case;
        let default_database = identity.database.clone();
        self.bind_source_identity(identity)?;
        self.validate_initial_offset(&default_database).await?;
        // After the identity check, so a table a replica lacks is not taken for a dropped one.
        let dropped = self.dropped_pending_tables().await?;
        self.settle_pending_tables(&dropped, &default_database, ignore_case)?;
        let (columns, deferred) = self.resolve_tracking_columns().await?;
        self.validate_pending_bounds(&columns)?;
        *self.tracking_columns.get_mut() = columns;
        *self.deferred_tracking_checks.get_mut() = deferred;
        self.validate_cleanup_keys().await?;

        info!(
            "MySQL source connector with ID: {} opened successfully",
            self.id
        );
        Ok(())
    }

    async fn poll(&self) -> Result<ProducedMessages, Error> {
        let schema = match self.payload_format() {
            PayloadFormat::Bytea => Schema::Raw,
            PayloadFormat::Text => Schema::Text,
            PayloadFormat::JsonDirect | PayloadFormat::Json => Schema::Json,
        };

        if let Some(pending) = self
            .pending_batch
            .lock()
            .await
            .as_ref()
            .filter(|pending| pending.retiring)
        {
            return Ok(ProducedMessages {
                schema,
                messages: Vec::new(),
                state: Some(self.serialize_pending_state(&pending.state)?),
            });
        }

        // Skip the pacing delay while draining a backlog, but never while a cleanup
        // retry is pending, or a failing mark/delete would spin without a pause.
        let cleanup_pending = self.pending_batch.lock().await.is_some();
        if cleanup_pending || !self.last_batch_full.load(Ordering::Relaxed) {
            tokio::time::sleep(self.poll_interval).await;
        }

        {
            let pending = self.pending_batch.lock().await;
            if let Some(pending) = pending.as_ref() {
                if !pending.acknowledged {
                    error!(
                        "{CONNECTOR_NAME} connector ID: {} was polled while a batch was still in flight",
                        self.id
                    );
                    return Err(Error::InvalidState);
                }
                // An empty batch whose Ack retries the cleanup the last one left behind.
                // Saved, so cleanup settled in memory is not run again after a restart.
                return Ok(ProducedMessages {
                    schema,
                    messages: Vec::new(),
                    state: Some(self.serialize_pending_state(&pending.state)?),
                });
            }
        }

        let polled = self.poll_tables().await?;

        let processed_rows = match &polled.pending {
            Some(pending) => pending.state.processed_rows,
            None => self.state.lock().await.processed_rows,
        };
        if self.verbose {
            info!(
                "MySQL source connector ID: {} produced {} messages. Total processed: {}",
                self.id,
                polled.messages.len(),
                processed_rows
            );
        } else {
            debug!(
                "MySQL source connector ID: {} produced {} messages. Total processed: {}",
                self.id,
                polled.messages.len(),
                processed_rows
            );
        }

        // Idle cycles stage nothing, so return None to let the runtime skip the fsync.
        let persisted_state = polled
            .pending
            .as_ref()
            .map(|pending| self.serialize_pending_state(&pending.state))
            .transpose()?;
        *self.pending_batch.lock().await = polled.pending;

        Ok(ProducedMessages {
            schema,
            messages: polled.messages,
            state: persisted_state,
        })
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the pending batch locked through the acknowledgement decision"
    )]
    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        if result == SourceBatchResult::Nack {
            // Dropping the candidate leaves the live offsets where they were, so the
            // next poll reads the same rows again. Delivered batches keep their cleanup.
            let mut pending = self.pending_batch.lock().await;
            if pending
                .as_ref()
                .is_some_and(|pending| !pending.acknowledged && !pending.retiring)
            {
                let _: Option<PendingBatch> = pending.take();
            }
            return Ok(());
        }

        // An error below stops the source. The saved state still has the operations.
        let Some(PendingBatch { mut state, .. }) = self.pending_batch.lock().await.take() else {
            return Ok(());
        };

        let operations = std::mem::take(&mut state.pending_operations);
        let had_operations = !operations.is_empty();
        let deadline = Instant::now() + ACK_BATCH_TIMEOUT;
        let failed_operations = self.apply_pending_operations(operations, deadline).await?;

        if failed_operations.is_empty() {
            if had_operations {
                *self.pending_batch.lock().await = Some(PendingBatch {
                    state: state.clone(),
                    acknowledged: false,
                    retiring: true,
                });
            }
            *self.state.lock().await = state;
        } else {
            state.pending_operations = failed_operations;
            *self.pending_batch.lock().await = Some(PendingBatch {
                state,
                acknowledged: true,
                retiring: false,
            });
        }

        Ok(())
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Report final counters while holding the state guard"
    )]
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(pool) = self.pool.take() {
            pool.close().await;
            info!("MySQL connection pool closed for connector ID: {}", self.id);
        }

        let state = self.state.lock().await;
        info!(
            "MySQL source connector ID: {} closed. Total rows processed: {}",
            self.id, state.processed_rows
        );
        Ok(())
    }
}

impl MySqlSource {
    /// Construct a source and restore any saved offsets and pending cleanup.
    #[must_use]
    pub fn new(id: u32, config: MySqlSourceConfig, checkpoint: Option<ConnectorState>) -> Self {
        let verbose = config.verbose_logging.unwrap_or(false);
        let state_handed_over = checkpoint.is_some();
        let restored_state = checkpoint
            .and_then(|s| s.deserialize::<State>(CONNECTOR_NAME, id))
            .inspect(|s| {
                info!(
                    "Restored state for {CONNECTOR_NAME} connector with ID: {id}. \
                     Tracking offsets: {:?}, processed rows: {}",
                    s.tracking_offsets, s.processed_rows
                );
            });

        // `new` cannot fail, so the fallbacks only hold until `validate_config` refuses
        // an unparsable value at open.
        let delay_str = config.retry_delay.as_deref().unwrap_or(DEFAULT_RETRY_DELAY);
        let retry_delay =
            HumanDuration::from_str(delay_str).map_or_else(|_| Duration::from_secs(1), Into::into);
        let interval_str = config
            .poll_interval
            .as_deref()
            .unwrap_or(DEFAULT_POLL_INTERVAL);
        let poll_interval = HumanDuration::from_str(interval_str)
            .map_or_else(|_| Duration::from_secs(10), Into::into);
        let unreadable_state = state_handed_over && restored_state.is_none();
        let state = restored_state.unwrap_or_else(|| State {
            tracking_column: config.tracking_column.clone().unwrap_or_default(),
            tracking_offsets: HashMap::new(),
            processed_rows: 0,
            pending_operations: Vec::new(),
            source_identity: None,
        });
        // The runtime only persists a batch's operations after sending it, so restored
        // operations belong to a delivered batch and only the cleanup is left to do.
        let pending_batch = (!state.pending_operations.is_empty()).then(|| PendingBatch {
            state: state.clone(),
            acknowledged: true,
            retiring: false,
        });
        Self {
            id,
            pool: None,
            config,
            state: Mutex::new(state),
            unreadable_state,
            pending_batch: Mutex::new(pending_batch),
            consecutive_cleanup_failures: AtomicU32::new(0),
            verified_cleanup_keys: Mutex::new(HashMap::new()),
            ignore_table_case: false,
            verbose,
            retry_delay,
            poll_interval,
            last_batch_full: AtomicBool::new(false),
            poisoned_tables: Mutex::new(HashSet::new()),
            tracking_columns: Mutex::new(HashMap::new()),
            deferred_tracking_checks: Mutex::new(HashSet::new()),
            polls: AtomicU64::new(0),
            cursor_regressions: Mutex::new(HashMap::new()),
            reported_fallback_columns: Mutex::new(HashSet::new()),
        }
    }

    /// Everything that can be judged before connecting.
    fn validate_config(&self) -> Result<(), Error> {
        validate_tables(&self.config.tables)?;

        if self.config.batch_size == Some(0) {
            return Err(Error::InvalidConfigValue(format!(
                "batch_size must be greater than 0; omit it to use the default of \
                 {DEFAULT_BATCH_SIZE}"
            )));
        }

        for (field, value) in [
            ("retry_delay", &self.config.retry_delay),
            ("poll_interval", &self.config.poll_interval),
        ] {
            if let Some(value) = value
                && let Err(error) = HumanDuration::from_str(value)
            {
                return Err(Error::InvalidConfigValue(format!(
                    "{field} '{value}' is not a valid duration ({error}), use a value such as \
                     '500ms' or '10s'"
                )));
            }
        }

        // sqlx panics on an empty pool, and a panic in `open()` aborts the whole runtime.
        if self.config.max_connections == Some(0) {
            return Err(Error::InvalidConfigValue(format!(
                "max_connections must be greater than 0; omit it to use the default of \
                 {DEFAULT_MAX_CONNECTIONS}"
            )));
        }

        if let Some(batch_size) = self.config.batch_size
            && batch_size > MAX_CLEANUP_BATCH_SIZE
            && self.cleanup_target().is_some()
        {
            return Err(Error::InvalidConfigValue(format!(
                "batch_size {batch_size} exceeds {MAX_CLEANUP_BATCH_SIZE} with delete_after_read or \
                 processed_column set, MySQL allows at most {MAX_CLEANUP_BATCH_SIZE} placeholders \
                 in the statement that marks or deletes a batch"
            )));
        }

        if self.config.batch_size == Some(1)
            && self
                .config
                .custom_query
                .as_deref()
                .is_some_and(|query| query.contains("$offset"))
        {
            return Err(Error::InvalidConfigValue(
                "batch_size must be greater than 1 when custom_query filters on $offset"
                    .to_string(),
            ));
        }

        if self
            .config
            .tracking_column
            .as_deref()
            .is_none_or(str::is_empty)
        {
            let guidance = if self.config.custom_query.is_some() {
                "name the column custom_query orders by and filters with $offset"
            } else {
                "use a unique, monotonically increasing column"
            };
            return Err(Error::InvalidConfigValue(format!(
                "tracking_column must be set, {guidance}"
            )));
        }

        let payload_format = self.config.payload_format.as_deref();
        if self
            .config
            .payload_column
            .as_deref()
            .is_none_or(str::is_empty)
        {
            if let Some(format) = payload_format {
                warn!("payload_format '{format}' is ignored because payload_column is not set");
            }
        } else if PayloadFormat::from_config(payload_format) == PayloadFormat::Json {
            let received = payload_format.map_or_else(
                || "it is not set".to_string(),
                |format| format!("got '{format}'"),
            );
            return Err(Error::InvalidConfigValue(format!(
                "payload_format must be 'bytea', 'text', or 'json_direct' when payload_column is \
                 set, {received}"
            )));
        }

        // custom_query never changes after startup, so validate it once here
        if let Some(ref query) = self.config.custom_query {
            self.validate_custom_query(query)?;
        }

        if self.config.delete_after_read.unwrap_or(false) && self.config.processed_column.is_some()
        {
            warn!(
                "both delete_after_read and processed_column are set; delete_after_read takes precedence, so rows are deleted and processed_column only acts as a poll filter"
            );
        }
        Ok(())
    }

    async fn connect(&mut self) -> Result<SourceIdentity, Error> {
        let max_connections = self
            .config
            .max_connections
            .unwrap_or(DEFAULT_MAX_CONNECTIONS);
        let redacted = redact_connection_string(self.config.connection_string.expose_secret());

        info!("Connecting to MySQL with max {max_connections} connections: {redacted}");

        let pool_identity = Arc::new(OnceLock::new());
        let expected_identity = Arc::clone(&pool_identity);
        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections)
            // `format_offset_value` escapes backslashes, which under NO_BACKSLASH_ESCAPES
            // would reach MySQL as literal characters and filter on the wrong cursor.
            // MySQL converts a TIMESTAMP to the session time zone, which the URL can set,
            // while sqlx decodes it as UTC.
            .after_connect(move |connection, _| {
                let expected_identity = Arc::clone(&expected_identity);
                Box::pin(async move {
                    let _: MySqlQueryResult = sqlx::query(
                        "SET SESSION time_zone = '+00:00', \
                         SESSION sql_mode = REPLACE(@@SESSION.sql_mode, 'NO_BACKSLASH_ESCAPES', '')",
                    )
                    .execute(&mut *connection)
                    .await?;
                    // The first token of a custom_query cannot prove it is a read:
                    // `WITH ... DELETE` and a SELECT calling a writing function both
                    // pass. Only the cleanup opens a READ WRITE transaction.
                    let _: MySqlQueryResult = sqlx::query("SET SESSION TRANSACTION READ ONLY")
                        .execute(&mut *connection)
                        .await?;
                    // Logged here because the pool hides this error from its caller and
                    // retries until the acquire times out.
                    verify_connection_identity(connection, &expected_identity)
                        .await
                        .inspect_err(|e| error!("Rejected a MySQL connection: {e}"))
                })
            })
            .connect(self.config.connection_string.expose_secret())
            .await
            .map_err(|e| Error::InitError(format!("Failed to connect to MySQL: {e}")))?;

        let _: MySqlQueryResult = sqlx::query("SELECT 1")
            .execute(&pool)
            .await
            .map_err(|e| Error::InitError(format!("Database connectivity test failed: {e}")))?;

        let identity = pool_identity
            .get()
            .cloned()
            .ok_or_else(|| Error::InitError("MySQL server not identified".to_string()))?;

        self.pool = Some(pool);
        info!("Connected to MySQL database with {max_connections} max connections");
        Ok(identity)
    }

    fn tracking_column(&self) -> &str {
        self.config.tracking_column.as_deref().unwrap_or("id")
    }

    /// Fail fast if a tracking column can't yield a stable, ordered scalar
    /// cursor. `value_as_string` drops NULL, tinyint(1) (decoded as BOOLEAN),
    /// and JSON to `None`, which silently stalls offset advancement and re-reads
    /// rows every cycle. Also returns the tables that do not exist yet, whose
    /// columns `poll_tables` probes once they appear.
    async fn resolve_tracking_columns(
        &self,
    ) -> Result<(HashMap<String, TrackingColumn>, HashSet<String>), Error> {
        let pool = self.get_pool()?;
        let tracking_column = self.tracking_column();
        let mut columns = HashMap::with_capacity(self.config.tables.len());
        let mut deferred = HashSet::new();

        for table in &self.config.tables {
            match self.probe_tracking_column(pool, table).await? {
                TrackingColumnProbe::Resolved(column) => {
                    let _: Option<TrackingColumn> = columns.insert(table.clone(), column);
                }
                // A table created after the connector starts is legitimate, so its
                // validation waits for the table rather than disabling the source.
                TrackingColumnProbe::TableMissing => {
                    warn!(
                        "table '{table}' does not exist yet; deferring tracking_column \
                         '{tracking_column}' validation until the table is created"
                    );
                    let _: Option<TrackingColumn> =
                        columns.insert(table.clone(), TrackingColumn::UNKNOWN);
                    let _: bool = deferred.insert(table.clone());
                }
            }
        }
        Ok((columns, deferred))
    }

    async fn probe_tracking_column(
        &self,
        pool: &Pool<MySql>,
        table: &str,
    ) -> Result<TrackingColumnProbe, ProbeError> {
        // Whether the connector owns the query, and can therefore hold the schema to
        // what that query will do with it.
        let strict = self.config.custom_query.is_none();
        let tracking_column = self.tracking_column();
        let (schema, table_name) = table.split_once('.').unwrap_or(("", table));

        // Existence is asked first because the two lookups are separate statements. A
        // `CREATE TABLE` committing between them would otherwise read as a table that
        // lacks the column. MySQL 8 commits a table and its columns atomically, so once
        // the table is visible its columns are too.
        let exists = table_exists(pool, schema, table_name).await.map_err(|e| {
            ProbeError::Query(format!("failed to probe existence of table '{table}': {e}"))
        })?;
        if !exists {
            return Ok(TrackingColumnProbe::TableMissing);
        }

        let row = sqlx::query(
            "SELECT is_nullable, data_type, column_type, collation_name \
             FROM information_schema.columns \
             WHERE table_schema = IF(? = '', DATABASE(), ?) \
               AND table_name = ? AND column_name = ?",
        )
        .bind(schema)
        .bind(schema)
        .bind(table_name)
        .bind(tracking_column)
        .fetch_optional(pool)
        .await
        .map_err(|e| {
            ProbeError::Query(format!(
                "failed to probe schema for tracking_column '{tracking_column}' on table '{table}': {e}"
            ))
        })?;

        let Some(row) = row else {
            if strict {
                return Err(ProbeError::Rejected(format!(
                    "tracking_column '{tracking_column}' not found on table '{table}'"
                )));
            }
            if self.cleanup_target().is_some() {
                return Err(ProbeError::Rejected(missing_bound_column_message(
                    table,
                    tracking_column,
                )));
            }

            warn!(
                "tracking_column '{tracking_column}' is not a column of table '{table}'; \
                 assuming custom_query projects it. Its comparison order is resolved at poll \
                 time instead."
            );
            return Ok(TrackingColumnProbe::Resolved(TrackingColumn::UNKNOWN));
        };

        self.ensure_required_columns(pool, table).await?;

        // Read by position: MySQL returns information_schema column names
        // uppercased (IS_NULLABLE, ...), so try_get by lowercase name misses.
        let is_nullable: String = row.try_get(0).map_err(|e| {
            ProbeError::Query(format!(
                "failed to read is_nullable for table '{table}': {e}"
            ))
        })?;
        let data_type: String = row.try_get(1).map_err(|e| {
            ProbeError::Query(format!("failed to read data_type for table '{table}': {e}"))
        })?;
        let column_type: String = row.try_get(2).map_err(|e| {
            ProbeError::Query(format!(
                "failed to read column_type for table '{table}': {e}"
            ))
        })?;
        let collation_name: Option<String> = row.try_get(3).map_err(|e| {
            ProbeError::Query(format!(
                "failed to read collation_name for table '{table}': {e}"
            ))
        })?;

        let column = self.judge_tracking_column(
            table,
            &TrackingColumnSchema {
                is_nullable,
                data_type,
                column_type,
                collation_name,
            },
        )?;
        self.ensure_tracking_column_unique(pool, table).await?;
        Ok(TrackingColumnProbe::Resolved(column))
    }

    /// A batch that ends inside a run of equal tracking values stores that value as the
    /// cursor, so `> offset` skips the rest of the run, whatever key the cleanup uses.
    /// Refused for the built-in query. A `custom_query` only warns, since it may filter
    /// on an expression the index check cannot see.
    async fn ensure_tracking_column_unique(
        &self,
        pool: &Pool<MySql>,
        table: &str,
    ) -> Result<(), ProbeError> {
        let tracking_column = self.tracking_column();
        // The cleanup key check already refuses to start on this column.
        if self
            .cleanup_target()
            .is_some_and(|target| target.key_column.eq_ignore_ascii_case(tracking_column))
        {
            return Ok(());
        }
        let check = cleanup_key_check(pool, table, tracking_column, tracking_column)
            .await
            .map_err(|e| {
                ProbeError::Query(format!(
                    "failed to check uniqueness of tracking_column '{tracking_column}' on \
                     table '{table}': {e}"
                ))
            })?;
        if !matches!(check, CleanupKeyCheck::NotUnique) {
            return Ok(());
        }
        let reason = format!(
            "tracking_column '{tracking_column}' on table '{table}' is not backed by a \
             single-column PRIMARY KEY or UNIQUE index; rows sharing a value are skipped \
             when a batch ends inside them. Track a unique column such as an \
             auto-increment primary key"
        );
        if self.config.custom_query.is_none() {
            // A view or a partitioned table cannot carry such an index, so the way out
            // is a custom_query, which is only warned about.
            return Err(ProbeError::Rejected(format!(
                "{reason}, add a UNIQUE index, or use a custom_query"
            )));
        }
        warn!("{reason}.");
        Ok(())
    }

    async fn ensure_required_columns(
        &self,
        pool: &Pool<MySql>,
        table: &str,
    ) -> Result<(), ProbeError> {
        let (schema, table_name) = table.split_once('.').unwrap_or(("", table));
        // The built-in query selects these by name, so a missing one would fail every poll.
        let mut required_columns = if self.config.custom_query.is_none() {
            self.projected_bound_columns()
        } else {
            Vec::new()
        };
        // Needed under a custom_query too: the mark only fails after the rows are
        // published, and the saved cleanup then refuses a restart with the name corrected.
        if let Some(column) = self.config.processed_column.as_deref() {
            required_columns.push(("processed_column", column));
        }
        for (option, column) in required_columns {
            let exists = column_exists(pool, schema, table_name, column)
                .await
                .map_err(|e| {
                    ProbeError::Query(format!(
                        "failed to probe {option} '{column}' on table '{table}': {e}"
                    ))
                })?;
            if !exists {
                return Err(ProbeError::Rejected(format!(
                    "{option} '{column}' not found on table '{table}'"
                )));
            }
        }
        Ok(())
    }

    fn judge_tracking_column(
        &self,
        table: &str,
        schema: &TrackingColumnSchema,
    ) -> Result<TrackingColumn, ProbeError> {
        let tracking_column = self.tracking_column();
        let TrackingColumnSchema {
            data_type,
            column_type,
            ..
        } = schema;

        // The column's type survives a plain projection, so it is worth rejecting
        // whatever the query looks like. A custom_query aliasing an expression onto
        // a name the table also uses is the one false positive, hence the hint.
        if let Some(reason) = unusable_tracking_type(data_type) {
            let aliasing_hint = if self.config.custom_query.is_some() {
                " If custom_query aliases a different expression to this name, rename the \
                  alias so it does not collide with the column."
            } else {
                ""
            };
            return Err(ProbeError::Rejected(format!(
                "tracking_column '{tracking_column}' on table '{table}' has type \
                 '{column_type}': {reason}. Use an integer, timestamp, or string \
                 column.{aliasing_hint}"
            )));
        }

        if schema.is_nullable.eq_ignore_ascii_case("YES") {
            if self.config.custom_query.is_none() {
                return Err(ProbeError::Rejected(format!(
                    "tracking_column '{tracking_column}' on table '{table}' is nullable; \
                     a NULL value stalls offset tracking. Declare it NOT NULL."
                )));
            }
            warn!(
                "tracking_column '{tracking_column}' on table '{table}' is nullable; a row \
                 whose value is NULL cannot produce a cursor and will fail that table's batch. \
                 Have custom_query exclude those rows, or declare the column NOT NULL."
            );
        }

        let collation_ordered = is_collation_ordered(data_type);
        let collation = schema.collation_name.as_deref().unwrap_or("");
        let verifiable_collation = collation_ordered && is_verifiable_collation(collation);
        if collation_ordered {
            warn!(
                "tracking_column '{tracking_column}' on table '{table}' has type \
                 '{column_type}': values must be unique and increase in its collation order \
                 (zero-pad numbers, prefer a _bin collation)"
            );
        }
        if collation_ordered && !verifiable_collation && self.config.custom_query.is_some() {
            warn!(
                "tracking_column '{tracking_column}' on table '{table}' uses collation \
                 '{collation}', whose order the connector cannot reproduce, so rows a \
                 custom_query returns out of order are not detected for this table"
            );
        }

        let kind = offset_kind_for_data_type(data_type);
        Ok(TrackingColumn {
            kind,
            verifiable_collation,
        })
    }

    fn payload_format(&self) -> PayloadFormat {
        if let Some(ref payload_col) = self.config.payload_column
            && !payload_col.is_empty()
        {
            return PayloadFormat::from_config(self.config.payload_format.as_deref());
        }
        PayloadFormat::Json
    }

    fn serialize_pending_state(&self, state: &State) -> Result<ConnectorState, Error> {
        ConnectorState::serialize(state, CONNECTOR_NAME, self.id).ok_or_else(|| {
            Error::Serialization(format!("failed to serialize {CONNECTOR_NAME} state"))
        })
    }

    fn primary_key_column(&self) -> &str {
        self.config
            .primary_key_column
            .as_deref()
            .unwrap_or_else(|| self.tracking_column())
    }

    fn cleanup_target(&self) -> Option<CleanupTarget> {
        let action = if self.config.delete_after_read.unwrap_or(false) {
            CleanupAction::Delete
        } else if let Some(column) = &self.config.processed_column {
            CleanupAction::MarkProcessed {
                column: column.clone(),
            }
        } else {
            return None;
        };
        Some(CleanupTarget {
            key_column: self.primary_key_column().to_string(),
            action,
        })
    }

    fn validate_saved_tracking_column(&mut self) -> Result<(), Error> {
        let configured = self.tracking_column().to_string();
        let saved = &self.state.get_mut().tracking_column;
        // MySQL column names are case-insensitive.
        if saved.eq_ignore_ascii_case(&configured) {
            return Ok(());
        }
        Err(Error::InitError(format!(
            "saved offsets belong to tracking_column '{saved}' but it is now '{configured}'; \
             restore it, or remove this connector's state to re-read from initial_offset"
        )))
    }

    /// A query without `$offset` never reads the saved offsets, and a later switch to
    /// one that does would skip every row the queue left behind below them.
    fn drop_offsets_unused_by_queue(&mut self) {
        if self.cursor_gates_query() {
            return;
        }
        let state = self.state.get_mut();
        if state.tracking_offsets.is_empty() {
            return;
        }
        info!(
            "custom_query does not use $offset, so {CONNECTOR_NAME} connector ID {} drops its \
             saved tracking offsets {:?}",
            self.id, state.tracking_offsets
        );
        state.tracking_offsets.clear();
        let pending_batch = self.pending_batch.get_mut();
        if let Some(pending) = pending_batch {
            pending.state.tracking_offsets.clear();
        } else {
            // An empty queue saves nothing, so a restart would bring the offsets back.
            *pending_batch = Some(PendingBatch {
                state: state.clone(),
                acknowledged: false,
                retiring: true,
            });
        }
    }

    /// Restored operations were staged under the config of the run that wrote them.
    /// Running them under a different key or action would touch rows nobody read.
    fn validate_pending_cleanup(&mut self) -> Result<(), Error> {
        let configured = self.cleanup_target();
        for operation in &self.state.get_mut().pending_operations {
            if configured.as_ref() != Some(&operation.target) {
                return Err(Error::InitError(format!(
                    "the cleanup configuration changed while cleanup of {} delivered row(s) in \
                     table '{}' is pending; restore primary_key_column '{}' and action {:?}",
                    operation.ids.len(),
                    operation.table,
                    operation.target.key_column,
                    operation.target.action
                )));
            }
        }
        Ok(())
    }

    async fn validate_initial_offset(&self, default_database: &str) -> Result<(), Error> {
        let filters_on_offset = self
            .config
            .custom_query
            .as_deref()
            .is_some_and(|query| query.contains("$offset"));
        if !filters_on_offset || self.config.initial_offset.is_some() {
            return Ok(());
        }
        let state = self.state.lock().await;
        let missing: Vec<&str> = self
            .config
            .tables
            .iter()
            .filter(|table| {
                !state
                    .tracking_offsets
                    .contains_key(&self.full_table_name(table, default_database))
            })
            .map(String::as_str)
            .collect();
        drop(state);
        if missing.is_empty() {
            return Ok(());
        }
        Err(Error::InitError(format!(
            "custom_query uses $offset but initial_offset is not set and no stored offset exists \
             for table(s): {}",
            missing.join(", ")
        )))
    }

    async fn dropped_pending_tables(&mut self) -> Result<HashSet<String>, Error> {
        let tables: HashSet<String> = self
            .state
            .get_mut()
            .pending_operations
            .iter()
            .map(|operation| operation.table.clone())
            .collect();
        let pool = self.get_pool()?;
        let mut dropped = HashSet::new();
        for table in tables {
            let (schema, table_name) = table.split_once('.').unwrap_or(("", table.as_str()));
            let exists = table_exists(pool, schema, table_name).await.map_err(|e| {
                Error::InitError(format!("failed to probe existence of table '{table}': {e}"))
            })?;
            if !exists && is_dropped(pool, &table).await? {
                let _: bool = dropped.insert(table);
            }
        }
        Ok(dropped)
    }

    /// The other startup checks cover configured tables only, so saved cleanup of any
    /// other table would run unchecked. Cleanup of a dropped table can never succeed and
    /// would block every other table.
    fn settle_pending_tables(
        &mut self,
        dropped: &HashSet<String>,
        default_database: &str,
        ignore_case: bool,
    ) -> Result<(), Error> {
        let state = self.state.get_mut();
        if state.pending_operations.is_empty() {
            return Ok(());
        }
        let configured: HashMap<TableKey, &String> = self
            .config
            .tables
            .iter()
            .map(|table| (resolve_table(table, default_database, ignore_case), table))
            .collect();
        let mut kept = Vec::with_capacity(state.pending_operations.len());
        for operation in &state.pending_operations {
            if dropped.contains(&operation.table) {
                // Kept because the name may come back with the same rows, but a new table
                // that starts its ids at one again would be read only above it.
                let retained_offset = state
                    .tracking_offsets
                    .get(&offset_key(&operation.table, default_database, ignore_case))
                    .map_or_default(|offset| {
                        format!(
                            "; its saved offset '{offset}' is kept, so a table recreated under \
                             this name is read only above it. If the new table can reuse \
                             values at or below '{offset}', remove this connector's state to \
                             re-read from initial_offset"
                        )
                    });
                warn!(
                    "table '{}' no longer exists, dropping the pending cleanup of {} delivered \
                     row(s) for {CONNECTOR_NAME} connector ID: {}{retained_offset}",
                    operation.table,
                    operation.ids.len(),
                    self.id
                );
                continue;
            }
            let saved = resolve_table(&operation.table, default_database, ignore_case);
            let Some(table) = configured.get(&saved) else {
                return Err(Error::InitError(format!(
                    "cleanup of {} delivered row(s) in table '{}' is pending but tables no longer \
                     lists it; add it back until the cleanup finishes, or remove this \
                     connector's state to re-read from initial_offset",
                    operation.ids.len(),
                    operation.table
                )));
            };
            // The later checks look the table up under its configured name.
            kept.push(PendingOperation {
                table: (*table).clone(),
                ..operation.clone()
            });
        }

        // With nothing left to run, the next poll still has to save the state, or a
        // restart could run the dropped cleanup on a new table of the same name.
        let retiring = kept.is_empty();
        state.pending_operations = kept;
        *self.pending_batch.get_mut() = Some(PendingBatch {
            state: state.clone(),
            acknowledged: !retiring,
            retiring,
        });
        Ok(())
    }

    /// A bound saved for one type can cover unread rows once the column has another.
    fn validate_pending_bounds(
        &mut self,
        columns: &HashMap<String, TrackingColumn>,
    ) -> Result<(), Error> {
        for operation in &self.state.get_mut().pending_operations {
            let (Some(bound), Some(current)) =
                (&operation.tracking_bound, columns.get(&operation.table))
            else {
                continue;
            };
            // `Unknown` means the table is missing, so there is nothing to clean up yet.
            if current.kind != OffsetKind::Unknown
                && bound.kind != OffsetKind::Unknown
                && current.kind != bound.kind
            {
                return Err(Error::InitError(format!(
                    "tracking_column '{}' on table '{}' changed from {:?} to {:?} order while \
                     cleanup of {} delivered row(s) is pending; restore its type, or remove \
                     this connector's state to re-read from initial_offset",
                    bound.column,
                    operation.table,
                    bound.kind,
                    current.kind,
                    operation.ids.len()
                )));
            }
        }
        Ok(())
    }

    /// Saved offsets and cleanup on another server would skip or delete unread rows.
    fn bind_source_identity(&mut self, current: SourceIdentity) -> Result<(), Error> {
        let state = self.state.get_mut();
        match &state.source_identity {
            None => state.source_identity = Some(current),
            Some(stored) if *stored != current => {
                return Err(Error::InitError(format!(
                    "saved state belongs to {stored} but connection_string reaches \
                     {current}; restore connection_string, or remove this connector's \
                     state to re-read from initial_offset"
                )));
            }
            Some(_) => {}
        }
        Ok(())
    }

    /// `WHERE key IN (...)` on a key that repeats marks or deletes every row sharing a
    /// value, including ones that were never read. Tables that don't exist yet are
    /// checked by the first poll that stages cleanup for them.
    async fn validate_cleanup_keys(&mut self) -> Result<(), Error> {
        let Some(target) = self.cleanup_target() else {
            return Ok(());
        };
        let pool = self.get_pool()?;
        let tracking_column = self.tracking_column();
        let mut verified = HashMap::with_capacity(self.config.tables.len());
        let default_database = self.default_database().await;
        let roots = self
            .config
            .tables
            .iter()
            .map(|table| qualified_table(table, &default_database))
            .collect();
        let foreign_keys = async {
            let mut connection = pool.acquire().await?;
            fetch_reachable_foreign_keys(&mut connection, roots, self.ignore_table_case).await
        }
        .await
        .map_err(|e| Error::InitError(format!("failed to check foreign keys: {e}")))?;
        for table in &self.config.tables {
            if let Some(reason) =
                self.unsafe_cleanup_reason(table, &target.action, &default_database, &foreign_keys)
            {
                return Err(Error::InitError(reason));
            }
            let check = cleanup_key_check(pool, table, &target.key_column, tracking_column)
                .await
                .map_err(|e| {
                    Error::InitError(format!(
                        "failed to check primary_key_column '{}' on table '{table}': {e}",
                        target.key_column
                    ))
                })?;
            match check {
                CleanupKeyCheck::Unique => {
                    let _: Option<Instant> = verified.insert(table.clone(), Instant::now());
                }
                CleanupKeyCheck::NotUnique => {
                    return Err(Error::InitError(not_unique_key_message(
                        table,
                        &target.key_column,
                    )));
                }
                CleanupKeyCheck::TrackingColumnMissing => {
                    return Err(Error::InitError(missing_bound_column_message(
                        table,
                        tracking_column,
                    )));
                }
                CleanupKeyCheck::TableMissing => {}
            }
        }
        *self.verified_cleanup_keys.get_mut() = verified;
        Ok(())
    }

    /// Why the table cannot be marked or deleted from safely, or `None` when it can.
    async fn unusable_cleanup_reason(
        &self,
        pool: &Pool<MySql>,
        table: &str,
        target: &CleanupTarget,
    ) -> Result<Option<String>, Error> {
        let key_column = target.key_column.as_str();
        if self
            .verified_cleanup_keys
            .lock()
            .await
            .get(table)
            .is_some_and(|checked_at| checked_at.elapsed() < CLEANUP_KEY_RECHECK_INTERVAL)
        {
            return Ok(None);
        }
        let check = cleanup_key_check(pool, table, key_column, self.tracking_column())
            .await
            .map_err(|e| {
                Error::Connection(format!(
                    "failed to check primary_key_column '{key_column}' on table '{table}': {e}"
                ))
            })?;
        match check {
            CleanupKeyCheck::Unique => {
                let default_database = self.default_database().await;
                let roots = vec![qualified_table(table, &default_database)];
                let foreign_keys = async {
                    let mut connection = pool.acquire().await?;
                    fetch_reachable_foreign_keys(&mut connection, roots, self.ignore_table_case)
                        .await
                }
                .await
                .map_err(|e| {
                    Error::Connection(format!(
                        "failed to check foreign keys on table '{table}': {e}"
                    ))
                })?;
                if let Some(reason) = self.unsafe_cleanup_reason(
                    table,
                    &target.action,
                    &default_database,
                    &foreign_keys,
                ) {
                    return Ok(Some(reason));
                }
                let _: Option<Instant> = self
                    .verified_cleanup_keys
                    .lock()
                    .await
                    .insert(table.to_string(), Instant::now());
                Ok(None)
            }
            CleanupKeyCheck::NotUnique => Ok(Some(not_unique_key_message(table, key_column))),
            CleanupKeyCheck::TrackingColumnMissing => Ok(Some(missing_bound_column_message(
                table,
                self.tracking_column(),
            ))),
            CleanupKeyCheck::TableMissing => Err(Error::Connection(format!(
                "table '{table}' disappeared before its primary_key_column could be checked"
            ))),
        }
    }

    /// The same for every spelling of a table, so respelling it in `tables` keeps its
    /// offset and message ids.
    fn full_table_name(&self, table: &str, default_database: &str) -> String {
        offset_key(table, default_database, self.ignore_table_case)
    }

    async fn default_database(&self) -> String {
        self.state
            .lock()
            .await
            .source_identity
            .as_ref()
            .map_or_default(|identity| identity.database.clone())
    }

    /// Why deleting or marking rows of `table` can delete or change rows that were never
    /// read. MySQL leaves those rows out of the affected count, so `cleanup_overreach`
    /// cannot see them.
    fn unsafe_cleanup_reason(
        &self,
        table: &str,
        action: &CleanupAction,
        default_database: &str,
        foreign_keys: &[ForeignKey],
    ) -> Option<String> {
        let resolve = |name: &str| resolve_table(name, default_database, self.ignore_table_case);
        let configured: HashMap<TableKey, &String> = self
            .config
            .tables
            .iter()
            .map(|name| (resolve(name), name))
            .collect();
        match action {
            CleanupAction::Delete => Some(
                match table_affected_by_delete(&resolve(table), &configured, foreign_keys)? {
                    DeleteHazard::Changes(affected) => format!(
                        "delete_after_read on table '{table}' also deletes or changes unread \
                         rows of table '{affected}' through an ON DELETE CASCADE or SET NULL \
                         foreign key; use processed_column, or change the foreign key"
                    ),
                    DeleteHazard::BlockedBy(child) => format!(
                        "delete_after_read on table '{table}' fails while table '{child}' holds \
                         an unread row that references it through a RESTRICT or NO ACTION \
                         foreign key, and the pending cleanup keeps that row from being read; \
                         use processed_column, or drop the foreign key"
                    ),
                },
            ),
            CleanupAction::MarkProcessed { column } => {
                let affected =
                    table_affected_by_mark(&resolve(table), column, &configured, foreign_keys)?;
                Some(format!(
                    "processed_column '{column}' on table '{table}' also changes unread rows \
                     of table '{affected}' through an ON UPDATE CASCADE or SET NULL foreign \
                     key; take '{column}' out of the foreign key"
                ))
            }
        }
    }

    fn get_pool(&self) -> Result<&Pool<MySql>, Error> {
        self.pool
            .as_ref()
            .ok_or_else(|| Error::InitError("Database not connected".to_string()))
    }

    fn extract_payload_column(
        row: &MySqlRow,
        column_index: usize,
        format: PayloadFormat,
    ) -> Result<Vec<u8>, Error> {
        let column_name = row.columns()[column_index].name();
        match format {
            PayloadFormat::Bytea => {
                let bytes: Option<Vec<u8>> = row.try_get(column_index).map_err(|e| {
                    Error::InvalidRecordValue(format!(
                        "payload column '{column_name}' as bytea: {e}"
                    ))
                })?;
                Ok(bytes.unwrap_or_default())
            }
            PayloadFormat::Text => {
                let text: Option<String> = row.try_get(column_index).map_err(|e| {
                    Error::InvalidRecordValue(format!(
                        "payload column '{column_name}' as text (invalid UTF-8?): {e}"
                    ))
                })?;
                Ok(text.unwrap_or_default().into_bytes())
            }
            PayloadFormat::JsonDirect => {
                let json_value: Option<serde_json::Value> =
                    row.try_get(column_index).map_err(|e| {
                        Error::InvalidRecordValue(format!(
                            "payload column '{column_name}' as json_direct (invalid JSON?): {e}"
                        ))
                    })?;
                serde_json::to_vec(&json_value.unwrap_or(serde_json::Value::Null)).map_err(|e| {
                    Error::InvalidRecordValue(format!(
                        "payload column '{column_name}': failed to serialize JSON: {e}"
                    ))
                })
            }
            PayloadFormat::Json => Err(Error::InvalidConfig), // unreachable! if payload_column is there then payload_format can never be json
        }
    }

    /// Holds a table that did not exist at `open()` to the checks `open()` would have
    /// run, before its first batch can move the cursor. `Ok(false)` while it is still
    /// missing, since there is nothing to read and nothing yet to judge.
    async fn deferred_table_ready(
        &self,
        pool: &Pool<MySql>,
        table: &str,
    ) -> Result<bool, ProbeError> {
        if !self.deferred_tracking_checks.lock().await.contains(table) {
            return Ok(true);
        }
        match self.probe_tracking_column(pool, table).await? {
            TrackingColumnProbe::TableMissing => Ok(false),
            TrackingColumnProbe::Resolved(column) => {
                let _: Option<TrackingColumn> = self
                    .tracking_columns
                    .lock()
                    .await
                    .insert(table.to_string(), column);
                let _: bool = self.deferred_tracking_checks.lock().await.remove(table);
                // The new table can have a foreign key to one that was already verified.
                self.verified_cleanup_keys.lock().await.clear();
                Ok(true)
            }
        }
    }

    async fn known_tracking_column(&self, table: &str) -> TrackingColumn {
        self.tracking_columns
            .lock()
            .await
            .get(table)
            .copied()
            .unwrap_or(TrackingColumn::UNKNOWN)
    }

    async fn set_tracking_kind(&self, table: &str, kind: OffsetKind) {
        self.tracking_columns
            .lock()
            .await
            .entry(table.to_string())
            .or_insert(TrackingColumn::UNKNOWN)
            .kind = kind;
    }

    /// Whether the stored cursor is what limits the rows a poll can see. The built
    /// polling query always filters on it; a `custom_query` does so only if it
    /// interpolates `$offset`.
    fn cursor_gates_query(&self) -> bool {
        self.config
            .custom_query
            .as_ref()
            .is_none_or(|query| query.contains("$offset"))
    }

    /// The offset a poll actually resumes from: the stored cursor, or the configured
    /// starting point before anything has been stored.
    fn effective_offset<'a>(&'a self, last_offset: Option<&'a str>) -> Option<&'a str> {
        last_offset.or(self.config.initial_offset.as_deref())
    }

    fn substitute_query_params(
        &self,
        query: &str,
        table: &str,
        last_offset: Option<&str>,
        batch_size: u32,
        kind: OffsetKind,
    ) -> Result<String, Error> {
        let offset_value = self.effective_offset(last_offset).unwrap_or_default();
        let offset = format_offset_value(offset_value, kind);
        let quoted_table = quote_qualified_identifier(table)?;
        let limit = batch_size.to_string();
        let now = Utc::now();
        let now_unix = now.timestamp().to_string();
        let now = now.to_rfc3339();
        let replacements = [
            ("$table", quoted_table.as_str()),
            ("$offset", offset.as_str()),
            ("$limit", limit.as_str()),
            ("$now_unix", now_unix.as_str()),
            ("$now", now.as_str()),
        ];

        Ok(substitute_query_tokens(query, &replacements))
    }

    /// The query is substituted as text and re-executed once per configured table on
    /// every poll for the life of the process, so a shape that cannot terminate does
    /// not fail, it repeats. What can be judged from the text alone is judged here,
    /// at startup, rather than left to the first poll.
    fn validate_custom_query(&self, query: &str) -> Result<(), Error> {
        let tracking_column = self.tracking_column();

        match leading_statement_token(query) {
            None => {
                return Err(Error::InvalidConfigValue(
                    "custom_query has no statement: it is empty, or nothing but comments"
                        .to_string(),
                ));
            }
            Some(token) if !READ_STATEMENT_STARTS.contains(&token.as_str()) => {
                return Err(Error::InvalidConfigValue(format!(
                    "custom_query must be a read starting with SELECT, WITH, TABLE or a \
                     parenthesized query, found '{token}'"
                )));
            }
            Some(_) => {}
        }

        // Collapsed so `ORDER\nBY` and `ORDER  BY` read the same as `ORDER BY`; the
        // check hard-fails, so a formatting difference must not decide it.
        let normalized = query
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_uppercase();

        if !query.contains("$offset")
            && !self.config.delete_after_read.unwrap_or(false)
            && self.config.processed_column.is_none()
        {
            return Err(Error::InvalidConfigValue(format!(
                "custom_query must filter with $offset (`WHERE {tracking_column} > $offset`), or \
                 set delete_after_read or processed_column"
            )));
        }
        // The connector never adds the processed_column filter to a custom_query, so a
        // queue query that does not filter on it republishes the same rows every poll.
        // Text only, like the ORDER BY check.
        if !query.contains("$offset")
            && !self.config.delete_after_read.unwrap_or(false)
            && let Some(column) = &self.config.processed_column
            && !query.to_lowercase().contains(&column.to_lowercase())
        {
            return Err(Error::InvalidConfigValue(format!(
                "custom_query has no $offset and never names processed_column '{column}', so \
                 it would publish the same rows on every poll, filter with \
                 `WHERE {column} = FALSE`"
            )));
        }
        // The next offset and the cleanup bound are both the last row's tracking value,
        // which is only the batch maximum when the rows arrive ascending. The text cannot
        // prove the order, so the check on the rows stays the real one; this only fails
        // the query that cannot be ordered at all.
        if !normalized.contains("ORDER BY") {
            return Err(Error::InvalidConfigValue(format!(
                "custom_query has no ORDER BY, add `ORDER BY {tracking_column}`"
            )));
        }

        // Without $table the same SQL is executed once per table, so identical rows
        // would be emitted repeatedly, each carrying a different table's metadata,
        // message ID, and tracking offset. Table identity is not recoverable from a
        // static query, so reject the combination instead of guessing one.
        if !query.contains("$table") && self.config.tables.len() > 1 {
            return Err(Error::InvalidConfigValue(format!(
                "custom_query has no $table placeholder but {} tables are configured ({}), use \
                 $table in the query or configure a single table",
                self.config.tables.len(),
                self.config.tables.join(", ")
            )));
        }
        Ok(())
    }

    fn polling_query(
        &self,
        table: &str,
        tracking_column: &str,
        last_offset: Option<&str>,
        batch_size: u32,
        kind: OffsetKind,
    ) -> Result<String, Error> {
        self.config.custom_query.as_deref().map_or_else(
            || self.build_polling_query(table, tracking_column, last_offset, batch_size, kind),
            |query| self.substitute_query_params(query, table, last_offset, batch_size, kind),
        )
    }

    fn build_polling_query(
        &self,
        table: &str,
        tracking_column: &str,
        last_offset: Option<&str>,
        batch_size: u32,
        kind: OffsetKind,
    ) -> Result<String, Error> {
        let quoted_table = quote_qualified_identifier(table)?;
        let quoted_tracking = quote_identifier(tracking_column)?;

        let base_query = format!("SELECT {} FROM {quoted_table}", self.projection()?);

        let mut conditions = Vec::new();

        if let Some(offset) = self.effective_offset(last_offset) {
            conditions.push(format!(
                "{quoted_tracking} > {}",
                format_offset_value(offset, kind)
            ));
        }

        if let Some(processed_col) = &self.config.processed_column {
            let quoted_processed = quote_identifier(processed_col)?;
            conditions.push(format!("{quoted_processed} = FALSE"));
        }

        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        };

        let order_clause = format!(" ORDER BY {quoted_tracking} ASC");
        let limit_clause = format!(" LIMIT {batch_size}");

        Ok(format!(
            "{base_query}{where_clause}{order_clause}{limit_clause}"
        ))
    }

    /// Must match `projection()`, since the startup probe checks these exist.
    fn projected_bound_columns(&self) -> Vec<(&'static str, &str)> {
        let payload_column = self.config.payload_column.as_deref().unwrap_or("");
        if payload_column.is_empty() {
            return Vec::new();
        }
        let tracking_column = self.tracking_column();
        [
            ("payload_column", payload_column),
            ("primary_key_column", self.primary_key_column()),
        ]
        .into_iter()
        .filter(|(_, column)| !column.eq_ignore_ascii_case(tracking_column))
        .collect()
    }

    /// A payload column replaces the row, so fetching the other columns would only
    /// cost network and batch memory.
    fn projection(&self) -> Result<Cow<'static, str>, Error> {
        let payload_column = self.config.payload_column.as_deref().unwrap_or("");
        if payload_column.is_empty() {
            return Ok(Cow::Borrowed("*"));
        }
        let mut columns: Vec<&str> = Vec::with_capacity(3);
        for column in [
            payload_column,
            self.tracking_column(),
            self.primary_key_column(),
        ] {
            if !columns
                .iter()
                .any(|selected| selected.eq_ignore_ascii_case(column))
            {
                columns.push(column);
            }
        }
        let quoted = columns
            .into_iter()
            .map(quote_identifier)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Cow::Owned(quoted.join(", ")))
    }

    fn batch_size(&self) -> u32 {
        self.config.batch_size.unwrap_or(DEFAULT_BATCH_SIZE)
    }

    fn get_max_retries(&self) -> u32 {
        self.config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES)
    }

    async fn apply_pending_operations(
        &self,
        operations: Vec<PendingOperation>,
        deadline: Instant,
    ) -> Result<Vec<PendingOperation>, Error> {
        let mut failed_operations = Vec::new();
        let mut operations = operations.into_iter();
        while let Some(operation) = operations.next() {
            if Instant::now() >= deadline {
                failed_operations.push(operation);
                failed_operations.extend(operations);
                break;
            }
            let result = tokio::time::timeout_at(deadline, async {
                let pool = self.get_pool()?;
                self.mark_or_delete_processed_rows(pool, &operation).await
            })
            .await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    self.log_cleanup_failure(&operation, &error);
                    failed_operations.push(operation);
                }
                Err(_) => {
                    self.log_cleanup_failure(
                        &operation,
                        "cleanup exceeded the 10s budget for one Ack",
                    );
                    failed_operations.push(operation);
                }
            }
        }
        self.record_cleanup_round(&failed_operations)?;
        Ok(failed_operations)
    }

    fn log_cleanup_failure(&self, operation: &PendingOperation, error: impl std::fmt::Display) {
        error!(
            "Failed to mark or delete {} delivered row(s) in table '{}' for {CONNECTOR_NAME} \
             connector ID: {}: {error}",
            operation.ids.len(),
            operation.table,
            self.id
        );
    }

    /// Counts one failure per Ack, however many tables it left behind, so a brief
    /// outage still gets its retry polls when several tables are configured.
    fn record_cleanup_round(&self, failed_operations: &[PendingOperation]) -> Result<(), Error> {
        if failed_operations.is_empty() {
            self.consecutive_cleanup_failures
                .store(0, Ordering::Relaxed);
            return Ok(());
        }
        let consecutive_failures = self
            .consecutive_cleanup_failures
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        if consecutive_failures >= MAX_CONSECUTIVE_CLEANUP_FAILURES {
            return Err(Error::Connection(format!(
                "stopping {CONNECTOR_NAME} connector ID {} after {consecutive_failures} \
                 consecutive Acks left mark/delete operations behind; the cleanup stays in \
                 the saved state and runs again on restart",
                self.id
            )));
        }
        warn!(
            "{} mark/delete operation(s) left for {CONNECTOR_NAME} connector ID: {}, retrying \
             on the next poll ({consecutive_failures} consecutive failed Acks)",
            failed_operations.len(),
            self.id
        );
        Ok(())
    }

    /// Commits only when the statement stayed within the keys it was given. Otherwise it
    /// hit rows that were never read, so it is rolled back and reported as an error.
    async fn mark_or_delete_processed_rows(
        &self,
        pool: &Pool<MySql>,
        operation: &PendingOperation,
    ) -> Result<(), Error> {
        let PendingOperation {
            table,
            ids,
            target,
            tracking_bound,
        } = operation;
        if ids.is_empty() {
            return Ok(());
        }

        let quoted_table = quote_qualified_identifier(table)?;
        let quoted_pk = quote_identifier(&target.key_column)?;
        let placeholders = vec!["?"; ids.len()].join(", ");
        let bound_clause = match tracking_bound {
            Some(bound) => format!(" AND {}", bound.filter()?),
            None => String::new(),
        };

        let query = match &target.action {
            CleanupAction::Delete => {
                if self.verbose {
                    info!("Deleting {} processed rows from '{table}'", ids.len());
                } else {
                    debug!("Deleting {} processed rows from '{table}'", ids.len());
                }
                format!(
                    "DELETE FROM {quoted_table} WHERE {quoted_pk} IN ({placeholders}){bound_clause}"
                )
            }
            CleanupAction::MarkProcessed { column } => {
                let quoted_processed = quote_identifier(column)?;
                if self.verbose {
                    info!("Marking {} rows as processed in '{table}'", ids.len());
                } else {
                    debug!("Marking {} rows as processed in '{table}'", ids.len());
                }
                format!(
                    "UPDATE {quoted_table} SET {quoted_processed} = TRUE WHERE {quoted_pk} IN ({placeholders}){bound_clause}"
                )
            }
        };

        let default_database = self.default_database().await;
        // The query and its binds are rebuilt on every attempt because with_retry
        // calls the closure once per try and each `execute` consumes the query. Not
        // persistent for the same reason as the polling query: the inlined tracking
        // bound and the IN list length make the SQL text unique per batch. Each attempt
        // opens its own transaction because a deadlock rolls the whole one back.
        let rejection = with_retry(
            || async {
                let mut transaction = pool.begin_with("START TRANSACTION READ WRITE").await?;
                let mut prepared = sqlx::query(AssertSqlSafe(query.as_str())).persistent(false);
                for id in ids {
                    prepared = match id {
                        PkValue::Text(text) => prepared.bind(text),
                        PkValue::Bytes(bytes) => prepared.bind(bytes),
                    };
                }
                let rows_affected = prepared.execute(&mut *transaction).await?.rows_affected();
                let mut rejection = cleanup_overreach(operation, rows_affected);
                if rejection.is_none()
                    && let Some(bound) = tracking_bound
                {
                    rejection =
                        changed_bound_reason(&mut transaction, operation, bound, &default_database)
                            .await?;
                }
                if rejection.is_none() {
                    // Read after the statement: until the commit its metadata locks keep
                    // a new foreign key off every table it reached, so these are all the
                    // keys that fired. A cached check can be up to a minute old.
                    let foreign_keys = fetch_reachable_foreign_keys(
                        &mut transaction,
                        vec![qualified_table(table, &default_database)],
                        self.ignore_table_case,
                    )
                    .await?;
                    rejection = self.unsafe_cleanup_reason(
                        table,
                        &target.action,
                        &default_database,
                        &foreign_keys,
                    );
                }
                if rejection.is_some() {
                    transaction.rollback().await?;
                } else {
                    transaction.commit().await?;
                }
                Ok(rejection)
            },
            self.get_max_retries(),
            self.retry_delay,
        )
        .await?;

        rejection.map_or(Ok(()), |reason| Err(Error::Storage(reason)))
    }

    async fn poll_tables(&self) -> Result<PolledBatch, Error> {
        let pool = self.get_pool()?;

        let batch_size = self.batch_size();
        let tracking_column = self.tracking_column();
        let pk_column = self.primary_key_column();

        let source = self
            .state
            .lock()
            .await
            .source_identity
            .clone()
            .ok_or_else(|| Error::InitError("MySQL server not identified".to_string()))?;
        let row_config = RowProcessingConfig {
            source: &source,
            table: "",
            full_table_name: "",
            tracking_column,
            pk_column,
            payload_format: self.payload_format(),
            payload_col: self.config.payload_column.as_deref().unwrap_or(""),
            snake_case_columns: self.config.snake_case_columns.unwrap_or(false),
            include_metadata: self.config.include_metadata.unwrap_or(true),
            cleanup: self.cleanup_target().is_some(),
        };

        // Phase 1: fetch and process every table into its own buffer without any
        // side effect. A `process_row` failure is deterministic (a row that cannot
        // be decoded fails identically every cycle), so a failing table is logged
        // with its resume offset and skipped rather than aborting the whole poll:
        // nothing has been marked yet, its rows stay in MySQL, and the remaining
        // tables still make progress. The operator sees exactly which table and
        // offset to fix.
        //
        // An ordering violation is handled one step further. Retrying it would
        // re-run the same query, re-decode the same rows, and hit the same failure
        // forever, so the table is latched off instead of being retried each cycle.
        let mut batches: Vec<TableBatch> = Vec::with_capacity(self.config.tables.len());

        let poll_number = self.polls.fetch_add(1, Ordering::Relaxed) + 1;
        let poisoned = { self.poisoned_tables.lock().await.clone() };
        let mut newly_poisoned: Vec<String> = Vec::new();

        for table in &self.config.tables {
            if poisoned.contains(table) {
                continue;
            }

            match self.deferred_table_ready(pool, table).await {
                Ok(true) => {}
                Ok(false) => {
                    debug!("Table '{table}' does not exist yet, skipping this poll");
                    continue;
                }
                Err(ProbeError::Rejected(reason)) => {
                    error!("Table '{table}': {reason}. Table disabled until restart.");
                    newly_poisoned.push(table.clone());
                    continue;
                }
                Err(ProbeError::Query(reason)) => {
                    error!("Table '{table}': {reason}, skipping this cycle");
                    continue;
                }
            }

            // Get last offset with minimal lock time
            let full_table_name = self.full_table_name(table, &source.database);
            let last_offset = {
                let state = self.state.lock().await;
                state.tracking_offsets.get(&full_table_name).cloned()
            };

            match self
                .fetch_table_batch(
                    &RowProcessingConfig {
                        table,
                        full_table_name: &full_table_name,
                        ..row_config
                    },
                    batch_size,
                    last_offset.as_deref(),
                )
                .await
            {
                Ok(batch) => {
                    if self.verbose {
                        info!("Fetched {} rows from table '{table}'", batch.messages.len());
                    } else {
                        debug!("Fetched {} rows from table '{table}'", batch.messages.len());
                    }
                    if !batch.messages.is_empty() {
                        let _: Option<u32> = self.cursor_regressions.lock().await.remove(table);
                    }
                    batches.push(batch);
                }
                Err(error) => {
                    let permanent = self
                        .report_fetch_failure(table, last_offset.as_deref(), error)
                        .await;
                    if permanent {
                        newly_poisoned.push(table.clone());
                    }
                }
            }
        }

        self.disable_tables(newly_poisoned).await;
        if poll_number.is_multiple_of(DISABLED_TABLES_LOG_INTERVAL) {
            self.log_disabled_tables().await;
        }

        self.stage_batches(pool, batches).await
    }

    /// Logs why a table produced no batch. `true` when retrying cannot help, so the
    /// table has to be disabled.
    async fn report_fetch_failure(
        &self,
        table: &str,
        last_offset: Option<&str>,
        failure: FetchError,
    ) -> bool {
        let offset = last_offset.unwrap_or("<start>");
        match failure {
            FetchError::Ordering(reason)
            | FetchError::MissingTrackingColumn(reason)
            | FetchError::AmbiguousColumns(reason)
            | FetchError::ForeignCleanupColumn(reason)
            | FetchError::UnusableTrackingType(reason) => {
                error!(
                    "Table '{table}' at offset {offset}: {reason}. Table disabled until restart."
                );
                return true;
            }
            FetchError::CursorRegression(reason) => {
                // Cleared only by a batch that carried rows, so the run counts polls
                // since the table last published anything. An idle poll produces as
                // little as a rejected one does and must not read as recovery.
                let consecutive = *self
                    .cursor_regressions
                    .lock()
                    .await
                    .entry(table.to_string())
                    .and_modify(|polls| *polls += 1)
                    .or_insert(1);
                if consecutive >= CURSOR_REGRESSION_ERROR_THRESHOLD {
                    error!(
                        "Table '{table}' at offset {offset}: {reason}. Skipping this poll \
                         ({consecutive} consecutive polls)."
                    );
                } else {
                    warn!("Table '{table}' at offset {offset}: {reason}. Skipping this poll.");
                }
            }
            FetchError::StaleOffsetKind(reason) => {
                warn!("Table '{table}' at offset {offset}: {reason}. Retrying on the next poll.");
            }
            FetchError::UnusableTrackingValue(reason)
            | FetchError::UnusableCleanupKey(reason)
            | FetchError::OversizedPayload(reason) => {
                error!(
                    "Table '{table}' at offset {offset}: {reason}. Retrying each poll until the row \
                     is fixed."
                );
            }
            FetchError::Other(error) => {
                error!(
                    "Failed to process table '{table}' at offset {offset}, skipping this cycle: {error}"
                );
            }
        }
        false
    }

    async fn disable_tables(&self, newly_poisoned: Vec<String>) {
        if newly_poisoned.is_empty() {
            return;
        }
        let mut poisoned_tables = self.poisoned_tables.lock().await;
        poisoned_tables.extend(newly_poisoned);
        let all_disabled = self
            .config
            .tables
            .iter()
            .all(|table| poisoned_tables.contains(table));
        drop(poisoned_tables);
        if all_disabled {
            error!(
                "All configured tables are disabled because their batches cannot yield a \
                 cursor; {CONNECTOR_NAME} connector with ID: {} is idle until restarted",
                self.id
            );
        }
    }

    /// From the next poll on a disabled table is skipped before anything is logged, so
    /// the one line written when it was disabled can scroll out of the operator's log
    /// window and leave a dark connector looking healthy.
    async fn log_disabled_tables(&self) {
        let mut disabled: Vec<String> = self.poisoned_tables.lock().await.iter().cloned().collect();
        if disabled.is_empty() {
            return;
        }
        disabled.sort_unstable();
        error!(
            "{} of {} configured table(s) are still disabled and are not being polled by \
             {CONNECTOR_NAME} connector with ID: {}, and will stay that way until it is \
             restarted: {}",
            disabled.len(),
            self.config.tables.len(),
            self.id,
            disabled.join(", ")
        );
    }

    /// Phase 2: stage each table's batch. Nothing touches MySQL or the live state
    /// here: the offsets and the mark/delete are applied in `on_batch_result` once
    /// the runtime has sent the batch and saved this candidate state, and a Nack
    /// throws the candidate away so the same rows are read again.
    async fn stage_batches(
        &self,
        pool: &Pool<MySql>,
        batches: Vec<TableBatch>,
    ) -> Result<PolledBatch, Error> {
        let cleanup_target = self.cleanup_target();
        let tracking_column = self.tracking_column();
        let default_database = self.default_database().await;
        // A queue query keeps no offset. The cleanup bound comes from each batch.
        let keeps_offsets = self.cursor_gates_query();
        let mut candidate_state = self.state.lock().await.clone();
        let mut any_batch_full = false;
        let mut operations = Vec::new();
        let mut messages = Vec::new();
        let mut total_processed: u64 = 0;

        for mut batch in batches {
            if let Some(target) = &cleanup_target
                && !batch.messages.is_empty()
            {
                let unusable = match self
                    .unusable_cleanup_reason(pool, &batch.table, target)
                    .await
                {
                    Ok(reason) => reason,
                    Err(error) => {
                        error!("Table '{}' skipped this cycle: {error}", batch.table);
                        continue;
                    }
                };
                if let Some(reason) = unusable {
                    error!("{reason}. Table disabled until restart.");
                    let _: bool = self.poisoned_tables.lock().await.insert(batch.table);
                    continue;
                }

                let tracking = self.known_tracking_column(&batch.table).await;
                operations.push(PendingOperation {
                    table: batch.table.clone(),
                    ids: std::mem::take(&mut batch.processed_ids),
                    target: target.clone(),
                    tracking_bound: batch.max_offset.clone().map(|offset| TrackingBound {
                        column: tracking_column.to_string(),
                        offset,
                        kind: tracking.kind,
                    }),
                });
            }

            // A full batch means the LIMIT was hit, so more rows are waiting. Counted
            // only once staged: a discarded batch moved no offset, so skipping the
            // pause would re-fetch the same rows in a tight loop.
            any_batch_full |= batch.full;
            total_processed += batch.messages.len() as u64;
            messages.append(&mut batch.messages);
            if keeps_offsets && let Some(offset) = batch.max_offset {
                let _: Option<String> = candidate_state.tracking_offsets.insert(
                    self.full_table_name(&batch.table, &default_database),
                    offset,
                );
            }
        }

        let pending = (total_processed > 0).then(|| {
            candidate_state.processed_rows += total_processed;
            candidate_state.pending_operations = operations;
            PendingBatch {
                state: candidate_state,
                acknowledged: false,
                retiring: false,
            }
        });

        self.last_batch_full
            .store(any_batch_full, Ordering::Relaxed);
        Ok(PolledBatch { messages, pending })
    }

    async fn fetch_table_batch(
        &self,
        table_config: &RowProcessingConfig<'_>,
        batch_size: u32,
        last_offset: Option<&str>,
    ) -> Result<TableBatch, FetchError> {
        let pool = self.get_pool()?;
        let RowProcessingConfig {
            table,
            tracking_column,
            ..
        } = *table_config;

        let known = self.known_tracking_column(table).await;
        let mut query_kind = known.kind;
        let mut query =
            self.polling_query(table, tracking_column, last_offset, batch_size, query_kind)?;
        // An aliased cursor has no information_schema row, and a filter written for an
        // unknown type (`code > 0` on a VARCHAR) may return no rows to learn it from.
        if query_kind == OffsetKind::Unknown
            && let Some(prepared) = prepared_tracking_column(pool, &query, tracking_column)
                .await
                .as_ref()
                .and_then(result_column_kind)
        {
            self.set_tracking_kind(table, prepared).await;
            query_kind = prepared;
            query =
                self.polling_query(table, tracking_column, last_offset, batch_size, query_kind)?;
        }

        let rows = self.fetch_rows(pool, &query, batch_size).await?;
        if rows.is_empty()
            && self
                .polls
                .load(Ordering::Relaxed)
                .is_multiple_of(IDLE_TYPE_RECHECK_INTERVAL)
        {
            self.recheck_tracking_type(pool, table_config, &query, query_kind, last_offset)
                .await?;
        }

        let result_columns = rows
            .first()
            .map(|first| inspect_result_columns(first, table_config, self.ignore_table_case))
            .transpose()?
            .unwrap_or_default();
        self.report_fallback_columns(table, &result_columns.fallback_columns)
            .await;

        let resume_from = if self.cursor_gates_query() {
            self.effective_offset(last_offset).map(str::to_string)
        } else {
            None
        };

        // The result set describes what this query actually returned, so it outranks
        // whatever `information_schema` said at startup and is the only answer
        // available for a computed column.
        let kind = match result_columns
            .observed_kind
            .filter(|observed| *observed != query_kind)
        {
            Some(observed) => {
                self.set_tracking_kind(table, observed).await;
                // The query was already sent with the stale kind, so its offset literal
                // may be quoted for the wrong type.
                if let Some(offset) = &resume_from
                    && offset_literal_diverged(offset, query_kind, observed)
                {
                    return Err(FetchError::StaleOffsetKind(format!(
                        "tracking_column '{tracking_column}' type differs from the one detected \
                         at startup (filtered with {}, expected {}), batch discarded",
                        format_offset_value(offset, query_kind),
                        format_offset_value(offset, observed)
                    )));
                }
                observed
            }
            None => query_kind,
        };

        let check_order = !result_columns.collated_text || known.verifiable_collation;
        let cursor_delivered = last_offset.is_some() && !table_config.cleanup;
        let ordering = OrderingGuard::new(
            tracking_column,
            kind,
            check_order,
            resume_from,
            cursor_delivered,
        );
        Self::collect_batch(
            rows,
            table_config,
            &result_columns.published_names,
            ordering,
            batch_size,
        )
    }

    /// Turns the rows into the table's batch, held to the cursor by `ordering`.
    fn collect_batch(
        rows: Vec<MySqlRow>,
        table_config: &RowProcessingConfig<'_>,
        published_names: &[String],
        mut ordering: OrderingGuard<'_>,
        batch_size: u32,
    ) -> Result<TableBatch, FetchError> {
        let RowProcessingConfig {
            table,
            tracking_column,
            pk_column,
            cleanup,
            ..
        } = *table_config;
        let mut batch = TableBatch {
            table: table.to_string(),
            messages: Vec::with_capacity(rows.len()),
            processed_ids: Vec::with_capacity(if cleanup { rows.len() } else { 0 }),
            max_offset: None,
            full: rows.len() >= batch_size as usize,
        };
        for row in rows {
            let processed =
                Self::process_row(&row, table_config, published_names).inspect_err(|e| {
                    error!(
                        "Failed to decode row in table '{table}' (pk {}): {e}",
                        pk_for_log(&row, pk_column)
                    );
                })?;

            let Some(value) = processed.tracking_value else {
                return Err(unusable_tracking_value(
                    tracking_column,
                    &pk_for_log(&row, pk_column),
                ));
            };
            if ordering.repeats_delivered_cursor(&value) {
                continue;
            }
            let payload_len = processed.message.payload.len();
            if exceeds_payload_limit(payload_len) {
                return Err(oversized_payload(payload_len, &pk_for_log(&row, pk_column)));
            }
            if cleanup {
                let pk = processed
                    .row_pk
                    .ok_or_else(|| unusable_cleanup_key(pk_column, &value))?;
                batch.processed_ids.push(pk);
            }
            ordering
                .accept(value)
                .map_err(|violation| match violation {
                    OrderingViolation::WithinBatch(reason) => FetchError::Ordering(reason),
                    OrderingViolation::BelowCursor(reason) => FetchError::CursorRegression(reason),
                })?;

            batch.messages.push(processed.message);
        }
        batch.max_offset = ordering.into_cursor();
        // A batch of nothing but the delivered cursor row has not moved, so it must not
        // skip the pause.
        batch.full &= !batch.messages.is_empty();

        Ok(batch)
    }

    async fn fetch_rows(
        &self,
        pool: &Pool<MySql>,
        query: &str,
        batch_size: u32,
    ) -> Result<Vec<MySqlRow>, Error> {
        // A custom_query may omit LIMIT, and reading its whole result would hold the
        // backlog in memory and overflow the cleanup's `IN (...)`. Not persistent: the
        // offset makes every query text unique.
        let row_limit = batch_size as usize;
        with_retry(
            || {
                sqlx::query(AssertSqlSafe(query))
                    .persistent(false)
                    .fetch(pool)
                    .take(row_limit)
                    .try_collect::<Vec<_>>()
            },
            self.get_max_retries(),
            self.retry_delay,
        )
        .await
    }

    /// The next poll filters by the new type. An unusable one disables the table, as it
    /// would on a returned row.
    async fn recheck_tracking_type(
        &self,
        pool: &Pool<MySql>,
        table_config: &RowProcessingConfig<'_>,
        query: &str,
        query_kind: OffsetKind,
        last_offset: Option<&str>,
    ) -> Result<(), FetchError> {
        let RowProcessingConfig {
            table,
            tracking_column,
            ..
        } = *table_config;
        let Some(column) = prepared_tracking_column(pool, query, tracking_column).await else {
            return Ok(());
        };
        ensure_tracking_type_usable(&column)?;
        let Some(kind) = result_column_kind(&column).filter(|kind| *kind != query_kind) else {
            return Ok(());
        };
        self.set_tracking_kind(table, kind).await;
        warn!(
            "tracking_column '{tracking_column}' on table '{table}' changed from {query_kind:?} \
             to {kind:?} order while {CONNECTOR_NAME} connector ID: {} is running; rows that \
             sort before the offset '{}' in the new order are never read, remove this \
             connector's state if new values start below it",
            self.id,
            self.effective_offset(last_offset).unwrap_or("<start>")
        );
        Ok(())
    }

    /// Warns once per run and type instead of once per row, which at a large batch size
    /// and a short poll interval would flood the log with the same line.
    async fn report_fallback_columns(&self, table: &str, fallback_columns: &[(String, String)]) {
        if fallback_columns.is_empty() {
            return;
        }
        let mut reported = self.reported_fallback_columns.lock().await;
        for (column, type_name) in fallback_columns {
            if reported.insert((table.to_string(), column.clone(), type_name.clone())) {
                warn!(
                    "Column '{column}' of table '{table}' has MySQL type '{type_name}' without \
                     a dedicated decoder for {CONNECTOR_NAME} connector ID: {}, reading it as \
                     text or base64 bytes, a value that is neither fails the batch",
                    self.id
                );
            }
        }
    }

    fn process_row(
        row: &MySqlRow,
        config: &RowProcessingConfig,
        column_names: &[String],
    ) -> Result<ProcessedRow, Error> {
        let needs_pk = config.needs_pk();
        let mut row_pk: Option<PkValue> = None;
        let mut tracking_value: Option<String> = None;

        // Payload column set: only extract it plus tracking/pk columns.
        // Avoids extract_column_value on every other column since the data map
        // built below would be discarded anyway.
        if !config.payload_col.is_empty() {
            let mut extracted_payload: Option<Vec<u8>> = None;
            for (i, column) in row.columns().iter().enumerate() {
                let name = column.name();
                if name.eq_ignore_ascii_case(config.payload_col) {
                    extracted_payload =
                        Some(Self::extract_payload_column(row, i, config.payload_format)?);
                }
                let is_tracking = name.eq_ignore_ascii_case(config.tracking_column);
                let is_pk = needs_pk && name.eq_ignore_ascii_case(config.pk_column);
                if is_tracking {
                    let value = extract_column_value(row, i)?;
                    tracking_value = column_value_as_string(row, i, &value)?;
                    if is_pk {
                        row_pk = pk_value_from_decoded(row, i, &value)?;
                    }
                } else if is_pk {
                    row_pk = extract_pk_value(row, i)?;
                }
            }

            // Every extract_payload_column arm yields Ok for a NULL column, so None
            // here means the column was absent. Falling back to the whole-row JSON
            // would publish bytes contradicting the schema derived from payload_format.
            let payload = extracted_payload.ok_or_else(|| {
                Error::InvalidRecordValue(format!(
                    "table '{}': payload_column '{}' not present in the result set",
                    config.table, config.payload_col
                ))
            })?;

            return Ok(build_processed_row(config, payload, tracking_value, row_pk));
        }

        let mut data = Vec::with_capacity(column_names.len());
        for ((i, column), column_name) in row.columns().iter().enumerate().zip(column_names) {
            let name = column.name();
            let value = extract_column_value(row, i)?;
            if name.eq_ignore_ascii_case(config.tracking_column) {
                tracking_value = column_value_as_string(row, i, &value)?;
            }
            if needs_pk && name.eq_ignore_ascii_case(config.pk_column) {
                row_pk = pk_value_from_decoded(row, i, &value)?;
            }
            data.push((column_name.as_str(), value));
        }
        let data = ColumnValues(data);

        // Not simd_json: other workspace crates enable serde_json's `arbitrary_precision`,
        // whose numbers only serde_json writes as numbers.
        let payload = if config.include_metadata {
            let record = DatabaseRecord {
                table_name: config.table,
                operation_type: "SELECT",
                timestamp: Utc::now(),
                data,
                old_data: None,
            };
            serde_json::to_vec(&record).map_err(|e| {
                Error::InvalidRecordValue(format!(
                    "table '{}': failed to serialize row to JSON: {e}",
                    config.table
                ))
            })?
        } else {
            serde_json::to_vec(&data).map_err(|e| {
                Error::InvalidRecordValue(format!(
                    "table '{}': failed to serialize row to JSON: {e}",
                    config.table
                ))
            })?
        };

        Ok(build_processed_row(config, payload, tracking_value, row_pk))
    }
}

/// Type-faithful primary-key extraction. Binary columns are taken as raw bytes
/// rather than routed through the base64 path in `extract_column_value`, so the
/// value can be bound back into `WHERE pk IN (...)` and match the row. Everything
/// else takes the string form MySQL parses back to the same value. Returns None
/// only for a NULL pk, which a real primary key cannot be.
fn extract_pk_value(row: &MySqlRow, column_index: usize) -> Result<Option<PkValue>, Error> {
    if is_binary_column(&row.columns()[column_index]) {
        return binary_pk_value(row, column_index);
    }
    let value = extract_column_value(row, column_index)?;
    pk_value_from_decoded(row, column_index, &value)
}

/// Like `extract_pk_value` for a column the caller has already decoded, so the
/// common key column is not decoded a second time per row.
fn pk_value_from_decoded(
    row: &MySqlRow,
    column_index: usize,
    value: &serde_json::Value,
) -> Result<Option<PkValue>, Error> {
    if is_binary_column(&row.columns()[column_index]) {
        return binary_pk_value(row, column_index);
    }
    Ok(column_value_as_string(row, column_index, value)?.map(PkValue::Text))
}

const BINARY_TYPE_NAMES: &[&str] = &[
    "BINARY",
    "VARBINARY",
    "TINYBLOB",
    "BLOB",
    "MEDIUMBLOB",
    "LONGBLOB",
];

fn is_binary_column(column: &MySqlColumn) -> bool {
    BINARY_TYPE_NAMES.contains(&column.type_info().name()) && !is_bin_collated_text(column)
}

/// MySQL sets the BINARY flag on `_bin`-collated text as well as on bytes, so sqlx
/// names `VARCHAR ... COLLATE utf8mb4_bin` `VARBINARY`. Only bytes carry the `binary`
/// collation, and that is what `str` refuses to decode from.
fn is_bin_collated_text(column: &MySqlColumn) -> bool {
    BINARY_TYPE_NAMES.contains(&column.type_info().name())
        && <str as Type<MySql>>::compatible(column.type_info())
}

fn binary_pk_value(row: &MySqlRow, column_index: usize) -> Result<Option<PkValue>, Error> {
    let column = &row.columns()[column_index];
    let bytes: Option<Vec<u8>> = row.try_get(column_index).map_err(|e| {
        Error::InvalidRecordValue(format!(
            "primary key column '{}' (MySQL type '{}'): {e}",
            column.name(),
            column.type_info().name()
        ))
    })?;
    Ok(bytes.map(PkValue::Bytes))
}

/// `None` for a NULL, whatever the column type.
fn decode_column<'r, T>(row: &'r MySqlRow, column_index: usize) -> Result<Option<T>, Error>
where
    T: Decode<'r, MySql> + Type<MySql>,
{
    row.try_get(column_index).map_err(|e| {
        let column = &row.columns()[column_index];
        Error::InvalidRecordValue(format!(
            "column '{}' (MySQL type '{}'): {e}",
            column.name(),
            column.type_info().name()
        ))
    })
}

/// `zero` stands in for a zero date, which `None` would publish as a NULL.
fn decode_date<'r, T>(
    row: &'r MySqlRow,
    column_index: usize,
    zero: &str,
) -> Result<serde_json::Value, Error>
where
    T: Decode<'r, MySql> + Type<MySql> + ToString,
{
    Ok(match decode_column::<T>(row, column_index)? {
        Some(date) => date.to_string().into(),
        None if is_zero_date(row, column_index)? => zero.into(),
        None => serde_json::Value::Null,
    })
}

/// sqlx reports a zero date as null, but only a real NULL has no bytes.
fn is_zero_date(row: &MySqlRow, column_index: usize) -> Result<bool, Error> {
    let value = row.try_get_raw(column_index).map_err(|e| {
        Error::InvalidRecordValue(format!(
            "column '{}': {e}",
            row.columns()[column_index].name()
        ))
    })?;
    Ok(value.is_null() && <&[u8] as Decode<MySql>>::decode(value).is_ok())
}

/// sqlx names every `TINYINT` of display width 1 `BOOLEAN` and decodes it as `!= 0`,
/// which would publish a stored 2 as `true`. Unsigned is read as `u8` so 200 does not
/// wrap to -56.
fn decode_boolean_column(row: &MySqlRow, column_index: usize) -> Result<Option<i16>, Error> {
    if <u8 as Type<MySql>>::compatible(row.columns()[column_index].type_info()) {
        return Ok(decode_column::<u8>(row, column_index)?.map(i16::from));
    }
    Ok(decode_column::<i8>(row, column_index)?.map(i16::from))
}

fn extract_column_value(row: &MySqlRow, column_index: usize) -> Result<serde_json::Value, Error> {
    let column = &row.columns()[column_index];
    let type_name = column.type_info().name();

    Ok(match type_name {
        "BOOLEAN" => match decode_boolean_column(row, column_index)? {
            Some(0) => false.into(),
            Some(1) => true.into(),
            stored => stored.into(),
        },
        "TINYINT" => decode_column::<i8>(row, column_index)?.into(),
        "SMALLINT" => decode_column::<i16>(row, column_index)?.into(),
        "MEDIUMINT" | "INT" => decode_column::<i32>(row, column_index)?.into(),
        "BIGINT" => decode_column::<i64>(row, column_index)?.into(),
        "TINYINT UNSIGNED" => decode_column::<u8>(row, column_index)?.into(),
        "SMALLINT UNSIGNED" | "YEAR" => decode_column::<u16>(row, column_index)?.into(),
        "MEDIUMINT UNSIGNED" | "INT UNSIGNED" => decode_column::<u32>(row, column_index)?.into(),
        "BIGINT UNSIGNED" | "BIT" => decode_column::<u64>(row, column_index)?.into(),
        // Widened first: serde_json's `arbitrary_precision`, which other workspace crates
        // enable, renders an f32 with different digits.
        "FLOAT" => decode_column::<f32>(row, column_index)?
            .map(f64::from)
            .into(),
        "DOUBLE" => decode_column::<f64>(row, column_index)?.into(),
        "DECIMAL" => decode_column::<BigDecimal>(row, column_index)?
            .map(|decimal| decimal.to_plain_string())
            .into(),
        "DATE" => decode_date::<NaiveDate>(row, column_index, "0000-00-00")?,
        "TIME" => decode_column::<MySqlTime>(row, column_index)?
            .map(|time| time.to_string())
            .into(),
        "DATETIME" => decode_date::<NaiveDateTime>(row, column_index, "0000-00-00 00:00:00")?,
        "TIMESTAMP" => decode_date::<DateTime<Utc>>(row, column_index, "0000-00-00 00:00:00 UTC")?,
        "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB"
            if is_binary_column(column) =>
        {
            decode_column::<&[u8]>(row, column_index)?
                .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes))
                .into()
        }
        // The binary names that reach this arm are `_bin`-collated text.
        "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT" | "ENUM" | "SET"
        | "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => {
            decode_column::<String>(row, column_index)?.into()
        }
        "JSON" => decode_column::<serde_json::Value>(row, column_index)?.into(),
        "NULL" => serde_json::Value::Null,
        _ => {
            if let Ok(text) = row.try_get::<Option<String>, _>(column_index) {
                return Ok(text.into());
            }
            if let Ok(bytes) = row.try_get::<Option<&[u8]>, _>(column_index) {
                return Ok(bytes
                    .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes))
                    .into());
            }
            // Publishing null here would advance the cursor past a value that was
            // never delivered, and delete_after_read would then drop the source row.
            let column_name = column.name();
            return Err(Error::InvalidRecordValue(format!(
                "column '{column_name}' has unsupported MySQL type '{type_name}' \
                 that decodes as neither text nor bytes"
            )));
        }
    })
}

/// The type names with their own arm in `extract_column_value`. Any other type, such as
/// GEOMETRY or VECTOR, is tried as text, then as base64 bytes.
fn has_native_decoder(type_name: &str) -> bool {
    matches!(
        type_name,
        "BOOLEAN"
            | "TINYINT"
            | "SMALLINT"
            | "MEDIUMINT"
            | "INT"
            | "BIGINT"
            | "TINYINT UNSIGNED"
            | "SMALLINT UNSIGNED"
            | "YEAR"
            | "MEDIUMINT UNSIGNED"
            | "INT UNSIGNED"
            | "BIGINT UNSIGNED"
            | "BIT"
            | "FLOAT"
            | "DOUBLE"
            | "DECIMAL"
            | "DATE"
            | "TIME"
            | "DATETIME"
            | "TIMESTAMP"
            | "BINARY"
            | "VARBINARY"
            | "TINYBLOB"
            | "BLOB"
            | "MEDIUMBLOB"
            | "LONGBLOB"
            | "CHAR"
            | "VARCHAR"
            | "TINYTEXT"
            | "TEXT"
            | "MEDIUMTEXT"
            | "LONGTEXT"
            | "ENUM"
            | "SET"
            | "JSON"
            | "NULL"
    )
}

/// Best-effort primary-key value for diagnostics when a row fails to decode.
/// Falls back to "unknown" if the pk column is absent or itself fails to extract,
/// so logging a decode failure never masks it with a second error.
fn pk_for_log(row: &MySqlRow, pk_column: &str) -> String {
    row.columns()
        .iter()
        .position(|column| column.name().eq_ignore_ascii_case(pk_column))
        .and_then(|index| extract_column_value(row, index).ok())
        .and_then(|value| value_as_string(&value))
        .unwrap_or_else(|| "unknown".to_string())
}

fn value_as_string(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Array(_)
        | serde_json::Value::Object(_) => None,
    }
}

/// The string form of a column value that MySQL parses back to the value it came
/// from, which for `TIMESTAMP` is not its payload form: that one carries chrono's
/// trailing ` UTC`. A `SELECT` only warns about the superfluous delimiter, but the
/// same conversion inside the mark/delete DML is an error under the default
/// `STRICT_TRANS_TABLES`, so both the cursor and the `WHERE pk IN (...)` binding
/// take this form. Only the payload keeps chrono's rendering.
fn column_value_as_string(
    row: &MySqlRow,
    column_index: usize,
    value: &serde_json::Value,
) -> Result<Option<String>, Error> {
    // MySQL's default sql_mode refuses a zero date literal, so it cannot be a cursor or key.
    if is_zero_date(row, column_index)? {
        return Ok(None);
    }
    let column = &row.columns()[column_index];
    match column.type_info().name() {
        // Its JSON form is `true` or `false`, which has no key a `WHERE` can match.
        "BOOLEAN" => {
            return Ok(decode_boolean_column(row, column_index)?.map(|stored| stored.to_string()));
        }
        "TIMESTAMP" => {}
        _ => return Ok(value_as_string(value)),
    }

    let timestamp: Option<DateTime<Utc>> = row.try_get(column_index).map_err(|e| {
        Error::InvalidRecordValue(format!(
            "tracking column '{}' (MySQL type 'TIMESTAMP'): {e}",
            column.name()
        ))
    })?;
    Ok(timestamp.map(timestamp_cursor))
}

/// Fixed width, so the collation comparison a temporal cursor is ordered by agrees
/// with the instants the values stand for.
fn timestamp_cursor(timestamp: DateTime<Utc>) -> String {
    timestamp.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

fn build_processed_row(
    config: &RowProcessingConfig,
    payload: Vec<u8>,
    tracking_value: Option<String>,
    row_pk: Option<PkValue>,
) -> ProcessedRow {
    let now = Utc::now().timestamp_micros().cast_unsigned();
    // Changing how `column_value_as_string` renders a type re-keys its rows and breaks
    // dedup for rows replayed across the upgrade.
    // Keyed by the pk alone, a row reusing a delivered key (`REPLACE INTO`) would get
    // its predecessor's id and an id-deduplicating sink would drop it. The tracking
    // value differs for the new row but not on a replay.
    let pk_key = row_pk
        .as_ref()
        .filter(|_| !config.pk_is_tracking())
        .map(PkValue::as_key);
    let id = match (pk_key.as_deref(), tracking_value.as_deref()) {
        (Some(pk), Some(tracking)) => {
            message_id(config.source, config.full_table_name, &[pk, tracking])
        }
        (Some(key), None) | (None, Some(key)) => {
            message_id(config.source, config.full_table_name, &[key])
        }
        (None, None) => message_id(config.source, config.full_table_name, &[]),
    };
    ProcessedRow {
        message: ProducedMessage {
            id: Some(id),
            headers: None,
            checksum: None,
            timestamp: Some(now),
            origin_timestamp: Some(now),
            payload,
        },
        tracking_value,
        row_pk,
    }
}

/// Deterministic message id so a row replayed after a restart keeps the same id
/// and downstream can dedup it. The random branch is unreachable for a
/// contract-compliant tracking column - it only avoids a panic if a row yields no
/// usable key, at the cost of that one row not being idempotent on replay.
fn message_id(source: &SourceIdentity, table: &str, key: &[&str]) -> u128 {
    if key.is_empty() {
        warn!(
            "Row in table '{table}' has no primary-key or tracking value; \
             using a random message id (replays will not be idempotent)"
        );
        return Uuid::new_v4().as_u128();
    }
    // Length-prefixed because a text key can contain any separator byte.
    let parts = [source.server_uuid.as_str(), source.database.as_str(), table];
    let capacity = parts
        .iter()
        .chain(key)
        .map(|part| size_of::<u64>() + part.len())
        .sum();
    let mut name = Vec::with_capacity(capacity);
    for part in parts.iter().chain(key) {
        name.extend_from_slice(&(part.len() as u64).to_be_bytes());
        name.extend_from_slice(part.as_bytes());
    }
    Uuid::new_v5(&MESSAGE_ID_NAMESPACE, &name).as_u128()
}

fn to_snake_case(input: &str) -> String {
    let mut result = String::new();
    let mut prev_was_uppercase = false;
    for (i, ch) in input.chars().enumerate() {
        if ch.is_uppercase() {
            if i > 0 && !prev_was_uppercase {
                result.push('_');
            }
            if let Some(lc) = ch.to_lowercase().next() {
                result.push(lc);
            } else {
                result.push(ch);
            }
            prev_was_uppercase = true;
        } else {
            result.push(ch);
            prev_was_uppercase = false;
        }
    }
    result
}

/// After a failover the same address can reach another server, where the offsets and
/// pending cleanup would skip or delete unread rows.
async fn verify_connection_identity(
    connection: &mut MySqlConnection,
    expected: &OnceLock<SourceIdentity>,
) -> Result<(), sqlx::Error> {
    let (server_uuid, database): (String, Option<String>) =
        sqlx::query_as("SELECT @@server_uuid, DATABASE()")
            .fetch_one(connection)
            .await?;
    ensure_same_source(
        expected,
        &SourceIdentity {
            server_uuid,
            database: database.unwrap_or_default(),
        },
    )
}

/// The first connection sets the identity that every later one has to match.
fn ensure_same_source(
    expected: &OnceLock<SourceIdentity>,
    current: &SourceIdentity,
) -> Result<(), sqlx::Error> {
    let expected = expected.get_or_init(|| current.clone());
    if expected == current {
        return Ok(());
    }
    Err(sqlx::Error::Configuration(
        format!("the connector reads from {expected} but connection_string now reaches {current}")
            .into(),
    ))
}

/// With `lower_case_table_names` 1 or 2, `Users` and `users` are one table.
async fn table_names_ignore_case(pool: &Pool<MySql>) -> Result<bool, sqlx::Error> {
    let ignore_case: i64 = sqlx::query_scalar("SELECT @@lower_case_table_names <> 0")
        .fetch_one(pool)
        .await?;
    Ok(ignore_case != 0)
}

/// Two entries for one table read the same rows, so each would be published twice.
fn ensure_tables_unique(
    tables: &[String],
    default_database: &str,
    ignore_case: bool,
) -> Result<(), Error> {
    let mut seen = HashMap::with_capacity(tables.len());
    for table in tables {
        let target = resolve_table(table, default_database, ignore_case);
        if let Some(first) = seen.insert(target, table) {
            return Err(Error::InitError(format!(
                "tables lists the same table twice, as '{first}' and '{table}'; every row would \
                 be published twice, so remove one"
            )));
        }
    }
    Ok(())
}

fn redact_connection_string(conn_str: &str) -> String {
    if let Some(scheme_end) = conn_str.find("://") {
        let scheme = &conn_str[..scheme_end + 3];
        let rest = &conn_str[scheme_end + 3..];
        let preview: String = rest.chars().take(3).collect();
        return format!("{scheme}{preview}***");
    }
    let preview: String = conn_str.chars().take(3).collect();
    format!("{preview}***")
}

/// The database and table an entry of `tables` names, equal for `users` and `shop.users`
/// when `shop` is the default database.
fn resolve_table(table: &str, default_database: &str, ignore_case: bool) -> TableKey {
    let (database, name) = table.split_once('.').unwrap_or((default_database, table));
    table_key(database, name, ignore_case)
}

/// The key of `tracking_offsets`, also read where `self` is borrowed.
fn offset_key(table: &str, default_database: &str, ignore_case: bool) -> String {
    let (database, name) = resolve_table(table, default_database, ignore_case);
    format!("{database}.{name}")
}

fn table_key(database: &str, name: &str, ignore_case: bool) -> TableKey {
    if ignore_case {
        (database.to_lowercase(), name.to_lowercase())
    } else {
        (database.to_string(), name.to_string())
    }
}

/// `table` qualified with the default database, spelled as configured, which is how
/// the other schema lookups bind it too.
fn qualified_table(table: &str, default_database: &str) -> (String, String) {
    let (database, name) = table.split_once('.').unwrap_or((default_database, table));
    (database.to_string(), name.to_string())
}

/// The foreign keys a cleanup of `roots` can set off, with every rule, so a restrictive
/// key is seen too. Asked one level at a time from the tables whose rows a key deletes
/// or changes, so the cleanup's locks are not held over the keys of every database.
async fn fetch_reachable_foreign_keys(
    connection: &mut MySqlConnection,
    roots: Vec<(String, String)>,
    ignore_case: bool,
) -> Result<Vec<ForeignKey>, sqlx::Error> {
    let mut visited: HashSet<TableKey> = roots
        .iter()
        .map(|(database, name)| table_key(database, name, ignore_case))
        .collect();
    let mut parents = roots;
    // One row per column of the key, grouped by constraint, whose name is unique within
    // its database. A parent is asked once, so a key never spans two rounds.
    let mut foreign_keys: HashMap<(String, String), ForeignKey> = HashMap::new();
    while !parents.is_empty() {
        let placeholders = vec!["(?, ?)"; parents.len()].join(", ");
        let query = format!(
            "SELECT rc.constraint_schema, rc.constraint_name, rc.table_name, \
                    rc.unique_constraint_schema, rc.referenced_table_name, \
                    CAST(rc.delete_rule AS CHAR), CAST(rc.update_rule AS CHAR), \
                    kcu.referenced_column_name, kcu.column_name \
             FROM information_schema.referential_constraints rc \
             JOIN information_schema.key_column_usage kcu \
               ON kcu.constraint_schema = rc.constraint_schema \
              AND kcu.table_name = rc.table_name \
              AND kcu.constraint_name = rc.constraint_name \
              AND kcu.referenced_table_name IS NOT NULL \
             WHERE (rc.unique_constraint_schema, rc.referenced_table_name) IN ({placeholders})"
        );
        let mut statement = sqlx::query(AssertSqlSafe(query)).persistent(false);
        for (database, name) in &parents {
            statement = statement.bind(database.as_str()).bind(name.as_str());
        }
        let rows = statement.fetch_all(&mut *connection).await?;
        let mut children = Vec::new();
        for row in &rows {
            let child_database: String = row.try_get(0)?;
            let name: String = row.try_get(1)?;
            let child: String = row.try_get(2)?;
            let parent_database: String = row.try_get(3)?;
            let parent: String = row.try_get(4)?;
            let on_delete = ReferentialAction::from(row.try_get::<String, _>(5)?.as_str());
            let on_update = ReferentialAction::from(row.try_get::<String, _>(6)?.as_str());
            let parent_column: String = row.try_get(7)?;
            let child_column: String = row.try_get(8)?;
            // Only a key that deletes or changes the child's rows reaches further.
            let reaches_child = on_delete != ReferentialAction::Restrict
                || on_update != ReferentialAction::Restrict;
            if reaches_child && visited.insert(table_key(&child_database, &child, ignore_case)) {
                children.push((child_database.clone(), child.clone()));
            }
            foreign_keys
                .entry((child_database.clone(), name))
                .or_insert_with(|| ForeignKey {
                    parent: table_key(&parent_database, &parent, ignore_case),
                    child: table_key(&child_database, &child, ignore_case),
                    columns: Vec::new(),
                    on_delete,
                    on_update,
                })
                .columns
                .push((parent_column.to_lowercase(), child_column.to_lowercase()));
        }
        parents = children;
    }
    Ok(foreign_keys.into_values().collect())
}

/// What a delete does to a configured table.
#[derive(Debug, PartialEq, Eq)]
enum DeleteHazard<'a> {
    /// A cascade deletes or changes its rows.
    Changes(&'a str),
    /// A restrictive key from it fails the delete while it holds an unread child row.
    BlockedBy(&'a str),
}

/// The first configured table that a delete from `table` deletes from, changes or is
/// blocked by, also through tables that are not configured.
fn table_affected_by_delete<'a>(
    table: &TableKey,
    configured: &HashMap<TableKey, &'a String>,
    foreign_keys: &[ForeignKey],
) -> Option<DeleteHazard<'a>> {
    let mut visited = HashSet::from([table]);
    // Tables whose rows the delete removes, so their restrictive keys apply.
    let mut parents = vec![table];
    // SET NULL keeps the child row but changes its key columns, which fires the
    // `ON UPDATE` rules of the keys that reference them.
    let mut nulled = Vec::new();
    while let Some(parent) = parents.pop() {
        for foreign_key in foreign_keys.iter().filter(|key| key.parent == *parent) {
            let configured_child = configured
                .get(&foreign_key.child)
                .map(|child| child.as_str());
            match foreign_key.on_delete {
                ReferentialAction::Restrict => {
                    if let Some(child) = configured_child {
                        return Some(DeleteHazard::BlockedBy(child));
                    }
                }
                ReferentialAction::Cascade => {
                    if let Some(child) = configured_child {
                        return Some(DeleteHazard::Changes(child));
                    }
                    if visited.insert(&foreign_key.child) {
                        parents.push(&foreign_key.child);
                    }
                }
                ReferentialAction::SetNull => {
                    if let Some(child) = configured_child {
                        return Some(DeleteHazard::Changes(child));
                    }
                    nulled.extend(
                        foreign_key
                            .columns
                            .iter()
                            .map(|(_, child_column)| (&foreign_key.child, child_column.as_str())),
                    );
                }
            }
        }
    }
    table_affected_by_update(nulled, configured, foreign_keys).map(DeleteHazard::Changes)
}

/// The first configured table whose rows change when `column` of `table` is set, also
/// through tables that are not configured.
fn table_affected_by_mark<'a>(
    table: &TableKey,
    column: &str,
    configured: &HashMap<TableKey, &'a String>,
    foreign_keys: &[ForeignKey],
) -> Option<&'a str> {
    let column = column.to_lowercase();
    table_affected_by_update(vec![(table, column.as_str())], configured, foreign_keys)
}

/// The first configured table whose rows change when the `changed` lowercase columns
/// change, also through tables that are not configured. An update fires only the
/// foreign keys that reference a changed column, so the walk follows columns rather
/// than tables.
fn table_affected_by_update<'a, 'k>(
    mut changed: Vec<(&'k TableKey, &'k str)>,
    configured: &HashMap<TableKey, &'a String>,
    foreign_keys: &'k [ForeignKey],
) -> Option<&'a str> {
    let mut visited: HashSet<(&TableKey, &str)> = changed.iter().copied().collect();
    while let Some((parent, parent_column)) = changed.pop() {
        for foreign_key in foreign_keys.iter().filter(|key| {
            key.parent == *parent
                && key.on_update != ReferentialAction::Restrict
                && key
                    .columns
                    .iter()
                    .any(|(referenced, _)| referenced == parent_column)
        }) {
            if let Some(affected) = configured.get(&foreign_key.child) {
                return Some(affected.as_str());
            }
            // SET NULL clears every column of the key, CASCADE only the changed one.
            let child_columns = foreign_key.columns.iter().filter(|(referenced, _)| {
                foreign_key.on_update == ReferentialAction::SetNull || referenced == parent_column
            });
            for (_, child_column) in child_columns {
                if visited.insert((&foreign_key.child, child_column)) {
                    changed.push((&foreign_key.child, child_column));
                }
            }
        }
    }
    None
}

/// Whether a table `information_schema` does not show was dropped. It also hides a
/// table the user lost access to, and only a read of the table itself tells the two
/// apart: MySQL answers 1146 for a missing table, 1049 once its whole database is gone,
/// but 1142 for one it may not show, also when its database is gone.
async fn is_dropped(pool: &Pool<MySql>, table: &str) -> Result<bool, Error> {
    let query = format!(
        "SELECT 1 FROM {} LIMIT 0",
        quote_qualified_identifier(table)?
    );
    let Err(error) = sqlx::query(AssertSqlSafe(query)).execute(pool).await else {
        return Ok(false);
    };
    let number = error
        .as_database_error()
        .and_then(|db_err| db_err.try_downcast_ref::<MySqlDatabaseError>())
        .map(MySqlDatabaseError::number);
    if matches!(number, Some(ER_NO_SUCH_TABLE | ER_BAD_DB_ERROR)) {
        return Ok(true);
    }
    Err(Error::InitError(format!(
        "cleanup of delivered rows in table '{table}' is pending but the table cannot be read \
         ({error}); grant access to it again, or remove this connector's state to drop the \
         cleanup"
    )))
}

async fn table_exists(
    pool: &Pool<MySql>,
    schema: &str,
    table_name: &str,
) -> Result<bool, sqlx::Error> {
    let row = sqlx::query(
        "SELECT 1 FROM information_schema.tables \
         WHERE table_schema = IF(? = '', DATABASE(), ?) \
           AND table_name = ?",
    )
    .bind(schema)
    .bind(schema)
    .bind(table_name)
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

async fn column_exists(
    pool: &Pool<MySql>,
    schema: &str,
    table_name: &str,
    column: &str,
) -> Result<bool, sqlx::Error> {
    let row = sqlx::query(
        "SELECT 1 FROM information_schema.columns \
         WHERE table_schema = IF(? = '', DATABASE(), ?) \
           AND table_name = ? AND column_name = ?",
    )
    .bind(schema)
    .bind(schema)
    .bind(table_name)
    .bind(column)
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

/// Whether `key_column` alone backs a unique index on `table`. A composite unique
/// index does not count: it lets the column repeat on its own.
async fn cleanup_key_check(
    pool: &Pool<MySql>,
    table: &str,
    key_column: &str,
    tracking_column: &str,
) -> Result<CleanupKeyCheck, sqlx::Error> {
    let (schema, table_name) = table.split_once('.').unwrap_or(("", table));
    // COUNT(*) comes back as BIGINT, so both columns decode as i64. Read by position:
    // information_schema column names come back uppercased.
    let row = sqlx::query(
        "SELECT \
           (SELECT COUNT(*) FROM information_schema.tables \
            WHERE table_schema = IF(? = '', DATABASE(), ?) AND table_name = ?), \
           (SELECT COUNT(*) FROM ( \
              SELECT index_name FROM information_schema.statistics \
              WHERE table_schema = IF(? = '', DATABASE(), ?) AND table_name = ? \
                AND non_unique = 0 \
              GROUP BY index_name \
              HAVING COUNT(*) = 1 AND MAX(column_name) = ? \
            ) AS single_column_unique), \
           (SELECT COUNT(*) FROM information_schema.columns \
            WHERE table_schema = IF(? = '', DATABASE(), ?) AND table_name = ? \
              AND column_name = ?)",
    )
    .bind(schema)
    .bind(schema)
    .bind(table_name)
    .bind(schema)
    .bind(schema)
    .bind(table_name)
    .bind(key_column)
    .bind(schema)
    .bind(schema)
    .bind(table_name)
    .bind(tracking_column)
    .fetch_one(pool)
    .await?;
    let tables: i64 = row.try_get(0)?;
    let unique_indexes: i64 = row.try_get(1)?;
    let tracking_columns: i64 = row.try_get(2)?;
    Ok(match (tables, unique_indexes, tracking_columns) {
        (0, _, _) => CleanupKeyCheck::TableMissing,
        (_, 0, _) => CleanupKeyCheck::NotUnique,
        (_, _, 0) => CleanupKeyCheck::TrackingColumnMissing,
        _ => CleanupKeyCheck::Unique,
    })
}

/// Why a cleanup must be rolled back because its tracking column changed between number
/// and text since the bound was saved, or `None` when it did not. A text column compared
/// with a number is converted to a double, which rounds distinct values above 2^53
/// together, so `<=` can cover an unread row. Read after the statement: its metadata
/// lock keeps an `ALTER` of the column out until the commit, so this is the type the
/// statement compared under.
async fn changed_bound_reason(
    connection: &mut MySqlConnection,
    operation: &PendingOperation,
    bound: &TrackingBound,
    default_database: &str,
) -> Result<Option<String>, sqlx::Error> {
    if bound.kind == OffsetKind::Unknown {
        return Ok(None);
    }
    let (database, name) = qualified_table(&operation.table, default_database);
    let row = sqlx::query(
        "SELECT data_type FROM information_schema.columns \
         WHERE table_schema = ? AND table_name = ? AND column_name = ?",
    )
    .bind(&database)
    .bind(&name)
    .bind(&bound.column)
    .fetch_optional(&mut *connection)
    .await?;
    // Unreachable while the statement's lock is held, but a type that cannot be read
    // cannot be trusted either.
    let Some(row) = row else {
        return Ok(Some(format!(
            "tracking_column '{}' on table '{}' could not be read while cleanup of {} \
             delivered row(s) is pending, so the cleanup was rolled back",
            bound.column,
            operation.table,
            operation.ids.len()
        )));
    };
    let data_type: String = row.try_get(0)?;
    let current = offset_kind_for_data_type(&data_type);
    if current == bound.kind {
        return Ok(None);
    }
    Ok(Some(format!(
        "tracking_column '{}' on table '{}' changed from {:?} to {:?} order while cleanup of \
         {} delivered row(s) is pending, so the cleanup was rolled back; restore its type, or \
         remove this connector's state to re-read from initial_offset",
        bound.column,
        operation.table,
        bound.kind,
        current,
        operation.ids.len()
    )))
}

/// Why a mark/delete must be rolled back because its key is no longer unique, or `None`
/// when it stayed within the rows it was given. sqlx connects with `CLIENT_FOUND_ROWS`, so an
/// `UPDATE` reports rows matched rather than changed and an already-marked repeat still
/// counts. Fewer rows than ids is a normal replay.
fn cleanup_overreach(operation: &PendingOperation, rows_affected: u64) -> Option<String> {
    (rows_affected > operation.ids.len() as u64).then(|| {
        format!(
            "mark/delete by primary_key_column '{}' on table '{}' hit {rows_affected} row(s) \
             for {} key(s) and was rolled back: the key is no longer unique, restore its \
             unique index",
            operation.target.key_column,
            operation.table,
            operation.ids.len()
        )
    })
}

fn not_unique_key_message(table: &str, key_column: &str) -> String {
    format!(
        "primary_key_column '{key_column}' on table '{table}' is not backed by a single-column \
         PRIMARY KEY or UNIQUE index, so marking or deleting by it can hit rows that were never \
         read; set primary_key_column to a unique column (it defaults to tracking_column)"
    )
}

fn missing_bound_column_message(table: &str, tracking_column: &str) -> String {
    format!(
        "tracking_column '{tracking_column}' is not a column of table '{table}', but \
         delete_after_read and processed_column bound the rows they touch by it; track a \
         column of the table, or drop the computed tracking column"
    )
}

fn validate_tables(tables: &[String]) -> Result<(), Error> {
    if tables.is_empty() {
        return Err(Error::InvalidConfigValue(
            "tables must not be empty, list the table even when custom_query hardcodes it"
                .to_string(),
        ));
    }
    tables
        .iter()
        .try_for_each(|table| validate_table_name(table))
}

/// A name that can never exist would leave the table waiting to be created forever.
fn validate_table_name(table: &str) -> Result<(), Error> {
    if table.split('.').count() > 2 || quote_qualified_identifier(table).is_err() {
        return Err(Error::InvalidConfigValue(format!(
            "tables entry '{table}' must be `table` or `database.table`, with no empty part or \
             NUL byte"
        )));
    }
    Ok(())
}

fn quote_identifier(name: &str) -> Result<String, Error> {
    if name.is_empty() {
        return Err(Error::InvalidConfigValue(
            "identifier must not be empty".to_string(),
        ));
    }
    if name.contains('\0') {
        return Err(Error::InvalidConfigValue(format!(
            "identifier '{name}' contains NUL byte"
        )));
    }
    let escaped = name.replace('`', "``");
    Ok(format!("`{escaped}`"))
}

fn quote_qualified_identifier(name: &str) -> Result<String, Error> {
    if !name.contains('.') {
        return quote_identifier(name);
    }
    let parts: Result<Vec<_>, _> = name.split('.').map(quote_identifier).collect();
    Ok(parts?.join("."))
}

/// Renders the cursor as a SQL literal, quoted by the column's kind rather than by the
/// value's text: MySQL compares a string column against a bare numeric literal as
/// doubles, so `code > 42` on a `VARCHAR` filters numerically while `ORDER BY code`
/// sorts by collation, and every row below the numeric high-water mark is stranded. The
/// implicit cast also costs the column's index.
fn format_offset_value(value: &str, kind: OffsetKind) -> String {
    let bare = kind != OffsetKind::Lexical
        && (value.parse::<i64>().is_ok() || value.parse::<f64>().is_ok_and(f64::is_finite));
    if bare {
        value.to_string()
    } else {
        // NUL is escaped, not dropped: a shortened literal is a smaller literal, so
        // MySQL would return the row the cursor already passed and the guard would
        // read that as a regression. Ordered after the backslash pass so the escape
        // this one writes is not doubled.
        let escaped = value
            .replace('\\', "\\\\")
            .replace('\'', "''")
            .replace('\0', "\\0");
        format!("'{escaped}'")
    }
}

fn substitute_query_tokens(query: &str, replacements: &[(&str, &str)]) -> String {
    let mut result = String::with_capacity(query.len());
    let mut remaining = query;

    loop {
        let mut next_replacement: Option<(usize, &str, &str)> = None;
        for &(token, replacement) in replacements {
            let Some(index) = remaining.find(token) else {
                continue;
            };
            let is_earlier = match next_replacement {
                Some((next_index, next_token, _)) => {
                    index < next_index || (index == next_index && token.len() > next_token.len())
                }
                None => true,
            };
            if is_earlier {
                next_replacement = Some((index, token, replacement));
            }
        }

        let Some((index, token, replacement)) = next_replacement else {
            result.push_str(remaining);
            return result;
        };
        result.push_str(&remaining[..index]);
        result.push_str(replacement);
        remaining = &remaining[index + token.len()..];
    }
}

/// Whether a query built with `applied` filtered on a different literal than one
/// built with `observed` would have. The kind reaches the SQL only through
/// `format_offset_value` and the `ORDER BY` does not depend on it, so equal literals
/// mean the two queries are the same query and a batch fetched under the stale kind
/// is still the right batch.
fn offset_literal_diverged(offset: &str, applied: OffsetKind, observed: OffsetKind) -> bool {
    format_offset_value(offset, applied) != format_offset_value(offset, observed)
}

/// Compares two offsets as numbers, mirroring the numeric/string split in
/// `format_offset_value`. `None` when either side is not numeric. Integers are
/// tried before floats so large `BIGINT` values keep full precision, and unsigned
/// values above `i64::MAX` are handled before falling back to `f64`.
fn compare_offsets_numeric(left: &str, right: &str) -> Option<CmpOrdering> {
    if let (Ok(left), Ok(right)) = (left.parse::<i64>(), right.parse::<i64>()) {
        return Some(left.cmp(&right));
    }
    if let (Ok(left), Ok(right)) = (left.parse::<u64>(), right.parse::<u64>()) {
        return Some(left.cmp(&right));
    }
    // Not f64: it rounds a DECIMAL beyond 2^53, so a decrease could read as equal.
    match (BigDecimal::from_str(left), BigDecimal::from_str(right)) {
        (Ok(left), Ok(right)) => Some(left.cmp(&right)),
        _ => None,
    }
}

/// Whether the cursor would move backwards. Numeric offsets compare numerically,
/// since a lexical compare reports "9" > "10" and would reject every correctly
/// ordered integer batch.
///
/// String offsets are reported as decreasing only when a case-sensitive and a
/// case-insensitive comparison agree, because the server-side collation is not
/// known here: `utf8mb4_0900_ai_ci` (the MySQL 8 default) orders 'a' before 'B'
/// while `utf8mb4_bin` orders 'B' first. Firing on that disagreement would disable
/// a table whose rows are correctly ordered, so ambiguous pairs are allowed
/// through. Erring toward a missed violation is the safe direction: a false
/// positive would stop a healthy table.
fn offset_decreased(previous: &str, next: &str, kind: OffsetKind) -> bool {
    match kind {
        OffsetKind::Numeric => {
            compare_offsets_numeric(previous, next) == Some(CmpOrdering::Greater)
        }
        OffsetKind::Lexical => lexically_decreased(previous, next),
        // Both readings must agree before a table whose column type is unresolved is
        // disabled. ("100", "99") is a real decrease numerically and an increase
        // lexically, so it passes: a missed violation is recoverable, a table
        // disabled in error is not.
        OffsetKind::Unknown => {
            compare_offsets_numeric(previous, next)
                .is_none_or(|ordering| ordering == CmpOrdering::Greater)
                && lexically_decreased(previous, next)
        }
    }
}

/// Reports only a decrease every collation `is_verifiable_collation` accepts agrees
/// on, since a wrong report disables a correctly ordered table. They disagree on case
/// (`0900_ai_ci` puts 'a' before 'B', `_bin` after), on non-ASCII ('é' before 'f'
/// under `0900_ai_ci`, not in bytes) and on punctuation (`_` before digits under
/// `0900_ai_ci`, after in bytes).
fn lexically_decreased(previous: &str, next: &str) -> bool {
    if !previous.is_ascii() || !next.is_ascii() {
        return false;
    }
    let first_difference = previous
        .bytes()
        .zip(next.bytes())
        .find(|(left, right)| !left.eq_ignore_ascii_case(right));
    if let Some((left, right)) = first_difference
        && !(left.is_ascii_alphanumeric() && right.is_ascii_alphanumeric())
    {
        return false;
    }
    let case_sensitive = previous.cmp(next);
    let case_insensitive = previous
        .bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .cmp(next.bytes().map(|byte| byte.to_ascii_lowercase()));
    case_sensitive == CmpOrdering::Greater && case_insensitive == CmpOrdering::Greater
}

fn is_transient_error(e: &sqlx::Error) -> bool {
    if matches!(e, sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut) {
        return true;
    }
    // MySQL surfaces a numeric error code (e.g. 1213) and a SQLSTATE (e.g. "40001").
    // `DatabaseError::code()` returns the SQLSTATE, so matching it against MySQL error
    // numbers never fires. Downcast to the driver error and compare `number()` instead.
    e.as_database_error()
        .and_then(|db_err| db_err.try_downcast_ref::<MySqlDatabaseError>())
        .is_some_and(|mysql_err| {
            matches!(
                mysql_err.number(),
                // concurrency
                1213 | 1205 |
                // server unavailability
                1053 | 1152 | 1080 |
                // connection/network
                1158 | 1159 | 1160 | 1161 |
                // resource exhaustion
                1040 | 1041
            )
        })
}

async fn with_retry<T, F, Fut>(operation: F, max_retries: u32, delay: Duration) -> Result<T, Error>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
{
    // Counted as total attempts, like postgres_source, so zero still runs it once.
    let max_attempts = max_retries.max(1);
    let mut attempts = 0;
    loop {
        match operation().await {
            Ok(result) => return Ok(result),
            Err(e) => {
                attempts += 1;
                let transient = is_transient_error(&e);
                if attempts >= max_attempts || !transient {
                    error!("Database operation failed after {attempts} attempts: {e}");
                    return Err(if transient {
                        // exhausted retries on a connectivity/availability failure
                        Error::Connection(format!("after {attempts} attempts: {e}"))
                    } else {
                        // DB rejected the operation itself (syntax, missing table, ...)
                        Error::Storage(e.to_string())
                    });
                }
                warn!(
                    "Transient database error (attempt {attempts}/{max_attempts}): {e}. Retrying in {delay:?}..."
                );
                tokio::time::sleep(delay.saturating_mul(attempts)).await;
            }
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "Tests seed the source's maps and ignore the replaced values"
)]
mod tests {
    use super::*;

    // Baseline polling config; individual tests override only the fields they exercise.
    fn test_config() -> MySqlSourceConfig {
        MySqlSourceConfig {
            connection_string: SecretString::from("mysql://localhost/db"),
            tables: vec!["users".to_string()],
            poll_interval: Some("5s".to_string()),
            batch_size: Some(500),
            tracking_column: Some("id".to_string()),
            initial_offset: None,
            max_connections: None,
            custom_query: None,
            snake_case_columns: None,
            include_metadata: None,
            delete_after_read: None,
            processed_column: None,
            primary_key_column: None,
            payload_column: None,
            payload_format: None,
            verbose_logging: None,
            max_retries: None,
            retry_delay: None,
        }
    }

    #[test]
    fn given_persisted_state_should_restore_tracking_offsets() {
        // A connector restarted with prior state must resume from the saved
        // per-table offsets and processed-row count, not re-poll from scratch.
        let state = State {
            tracking_column: "id".to_string(),
            tracking_offsets: HashMap::from([
                ("users".to_string(), "100".to_string()),
                ("orders".to_string(), "2024-01-15T10:30:00Z".to_string()),
            ]),
            processed_rows: 500,
            pending_operations: Vec::new(),
            source_identity: None,
        };
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");

        let source = MySqlSource::new(1, test_config(), Some(connector_state));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let restored = source.state.lock().await;
            assert_eq!(
                restored.tracking_offsets.get("users"),
                Some(&"100".to_string())
            );
            assert_eq!(
                restored.tracking_offsets.get("orders"),
                Some(&"2024-01-15T10:30:00Z".to_string())
            );
            assert_eq!(restored.processed_rows, 500);
        });
    }

    #[test]
    fn given_no_state_should_start_fresh() {
        // First-ever run (no persisted state) starts with empty offsets so the
        // first poll picks up everything from the initial_offset / table start.
        let source = MySqlSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let state = source.state.lock().await;
            assert!(state.tracking_offsets.is_empty());
            assert_eq!(state.processed_rows, 0);
        });
    }

    #[test]
    fn given_invalid_state_should_fail_open() {
        // A fresh start would drop the saved cleanup and re-read or skip rows.
        let invalid_state = ConnectorState(b"not valid msgpack".to_vec());
        let mut source = MySqlSource::new(1, test_config(), Some(invalid_state));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());

        assert!(
            matches!(result, Err(Error::InitError(ref message)) if message.contains("cannot be decoded")),
            "expected an InitError about the saved state, got {result:?}"
        );
    }

    #[test]
    fn state_should_be_serializable_and_deserializable() {
        // The full State (offsets + count) must survive a MessagePack
        // round-trip unchanged, since that is what gets persisted.
        let original = State {
            tracking_column: "id".to_string(),
            tracking_offsets: HashMap::from([("table1".to_string(), "42".to_string())]),
            processed_rows: 1000,
            pending_operations: Vec::new(),
            source_identity: None,
        };

        let connector_state =
            ConnectorState::serialize(&original, "test", 1).expect("Failed to serialize state");
        let deserialized: State = connector_state
            .deserialize("test", 1)
            .expect("Failed to deserialize state");

        assert_eq!(original.tracking_offsets, deserialized.tracking_offsets);
        assert_eq!(original.processed_rows, deserialized.processed_rows);
    }

    fn delete_operation(table: &str, ids: Vec<PkValue>) -> PendingOperation {
        PendingOperation {
            table: table.to_string(),
            ids,
            target: CleanupTarget {
                key_column: "id".to_string(),
                action: CleanupAction::Delete,
            },
            tracking_bound: None,
        }
    }

    fn candidate_state(offset: &str, operations: Vec<PendingOperation>) -> State {
        State {
            tracking_column: "id".to_string(),
            tracking_offsets: HashMap::from([("users".to_string(), offset.to_string())]),
            processed_rows: 10,
            pending_operations: operations,
            source_identity: None,
        }
    }

    fn source_with_pending(config: MySqlSourceConfig, pending: PendingBatch) -> MySqlSource {
        let source = MySqlSource::new(1, config, None);
        *source.pending_batch.try_lock().unwrap() = Some(pending);
        source
    }

    #[test]
    fn given_pending_operations_should_survive_state_round_trip() {
        let original = candidate_state(
            "42",
            vec![delete_operation(
                "users",
                vec![
                    PkValue::Text("41".to_string()),
                    PkValue::Bytes(vec![0, 1, 255]),
                ],
            )],
        );

        let connector_state =
            ConnectorState::serialize(&original, "test", 1).expect("Failed to serialize state");
        let restored: State = connector_state
            .deserialize("test", 1)
            .expect("Failed to deserialize state");

        assert_eq!(restored.pending_operations, original.pending_operations);
    }

    #[test]
    fn given_restored_pending_operations_should_resume_as_delivered_cleanup() {
        let state = candidate_state(
            "42",
            vec![delete_operation(
                "users",
                vec![PkValue::Text("42".to_string())],
            )],
        );
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");

        let source = MySqlSource::new(1, test_config(), Some(connector_state));

        let pending = source.pending_batch.try_lock().unwrap().clone();
        let pending = pending.expect("restored operations should be pending");
        assert!(pending.acknowledged);
        assert!(!pending.retiring);
        assert_eq!(pending.state.pending_operations, state.pending_operations);
    }

    #[test]
    fn given_cleanup_within_its_keys_should_not_report_overreach() {
        let operation = delete_operation(
            "users",
            vec![
                PkValue::Text("1".to_string()),
                PkValue::Text("2".to_string()),
            ],
        );

        assert_eq!(cleanup_overreach(&operation, 2), None);
        assert_eq!(cleanup_overreach(&operation, 0), None);
    }

    #[test]
    fn given_cleanup_hitting_more_rows_than_keys_should_report_overreach() {
        let operation = delete_operation("users", vec![PkValue::Text("1".to_string())]);

        let reason = cleanup_overreach(&operation, 2).expect("overreach should be reported");

        assert!(reason.contains("'users'"));
        assert!(reason.contains("hit 2 row(s) for 1 key(s)"));
    }

    fn failing_operations(tables: &[&str]) -> Vec<PendingOperation> {
        tables
            .iter()
            .map(|table| delete_operation(table, vec![PkValue::Text("1".to_string())]))
            .collect()
    }

    fn ack_deadline() -> Instant {
        Instant::now() + ACK_BATCH_TIMEOUT
    }

    #[tokio::test]
    async fn given_one_ack_failing_on_every_table_should_count_one_failure_and_keep_running() {
        let source = MySqlSource::new(1, test_config(), None);
        let tables = ["orders", "users", "payments", "invoices"];

        let failed = source
            .apply_pending_operations(failing_operations(&tables), ack_deadline())
            .await
            .expect("one failed Ack should not stop the connector");

        assert_eq!(failed.len(), tables.len());
        assert_eq!(
            source.consecutive_cleanup_failures.load(Ordering::Relaxed),
            1
        );
    }

    #[tokio::test]
    async fn given_consecutive_failed_acks_should_stop_at_the_limit() {
        let source = MySqlSource::new(1, test_config(), None);
        let tables = ["orders", "users"];

        for _ in 1..MAX_CONSECUTIVE_CLEANUP_FAILURES {
            source
                .apply_pending_operations(failing_operations(&tables), ack_deadline())
                .await
                .expect("failed Acks below the limit should be retried");
        }
        let result = source
            .apply_pending_operations(failing_operations(&tables), ack_deadline())
            .await;

        assert!(
            matches!(result, Err(Error::Connection(_))),
            "got {result:?}"
        );
    }

    #[tokio::test]
    async fn given_an_ack_with_nothing_left_behind_should_reset_the_failure_count() {
        let source = MySqlSource::new(1, test_config(), None);
        source
            .apply_pending_operations(failing_operations(&["users"]), ack_deadline())
            .await
            .expect("one failed Ack should not stop the connector");

        source
            .apply_pending_operations(Vec::new(), ack_deadline())
            .await
            .expect("a clean Ack should succeed");

        assert_eq!(
            source.consecutive_cleanup_failures.load(Ordering::Relaxed),
            0
        );
    }

    #[tokio::test]
    async fn given_recently_verified_cleanup_key_should_trust_it_without_querying() {
        let source = MySqlSource::new(1, test_config(), None);
        source
            .verified_cleanup_keys
            .lock()
            .await
            .insert("users".to_string(), Instant::now());

        let reason = source
            .unusable_cleanup_reason(&unreachable_pool(), "users", &delete_by_id())
            .await;

        assert!(matches!(reason, Ok(None)), "got {reason:?}");
    }

    #[tokio::test]
    async fn given_cleanup_key_verified_before_the_recheck_interval_should_query_again() {
        let source = MySqlSource::new(1, test_config(), None);
        let stale = Instant::now()
            .checked_sub(CLEANUP_KEY_RECHECK_INTERVAL + Duration::from_secs(1))
            .expect("clock should be past the recheck interval");
        source
            .verified_cleanup_keys
            .lock()
            .await
            .insert("users".to_string(), stale);

        let reason = source
            .unusable_cleanup_reason(&unreachable_pool(), "users", &delete_by_id())
            .await;

        assert!(
            matches!(reason, Err(Error::Connection(_))),
            "got {reason:?}"
        );
    }

    const QUEUE_QUERY: &str =
        "SELECT * FROM $table WHERE is_processed = FALSE ORDER BY id LIMIT $limit";

    fn queue_source() -> MySqlSource {
        let mut config = test_config();
        config.custom_query = Some(QUEUE_QUERY.to_string());
        config.processed_column = Some("is_processed".to_string());
        MySqlSource::new(1, config, None)
    }

    fn batch_up_to(table: &str, offset: &str) -> TableBatch {
        TableBatch {
            table: table.to_string(),
            messages: vec![ProducedMessage {
                id: Some(1),
                checksum: None,
                timestamp: None,
                origin_timestamp: None,
                headers: None,
                payload: Vec::new(),
            }],
            processed_ids: vec![PkValue::Text(offset.to_string())],
            max_offset: Some(offset.to_string()),
            full: false,
        }
    }

    #[tokio::test]
    async fn given_queue_query_when_staging_should_keep_the_cleanup_bound_but_no_offset() {
        let source = queue_source();
        source
            .verified_cleanup_keys
            .lock()
            .await
            .insert("users".to_string(), Instant::now());

        let polled = source
            .stage_batches(&unreachable_pool(), vec![batch_up_to("users", "2")])
            .await
            .expect("staging a verified table needs no query");

        let pending = polled.pending.expect("one row was staged");
        assert!(pending.state.tracking_offsets.is_empty());
        let bound = pending.state.pending_operations[0]
            .tracking_bound
            .as_ref()
            .expect("the cleanup keeps its bound");
        assert_eq!(bound.offset, "2");
    }

    #[test]
    fn given_queue_query_when_opening_should_drop_restored_offsets() {
        let mut operation = delete_operation("users", vec![PkValue::Text("2".to_string())]);
        operation.target = CleanupTarget {
            key_column: "id".to_string(),
            action: CleanupAction::MarkProcessed {
                column: "is_processed".to_string(),
            },
        };
        let saved = candidate_state("2", vec![operation]);
        let config = queue_source().config;
        let connector_state =
            ConnectorState::serialize(&saved, "test", 1).expect("Failed to serialize state");
        let mut source = MySqlSource::new(1, config, Some(connector_state));

        source.drop_offsets_unused_by_queue();

        assert!(source.state.get_mut().tracking_offsets.is_empty());
        let pending = source
            .pending_batch
            .get_mut()
            .as_ref()
            .expect("cleanup stays");
        assert!(pending.state.tracking_offsets.is_empty());
        assert_eq!(pending.state.pending_operations.len(), 1);
    }

    #[tokio::test]
    async fn given_dropped_offsets_when_the_save_fails_should_hand_the_state_over_again() {
        let saved = candidate_state("2", Vec::new());
        let connector_state =
            ConnectorState::serialize(&saved, "test", 1).expect("Failed to serialize state");
        let mut source = MySqlSource::new(1, queue_source().config, Some(connector_state));
        source.drop_offsets_unused_by_queue();

        for result in [SourceBatchResult::Nack, SourceBatchResult::Ack] {
            let polled = source.poll().await.expect("Failed to poll");
            assert!(polled.messages.is_empty());
            let state: State = polled
                .state
                .expect("the cleared offsets still have to be saved")
                .deserialize("test", 1)
                .expect("Failed to deserialize state");
            assert!(state.tracking_offsets.is_empty());
            source
                .on_batch_result(result)
                .await
                .expect("Failed to report the result");
        }

        assert!(source.pending_batch.lock().await.is_none());
    }

    #[test]
    fn given_offset_query_when_opening_should_keep_restored_offsets() {
        let saved = candidate_state("2", Vec::new());
        let connector_state =
            ConnectorState::serialize(&saved, "test", 1).expect("Failed to serialize state");
        let mut source = MySqlSource::new(1, test_config(), Some(connector_state));

        source.drop_offsets_unused_by_queue();

        assert_eq!(
            source.state.get_mut().tracking_offsets.get("users"),
            Some(&"2".to_string())
        );
    }

    fn delete_by_id() -> CleanupTarget {
        CleanupTarget {
            key_column: "id".to_string(),
            action: CleanupAction::Delete,
        }
    }

    /// A pool whose every query fails, so reaching it proves a check was not skipped.
    fn unreachable_pool() -> Pool<MySql> {
        MySqlPoolOptions::new()
            .acquire_timeout(Duration::from_millis(200))
            .connect_lazy("mysql://127.0.0.1:1/unreachable")
            .expect("lazy pool should build without connecting")
    }

    #[test]
    fn given_restored_operation_with_tracking_bound_should_keep_the_bound() {
        let mut operation = delete_operation("users", vec![PkValue::Text("42".to_string())]);
        operation.tracking_bound = Some(TrackingBound {
            column: "seq".to_string(),
            offset: "42".to_string(),
            kind: OffsetKind::Numeric,
        });
        let state = candidate_state("42", vec![operation]);
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");

        let source = MySqlSource::new(1, test_config(), Some(connector_state));

        let pending = source.pending_batch.try_lock().unwrap().clone();
        let pending = pending.expect("restored operations should be pending");
        assert_eq!(pending.state.pending_operations, state.pending_operations);
    }

    #[test]
    fn given_text_bound_when_building_cleanup_should_compare_as_text() {
        let mut bound = TrackingBound {
            column: "code".to_string(),
            offset: "100".to_string(),
            kind: OffsetKind::Lexical,
        };
        assert_eq!(bound.filter().unwrap(), "`code` <= '100'");

        bound.kind = OffsetKind::Numeric;
        assert_eq!(bound.filter().unwrap(), "`code` <= 100");
    }

    #[test]
    fn given_tracking_column_changed_when_opening_should_fail() {
        let mut source = source_with_saved_state(&candidate_state("100", Vec::new()));
        source.config.tracking_column = Some("seq".to_string());

        let error = source
            .validate_saved_tracking_column()
            .expect_err("an offset of one column must not filter another");

        assert!(
            matches!(error, Error::InitError(message) if message.contains("'id'") && message.contains("'seq'"))
        );
    }

    #[test]
    fn given_tracking_column_in_another_case_when_opening_should_accept() {
        let mut source = source_with_saved_state(&candidate_state("100", Vec::new()));
        source.config.tracking_column = Some("ID".to_string());

        assert!(source.validate_saved_tracking_column().is_ok());
    }

    #[test]
    fn given_fresh_source_when_opening_should_accept_its_tracking_column() {
        let mut config = test_config();
        config.tracking_column = Some("seq".to_string());

        let mut source = MySqlSource::new(1, config, None);

        assert!(source.validate_saved_tracking_column().is_ok());
    }

    fn source_with_pending_text_bound() -> MySqlSource {
        source_with_pending_bound(OffsetKind::Lexical)
    }

    fn source_with_pending_bound(kind: OffsetKind) -> MySqlSource {
        let mut operation = delete_operation("users", vec![PkValue::Text("7".to_string())]);
        operation.tracking_bound = Some(TrackingBound {
            column: "code".to_string(),
            offset: "100".to_string(),
            kind,
        });
        source_with_saved_state(&candidate_state("100", vec![operation]))
    }

    fn tracking_columns(kind: OffsetKind) -> HashMap<String, TrackingColumn> {
        HashMap::from([(
            "users".to_string(),
            TrackingColumn {
                kind,
                verifiable_collation: false,
            },
        )])
    }

    #[test]
    fn given_tracking_type_changed_while_cleanup_pending_should_fail_open() {
        let mut source = source_with_pending_text_bound();

        let error = source
            .validate_pending_bounds(&tracking_columns(OffsetKind::Numeric))
            .expect_err("a text bound must not be applied to a numeric column");

        assert!(
            matches!(error, Error::InitError(message) if message.contains("'code'") && message.contains("'users'"))
        );
    }

    #[test]
    fn given_tracking_type_unchanged_or_table_missing_should_accept_pending_cleanup() {
        let mut source = source_with_pending_text_bound();

        for kind in [OffsetKind::Lexical, OffsetKind::Unknown] {
            assert!(
                source
                    .validate_pending_bounds(&tracking_columns(kind))
                    .is_ok()
            );
        }
    }

    #[test]
    fn given_numeric_bound_on_a_text_column_should_fail_open() {
        // MySQL compares text with a number as doubles, which rounds long keys together.
        let mut source = source_with_pending_bound(OffsetKind::Numeric);
        source.config.custom_query = Some("SELECT * FROM $table".to_string());

        let error = source
            .validate_pending_bounds(&tracking_columns(OffsetKind::Lexical))
            .expect_err("a numeric bound must not be applied to a text column");

        assert!(
            matches!(error, Error::InitError(message) if message.contains("'code'") && message.contains("'users'"))
        );
    }

    #[test]
    fn given_cleanup_config_changed_while_operations_pending_should_fail_open() {
        let state = candidate_state(
            "42",
            vec![delete_operation(
                "users",
                vec![PkValue::Text("42".to_string())],
            )],
        );
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");
        let mut config = test_config();
        config.processed_column = Some("is_processed".to_string());

        let mut source = MySqlSource::new(1, config, Some(connector_state));

        let error = source
            .validate_pending_cleanup()
            .expect_err("a changed cleanup action must not run restored operations");
        assert!(
            matches!(error, Error::InitError(message) if message.contains("cleanup configuration changed"))
        );
    }

    #[test]
    fn given_unchanged_cleanup_config_with_operations_pending_should_pass_open() {
        let state = candidate_state(
            "42",
            vec![delete_operation(
                "users",
                vec![PkValue::Text("42".to_string())],
            )],
        );
        let connector_state =
            ConnectorState::serialize(&state, "test", 1).expect("Failed to serialize state");
        let mut config = test_config();
        config.delete_after_read = Some(true);

        let mut source = MySqlSource::new(1, config, Some(connector_state));

        assert!(source.validate_pending_cleanup().is_ok());
    }

    fn source_with_saved_cleanup(tables: &[&str], saved: &[&str]) -> MySqlSource {
        let operations = saved
            .iter()
            .map(|table| delete_operation(table, vec![PkValue::Text("42".to_string())]))
            .collect();
        let mut source = source_with_saved_state(&candidate_state("42", operations));
        source.config.tables = tables.iter().map(ToString::to_string).collect();
        source
    }

    fn pending_tables(source: &mut MySqlSource) -> Vec<String> {
        source
            .pending_batch
            .get_mut()
            .as_ref()
            .expect("cleanup should still be pending")
            .state
            .pending_operations
            .iter()
            .map(|operation| operation.table.clone())
            .collect()
    }

    #[test]
    fn given_pending_cleanup_of_a_table_no_longer_configured_should_fail_open() {
        let mut source = source_with_saved_cleanup(&["orders"], &["users"]);

        let error = source
            .settle_pending_tables(&HashSet::new(), "shop", false)
            .expect_err("cleanup must not run on a table that skips the startup checks");

        assert!(
            matches!(error, Error::InitError(message) if message.contains("'users'") && message.contains("add it back"))
        );
        assert_eq!(pending_tables(&mut source), ["users"]);
    }

    #[test]
    fn given_pending_cleanup_of_a_table_listed_under_another_spelling_should_use_that_spelling() {
        for (saved, configured, ignore_case) in [
            ("users", "users", false),
            ("users", "shop.users", false),
            ("shop.users", "users", false),
            ("users", "Users", true),
        ] {
            let mut source = source_with_saved_cleanup(&[configured], &[saved]);

            source
                .settle_pending_tables(&HashSet::new(), "shop", ignore_case)
                .expect("both names reach the same table");

            assert_eq!(pending_tables(&mut source), [configured]);
        }
    }

    #[test]
    fn given_pending_cleanup_of_a_dropped_table_should_keep_the_other_cleanup() {
        for configured in [&["orders"][..], &["users", "orders"][..]] {
            let mut source = source_with_saved_cleanup(configured, &["users", "orders"]);

            source
                .settle_pending_tables(&HashSet::from(["users".to_string()]), "shop", false)
                .expect("a dropped table has nothing left to clean up");

            assert_eq!(pending_tables(&mut source), ["orders"]);
            let pending = source.pending_batch.get_mut().as_ref().unwrap();
            assert!(pending.acknowledged);
            assert!(!pending.retiring);
        }
    }

    #[tokio::test]
    async fn given_only_cleanup_of_a_dropped_table_when_polled_should_save_state_without_it() {
        let mut source = source_with_saved_cleanup(&["orders"], &["users"]);
        source
            .settle_pending_tables(&HashSet::from(["users".to_string()]), "shop", false)
            .expect("a dropped table has nothing left to clean up");

        let produced = source.poll().await.expect("retiring poll should succeed");

        let persisted: State = produced
            .state
            .expect("the dropped cleanup must leave the saved state")
            .deserialize("test", 1)
            .expect("Failed to deserialize state");
        assert_eq!(persisted.pending_operations, []);
        assert_eq!(
            persisted.tracking_offsets.get("users"),
            Some(&"42".to_string())
        );
    }

    #[tokio::test]
    async fn given_table_respelled_in_config_should_find_its_saved_offset() {
        let mut state = candidate_state("42", Vec::new());
        state.tracking_offsets = HashMap::from([("shop.users".to_string(), "42".to_string())]);
        let mut source = source_with_saved_state(&state);
        source.config.custom_query =
            Some("SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit".to_string());

        for (table, ignore_case, found) in [
            ("users", false, true),
            ("shop.users", false, true),
            ("SHOP.Users", true, true),
            ("Users", false, false),
            ("archive.users", false, false),
        ] {
            source.config.tables = vec![table.to_string()];
            source.ignore_table_case = ignore_case;

            let result = source.validate_initial_offset("shop").await;

            assert_eq!(result.is_ok(), found, "{table}: {result:?}");
        }
    }

    fn foreign_key(parent: &str, child: &str, cascades: bool) -> ForeignKey {
        ForeignKey {
            parent: resolve_table(parent, "shop", false),
            child: resolve_table(child, "shop", false),
            columns: vec![("id".to_string(), format!("{parent}_id"))],
            on_delete: if cascades {
                ReferentialAction::Cascade
            } else {
                ReferentialAction::SetNull
            },
            on_update: ReferentialAction::Restrict,
        }
    }

    /// An `ON UPDATE` key on `(parent, child)` column pairs.
    fn update_foreign_key(
        parent: &str,
        child: &str,
        columns: &[(&str, &str)],
        on_update: ReferentialAction,
    ) -> ForeignKey {
        ForeignKey {
            parent: resolve_table(parent, "shop", false),
            child: resolve_table(child, "shop", false),
            columns: columns
                .iter()
                .map(|(referenced, holding)| (referenced.to_string(), holding.to_string()))
                .collect(),
            on_delete: ReferentialAction::Restrict,
            on_update,
        }
    }

    fn unsafe_delete_reason(
        tables: &[&str],
        table: &str,
        foreign_keys: &[ForeignKey],
    ) -> Option<String> {
        let mut config = test_config();
        config.tables = tables.iter().map(ToString::to_string).collect();
        MySqlSource::new(1, config, None).unsafe_cleanup_reason(
            table,
            &CleanupAction::Delete,
            "shop",
            foreign_keys,
        )
    }

    fn unsafe_mark_reason(
        tables: &[&str],
        table: &str,
        foreign_keys: &[ForeignKey],
    ) -> Option<String> {
        let mut config = test_config();
        config.tables = tables.iter().map(ToString::to_string).collect();
        MySqlSource::new(1, config, None).unsafe_cleanup_reason(
            table,
            &CleanupAction::MarkProcessed {
                column: "Done".to_string(),
            },
            "shop",
            foreign_keys,
        )
    }

    #[test]
    fn given_foreign_key_between_configured_tables_should_name_both() {
        for cascades in [true, false] {
            let reason = unsafe_delete_reason(
                &["customers", "shop.orders"],
                "customers",
                &[foreign_key("customers", "orders", cascades)],
            )
            .expect("deleting a customer affects unread orders");

            assert!(reason.contains("'customers'"));
            assert!(reason.contains("'shop.orders'"));
        }
    }

    #[test]
    fn given_self_referencing_foreign_key_should_be_unsafe() {
        let foreign_keys = [foreign_key("categories", "categories", true)];

        assert!(unsafe_delete_reason(&["categories"], "categories", &foreign_keys).is_some());
    }

    #[test]
    fn given_chain_through_an_unconfigured_table_should_follow_cascades_only() {
        let tables = ["customers", "order_items"];
        for (cascades, is_unsafe) in [(true, true), (false, false)] {
            let foreign_keys = [
                foreign_key("customers", "orders", cascades),
                foreign_key("orders", "order_items", true),
            ];

            assert_eq!(
                unsafe_delete_reason(&tables, "customers", &foreign_keys).is_some(),
                is_unsafe
            );
        }
    }

    #[test]
    fn given_foreign_keys_that_reach_no_configured_table_should_be_safe() {
        // The last two form a cycle, which must not loop forever.
        let foreign_keys = [
            foreign_key("customers", "orders", true),
            foreign_key("customers", "archive.customers", true),
            foreign_key("customers", "notes", true),
            foreign_key("notes", "replies", true),
            foreign_key("replies", "notes", true),
        ];

        for table in ["customers", "orders"] {
            assert_eq!(unsafe_delete_reason(&[table], table, &foreign_keys), None);
        }
    }

    #[test]
    fn given_set_null_on_delete_should_follow_the_update_rules_of_the_nulled_columns() {
        // customers -> links is ON DELETE SET NULL, links -> audits ON UPDATE CASCADE.
        for (audited_column, is_unsafe) in [("customer_id", true), ("id", false)] {
            let mut nulled = update_foreign_key(
                "customers",
                "links",
                &[("id", "customer_id")],
                ReferentialAction::Restrict,
            );
            nulled.on_delete = ReferentialAction::SetNull;
            let foreign_keys = [
                nulled,
                update_foreign_key(
                    "links",
                    "audits",
                    &[(audited_column, "link_value")],
                    ReferentialAction::Cascade,
                ),
            ];

            assert_eq!(
                unsafe_delete_reason(&["customers", "audits"], "customers", &foreign_keys)
                    .is_some(),
                is_unsafe
            );
        }
    }

    #[test]
    fn given_update_rules_should_not_block_delete_after_read() {
        let mut foreign_key = update_foreign_key(
            "parents",
            "children",
            &[("id", "parent_id")],
            ReferentialAction::Cascade,
        );
        foreign_key.on_delete = ReferentialAction::SetNull;

        assert_eq!(
            unsafe_delete_reason(&["parents"], "parents", &[foreign_key]),
            None
        );
    }

    #[test]
    fn given_restrictive_key_from_a_configured_table_should_block_delete_after_read() {
        let restrict = |parent: &str, child: &str| {
            update_foreign_key(
                parent,
                child,
                &[("id", "parent_id")],
                ReferentialAction::Restrict,
            )
        };
        let cases = [
            (vec![restrict("parents", "children")], "children"),
            (vec![restrict("categories", "categories")], "categories"),
            // Rows removed by a cascade are held back by their own restrictive keys.
            (
                vec![
                    foreign_key("parents", "links", true),
                    restrict("links", "children"),
                ],
                "children",
            ),
        ];
        for (foreign_keys, child) in cases {
            let tables = ["parents", "categories", "children"];
            let start = foreign_keys[0].parent.1.clone();

            let reason = unsafe_delete_reason(&tables, &start, &foreign_keys)
                .unwrap_or_else(|| panic!("a key from '{child}' blocks the delete"));

            assert!(
                reason.contains(&format!("table '{child}' holds")),
                "{reason}"
            );
        }
    }

    #[test]
    fn given_restrictive_key_from_an_unconfigured_or_nulled_table_should_not_block() {
        let restrict = |parent: &str, child: &str| {
            update_foreign_key(
                parent,
                child,
                &[("id", "parent_id")],
                ReferentialAction::Restrict,
            )
        };
        // `links` rows survive a SET NULL, so their own children never block.
        let cases = [
            vec![restrict("parents", "archive")],
            vec![
                foreign_key("parents", "links", false),
                restrict("links", "children"),
            ],
        ];
        for foreign_keys in cases {
            assert_eq!(
                unsafe_delete_reason(&["parents", "children"], "parents", &foreign_keys),
                None
            );
        }
    }

    #[test]
    fn given_update_rule_on_processed_column_into_configured_table_should_name_both() {
        for on_update in [ReferentialAction::Cascade, ReferentialAction::SetNull] {
            let foreign_keys = [update_foreign_key(
                "parents",
                "children",
                &[("id", "parent_id"), ("done", "done")],
                on_update,
            )];

            let reason = unsafe_mark_reason(&["parents", "children"], "parents", &foreign_keys)
                .expect("marking a parent marks its unread children");

            assert!(reason.contains("'parents'"));
            assert!(reason.contains("'children'"));
        }
    }

    #[test]
    fn given_update_rule_not_referencing_processed_column_should_be_safe() {
        for on_update in [
            ReferentialAction::Cascade,
            ReferentialAction::SetNull,
            ReferentialAction::Restrict,
        ] {
            let foreign_keys = [update_foreign_key(
                "parents",
                "children",
                &[("id", "parent_id")],
                on_update,
            )];

            assert_eq!(
                unsafe_mark_reason(&["parents", "children"], "parents", &foreign_keys),
                None
            );
        }
    }

    #[test]
    fn given_restrict_on_processed_column_or_delete_rules_should_not_block_marking() {
        let foreign_keys = [
            update_foreign_key(
                "parents",
                "children",
                &[("done", "done")],
                ReferentialAction::Restrict,
            ),
            foreign_key("parents", "children", true),
        ];

        assert_eq!(
            unsafe_mark_reason(&["parents", "children"], "parents", &foreign_keys),
            None
        );
    }

    #[test]
    fn given_self_referencing_update_rule_on_processed_column_should_be_unsafe() {
        let foreign_keys = [update_foreign_key(
            "categories",
            "categories",
            &[("id", "parent_id"), ("done", "parent_done")],
            ReferentialAction::Cascade,
        )];

        assert!(unsafe_mark_reason(&["categories"], "categories", &foreign_keys).is_some());
    }

    #[test]
    fn given_chain_through_an_unconfigured_table_should_follow_the_changed_columns() {
        // parents.done reaches links.parent_done, so only a key on that column goes on.
        for (next_column, is_unsafe) in [("parent_done", true), ("id", false)] {
            let foreign_keys = [
                update_foreign_key(
                    "parents",
                    "links",
                    &[("id", "parent_id"), ("done", "parent_done")],
                    ReferentialAction::Cascade,
                ),
                update_foreign_key(
                    "links",
                    "children",
                    &[(next_column, "link_value")],
                    ReferentialAction::Cascade,
                ),
            ];

            assert_eq!(
                unsafe_mark_reason(&["parents", "children"], "parents", &foreign_keys).is_some(),
                is_unsafe
            );
        }
    }

    #[test]
    fn given_set_null_in_a_chain_should_follow_every_column_it_clears() {
        // SET NULL clears links.parent_id too, which the next key references.
        let foreign_keys = [
            update_foreign_key(
                "parents",
                "links",
                &[("id", "parent_id"), ("done", "parent_done")],
                ReferentialAction::SetNull,
            ),
            update_foreign_key(
                "links",
                "children",
                &[("parent_id", "link_parent_id")],
                ReferentialAction::Cascade,
            ),
        ];

        assert!(unsafe_mark_reason(&["parents", "children"], "parents", &foreign_keys).is_some());
    }

    #[test]
    fn given_update_rules_in_a_cycle_should_stop() {
        let foreign_keys = [
            update_foreign_key(
                "parents",
                "notes",
                &[("done", "done")],
                ReferentialAction::Cascade,
            ),
            update_foreign_key(
                "notes",
                "replies",
                &[("done", "done")],
                ReferentialAction::Cascade,
            ),
            update_foreign_key(
                "replies",
                "notes",
                &[("done", "done")],
                ReferentialAction::Cascade,
            ),
        ];

        assert_eq!(
            unsafe_mark_reason(&["parents"], "parents", &foreign_keys),
            None
        );
    }

    fn identity(server_uuid: &str, database: &str) -> SourceIdentity {
        SourceIdentity {
            server_uuid: server_uuid.to_string(),
            database: database.to_string(),
        }
    }

    fn source_with_saved_state(state: &State) -> MySqlSource {
        let connector_state =
            ConnectorState::serialize(state, "test", 1).expect("Failed to serialize state");
        MySqlSource::new(1, test_config(), Some(connector_state))
    }

    #[test]
    fn given_offsets_from_another_server_when_opening_should_fail() {
        let mut state = candidate_state("42", Vec::new());
        state.source_identity = Some(identity("server-a", "db"));
        let mut source = source_with_saved_state(&state);

        let error = source
            .bind_source_identity(identity("server-b", "db"))
            .expect_err("offsets saved on another server must not be reused");

        assert!(
            matches!(error, Error::InitError(message) if message.contains("server_uuid server-a") && message.contains("server_uuid server-b"))
        );
    }

    #[test]
    fn given_pending_cleanup_from_another_database_when_opening_should_fail() {
        let mut state = candidate_state(
            "42",
            vec![delete_operation(
                "users",
                vec![PkValue::Text("42".to_string())],
            )],
        );
        state.source_identity = Some(identity("server-a", "shop_a"));
        let mut source = source_with_saved_state(&state);

        let error = source
            .bind_source_identity(identity("server-a", "shop_b"))
            .expect_err("cleanup staged in one schema must not run in another");

        assert!(
            matches!(error, Error::InitError(message) if message.contains("database 'shop_a'") && message.contains("database 'shop_b'"))
        );
    }

    #[test]
    fn given_state_from_same_server_when_opening_should_keep_it() {
        let mut state = candidate_state(
            "42",
            vec![delete_operation(
                "users",
                vec![PkValue::Text("42".to_string())],
            )],
        );
        state.source_identity = Some(identity("server-a", "db"));
        let mut source = source_with_saved_state(&state);

        assert!(
            source
                .bind_source_identity(identity("server-a", "db"))
                .is_ok()
        );
        assert_eq!(
            source.state.get_mut().tracking_offsets.get("users"),
            Some(&"42".to_string())
        );
    }

    #[test]
    fn given_fresh_source_when_opening_should_bind_identity() {
        let mut source = MySqlSource::new(1, test_config(), None);

        source
            .bind_source_identity(identity("server-a", "db"))
            .expect("a fresh source should bind to the server it reaches");

        assert_eq!(
            source.state.get_mut().source_identity,
            Some(identity("server-a", "db"))
        );
    }

    #[test]
    fn given_new_connection_to_same_source_when_verifying_should_accept() {
        let expected = OnceLock::new();

        assert!(ensure_same_source(&expected, &identity("server-a", "db")).is_ok());
        assert!(ensure_same_source(&expected, &identity("server-a", "db")).is_ok());
    }

    #[test]
    fn given_new_connection_to_another_source_when_verifying_should_reject() {
        for other in [identity("server-b", "db"), identity("server-a", "other")] {
            let expected = OnceLock::from(identity("server-a", "db"));

            let error = ensure_same_source(&expected, &other)
                .expect_err("a connection to another source must not join the pool")
                .to_string();

            assert!(error.contains("server_uuid server-a database 'db'"));
            assert!(error.contains(&other.to_string()));
            assert_eq!(expected.get(), Some(&identity("server-a", "db")));
        }
    }

    #[test]
    fn given_nack_should_discard_candidate_and_keep_live_offsets() {
        let mut config = test_config();
        config.delete_after_read = Some(true);
        let source = source_with_pending(
            config,
            PendingBatch {
                state: candidate_state(
                    "42",
                    vec![delete_operation(
                        "users",
                        vec![PkValue::Text("42".to_string())],
                    )],
                ),
                acknowledged: false,
                retiring: false,
            },
        );

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("Nack should be accepted");

            assert!(source.pending_batch.lock().await.is_none());
            let live = source.state.lock().await;
            assert!(live.tracking_offsets.is_empty());
            assert_eq!(live.processed_rows, 0);
            assert_eq!(live.pending_operations, []);
        });
    }

    #[test]
    fn given_nack_after_delivery_should_keep_pending_cleanup() {
        let operations = vec![delete_operation(
            "users",
            vec![PkValue::Text("42".to_string())],
        )];
        let source = source_with_pending(
            test_config(),
            PendingBatch {
                state: candidate_state("42", operations.clone()),
                acknowledged: true,
                retiring: false,
            },
        );

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("Nack should be accepted");

            let pending = source.pending_batch.lock().await.clone();
            let pending = pending.expect("delivered cleanup must survive a Nack");
            assert_eq!(pending.state.pending_operations, operations);
        });
    }

    #[test]
    fn given_ack_without_cleanup_should_commit_candidate_offsets() {
        let source = source_with_pending(
            test_config(),
            PendingBatch {
                state: candidate_state("42", Vec::new()),
                acknowledged: false,
                retiring: false,
            },
        );

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("Ack should be applied");

            assert!(source.pending_batch.lock().await.is_none());
            let live = source.state.lock().await;
            assert_eq!(live.tracking_offsets.get("users"), Some(&"42".to_string()));
            assert_eq!(live.processed_rows, 10);
        });
    }

    #[test]
    fn given_retiring_batch_poll_should_persist_state_without_operations() {
        let source = source_with_pending(
            test_config(),
            PendingBatch {
                state: candidate_state("42", Vec::new()),
                acknowledged: false,
                retiring: true,
            },
        );

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let produced = source.poll().await.expect("retiring poll should succeed");

            assert!(produced.messages.is_empty());
            let persisted: State = produced
                .state
                .expect("retiring poll must persist state")
                .deserialize("test", 1)
                .expect("Failed to deserialize state");
            assert_eq!(persisted.pending_operations, []);
            assert_eq!(
                persisted.tracking_offsets.get("users"),
                Some(&"42".to_string())
            );

            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("Ack should be applied");
            assert!(source.pending_batch.lock().await.is_none());
        });
    }

    #[test]
    fn given_batch_in_flight_poll_should_fail() {
        let mut config = test_config();
        config.poll_interval = Some("1ms".to_string());
        let source = source_with_pending(
            config,
            PendingBatch {
                state: candidate_state("42", Vec::new()),
                acknowledged: false,
                retiring: false,
            },
        );

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.poll());

        assert!(matches!(result, Err(Error::InvalidState)));
    }

    #[test]
    fn given_delivered_cleanup_pending_poll_should_not_fetch_new_rows() {
        let mut config = test_config();
        config.poll_interval = Some("1ms".to_string());
        let source = source_with_pending(
            config,
            PendingBatch {
                state: candidate_state(
                    "42",
                    vec![delete_operation(
                        "users",
                        vec![PkValue::Text("42".to_string())],
                    )],
                ),
                acknowledged: true,
                retiring: false,
            },
        );

        let runtime = tokio::runtime::Runtime::new().unwrap();
        // No pool is connected, so reaching `poll_tables` would fail.
        let produced = runtime
            .block_on(source.poll())
            .expect("cleanup retry poll should succeed");

        assert!(produced.messages.is_empty());
        let saved = produced
            .state
            .and_then(|state| state.deserialize::<State>(CONNECTOR_NAME, 1))
            .expect("cleanup retry poll should save the pending state");
        assert_eq!(saved.pending_operations.len(), 1);
        assert_eq!(saved.pending_operations[0].table, "users");
    }

    #[test]
    fn given_cleanup_config_should_target_primary_key_or_tracking_column() {
        let mut config = test_config();
        assert_eq!(
            MySqlSource::new(1, config.clone(), None).cleanup_target(),
            None
        );

        config.processed_column = Some("is_processed".to_string());
        assert_eq!(
            MySqlSource::new(1, config.clone(), None).cleanup_target(),
            Some(CleanupTarget {
                key_column: "id".to_string(),
                action: CleanupAction::MarkProcessed {
                    column: "is_processed".to_string()
                },
            })
        );

        config.delete_after_read = Some(true);
        config.primary_key_column = Some("uuid".to_string());
        assert_eq!(
            MySqlSource::new(1, config, None).cleanup_target(),
            Some(CleanupTarget {
                key_column: "uuid".to_string(),
                action: CleanupAction::Delete,
            })
        );
    }

    #[test]
    fn given_last_offset_should_filter_order_and_limit() {
        // With a known last offset, the query must fetch only newer rows,
        // ordered ascending by the tracking column, capped at the batch size.
        let source = MySqlSource::new(1, test_config(), None);
        let query = source
            .build_polling_query("users", "id", Some("100"), 500, OffsetKind::Numeric)
            .expect("Failed to build query");
        assert_eq!(
            query,
            "SELECT * FROM `users` WHERE `id` > 100 ORDER BY `id` ASC LIMIT 500"
        );
    }

    #[test]
    fn given_initial_offset_and_no_last_offset_should_use_initial() {
        // On the first poll (no last offset yet) the configured initial_offset
        // seeds the WHERE clause so we skip rows the operator wants ignored.
        let mut config = test_config();
        config.initial_offset = Some("1000".to_string());
        let source = MySqlSource::new(1, config, None);
        let query = source
            .build_polling_query("users", "id", None, 500, OffsetKind::Numeric)
            .expect("Failed to build query");
        assert_eq!(
            query,
            "SELECT * FROM `users` WHERE `id` > 1000 ORDER BY `id` ASC LIMIT 500"
        );
    }

    #[test]
    fn given_no_offset_should_omit_where_clause() {
        // No last offset and no initial_offset means "read from the beginning":
        // no WHERE filter, but ordering + limit still bound the batch.
        let source = MySqlSource::new(1, test_config(), None);
        let query = source
            .build_polling_query("users", "id", None, 500, OffsetKind::Numeric)
            .expect("Failed to build query");
        assert_eq!(query, "SELECT * FROM `users` ORDER BY `id` ASC LIMIT 500");
    }

    #[test]
    fn given_processed_column_should_append_unprocessed_filter() {
        // When a processed_column is configured, each poll must also exclude
        // already-handled rows (`col` = FALSE) so they are not re-emitted.
        let mut config = test_config();
        config.processed_column = Some("is_processed".to_string());
        let source = MySqlSource::new(1, config, None);
        let query = source
            .build_polling_query("events", "id", None, 100, OffsetKind::Numeric)
            .expect("Failed to build query");
        assert!(query.contains("`is_processed` = FALSE"));
    }

    #[test]
    fn given_offset_value_should_quote_only_non_numeric() {
        // Numeric offsets are emitted bare (correct comparison + no cast),
        // while string offsets (e.g. timestamps) must be single-quoted literals.
        let source = MySqlSource::new(1, test_config(), None);

        let numeric = source
            .build_polling_query("users", "id", Some("42"), 100, OffsetKind::Numeric)
            .expect("Failed to build query");
        assert!(numeric.contains("`id` > 42"));
        assert!(!numeric.contains("'42'"));

        let string = source
            .build_polling_query(
                "users",
                "updated_at",
                Some("2024-01-01"),
                100,
                OffsetKind::Lexical,
            )
            .expect("Failed to build query");
        assert!(string.contains("`updated_at` > '2024-01-01'"));
    }

    #[test]
    fn given_decimal_beyond_rust_decimal_range_should_keep_every_digit_in_the_cursor() {
        let source = MySqlSource::new(1, test_config(), None);
        for raw in [
            "1.000000000000000000000000000060",
            "0.000000100000000000000000000000",
            "12345678901234567890.12345678901234567890",
        ] {
            let decimal = BigDecimal::from_str(raw).expect("valid decimal");
            let rendered = decimal.to_plain_string();
            assert_eq!(rendered, raw);

            let query = source
                .build_polling_query(
                    "prices",
                    "amount",
                    Some(&rendered),
                    100,
                    OffsetKind::Numeric,
                )
                .expect("Failed to build query");
            assert!(
                query.contains(&format!("`amount` > {raw}")),
                "cursor literal lost digits or switched notation: {query}"
            );
        }
    }

    #[test]
    fn given_qualified_table_should_backtick_each_segment() {
        // A `db.table` target must quote each segment independently so the
        // dot stays a schema separator, not part of a single quoted name.
        let source = MySqlSource::new(1, test_config(), None);
        let query = source
            .build_polling_query("mydb.users", "id", None, 100, OffsetKind::Numeric)
            .expect("Failed to build query");
        assert!(query.contains("FROM `mydb`.`users`"));
    }

    #[test]
    fn given_custom_query_should_substitute_table_offset_limit() {
        // Placeholders in an operator-provided query must be filled with the
        // current table, resolved offset, and batch size before execution.
        let source = MySqlSource::new(1, test_config(), None);
        let query = "SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit";
        let result = source
            .substitute_query_params(query, "events", Some("100"), 50, OffsetKind::Numeric)
            .unwrap();
        assert!(result.contains("FROM `events`"));
        assert!(result.contains("id > 100"));
        assert!(result.contains("LIMIT 50"));
    }

    #[test]
    fn given_custom_query_with_time_params_should_substitute_now() {
        // Time placeholders must be expanded to a concrete timestamp so no
        // literal `$now` reaches the database.
        let source = MySqlSource::new(1, test_config(), None);
        let query = "SELECT * FROM $table WHERE created_at < '$now' OR ts < $now_unix";
        let result = source
            .substitute_query_params(query, "logs", None, 100, OffsetKind::Numeric)
            .unwrap();
        println!("{result}");
        assert!(result.contains("FROM `logs`"));
        assert!(!result.contains("$now"));
        assert!(!result.contains("_unix"));
    }

    #[test]
    fn given_no_last_offset_should_fall_back_to_initial_offset() {
        // In the custom-query path too, a missing last offset must fall back to
        // the configured initial_offset rather than substituting an empty value.
        let mut config = test_config();
        config.initial_offset = Some("500".to_string());
        let source = MySqlSource::new(1, config, None);
        let result = source
            .substitute_query_params(
                "SELECT * FROM $table WHERE id > $offset",
                "data",
                None,
                100,
                OffsetKind::Numeric,
            )
            .unwrap();
        assert!(result.contains("id > 500"));
    }

    #[test]
    fn given_valid_custom_query_should_pass() {
        // A well-formed SELECT with tables configured passes validation.
        let source = MySqlSource::new(1, test_config(), None);
        let result =
            source.validate_custom_query("SELECT * FROM $table WHERE id > $offset ORDER BY id");
        assert!(result.is_ok());
    }

    #[test]
    fn given_static_custom_query_and_multiple_tables_should_fail() {
        // Without $table the identical SQL would run once per table, emitting the
        // same rows under each table's metadata, message ID, and offset key.
        let mut config = test_config();
        config.tables = vec!["users".to_string(), "orders".to_string()];
        let source = MySqlSource::new(1, config, None);
        match source.validate_custom_query("SELECT * FROM events WHERE id > $offset ORDER BY id") {
            Err(Error::InvalidConfigValue(message)) => {
                assert!(message.contains("users, orders"), "message was: {message}");
            }
            other => panic!("expected InvalidConfigValue, got {other:?}"),
        }
    }

    #[test]
    fn given_table_placeholder_and_multiple_tables_should_pass() {
        // The supported multi-table shape: $table resolves per table, so each one
        // gets its own SQL, metadata, message IDs, and offset.
        let mut config = test_config();
        config.tables = vec!["users".to_string(), "orders".to_string()];
        let source = MySqlSource::new(1, config, None);
        let result =
            source.validate_custom_query("SELECT * FROM $table WHERE id > $offset ORDER BY id");
        assert!(result.is_ok());
    }

    #[test]
    fn given_static_custom_query_and_single_table_should_pass() {
        // One table leaves no ambiguity: the query runs once and its rows are
        // attributed to the only configured table, so hardcoding it stays valid.
        let mut config = test_config();
        config.tables = vec!["users".to_string()];
        let source = MySqlSource::new(1, config, None);
        let result =
            source.validate_custom_query("SELECT * FROM users WHERE id > $offset ORDER BY id");
        assert!(result.is_ok());
    }

    #[test]
    fn given_backtick_in_identifier_should_escape() {
        // An embedded backtick must be doubled so it cannot terminate the
        // quoted identifier and inject trailing SQL.
        let result = quote_identifier("col`name").expect("Failed to quote");
        assert_eq!(result, "`col``name`");
    }

    #[test]
    fn given_empty_or_nul_identifier_should_fail() {
        // Empty names and NUL bytes are never valid identifiers and must be
        // rejected rather than producing malformed/unsafe SQL.
        assert!(quote_identifier("").is_err());
        assert!(quote_identifier("bad\0name").is_err());
    }

    #[test]
    fn given_qualified_identifier_should_quote_each_segment_and_reject_empty() {
        // Each segment of a db.table name is quoted independently; an empty
        // segment (leading/trailing dot) is rejected.
        let quoted = quote_qualified_identifier("mydb.users").expect("Failed to quote");
        assert_eq!(quoted, "`mydb`.`users`");
        assert!(quote_qualified_identifier("mydb.").is_err());
        assert!(quote_qualified_identifier(".users").is_err());
    }

    #[test]
    fn given_string_offset_value_should_escape_sql_metacharacters() {
        // A non-numeric offset is interpolated into the WHERE clause, so quotes
        // and backslashes must be escaped to prevent breaking out of the literal.
        assert_eq!(
            format_offset_value("O'Brien", OffsetKind::Lexical),
            "'O''Brien'"
        );
        assert_eq!(format_offset_value("a\\b", OffsetKind::Lexical), "'a\\\\b'");
        assert_eq!(format_offset_value("42", OffsetKind::Numeric), "42");
        // Dropping the NUL would compare against a shorter, smaller value and hand
        // back the row the cursor already passed.
        assert_eq!(format_offset_value("a\0b", OffsetKind::Lexical), "'a\\0b'");
    }

    #[test]
    fn given_digits_in_a_collation_ordered_column_should_still_quote() {
        // The whole point of threading the kind through: a bare literal makes MySQL
        // coerce a VARCHAR column and the numeric literal to double, so the filter
        // compares numerically while ORDER BY compares by collation. Values below
        // the numeric high-water mark then become unreachable for good.
        assert_eq!(format_offset_value("42", OffsetKind::Lexical), "'42'");
        assert_eq!(format_offset_value("007", OffsetKind::Lexical), "'007'");
        assert_eq!(format_offset_value("1.5", OffsetKind::Lexical), "'1.5'");
    }

    #[test]
    fn given_unparsable_value_should_quote_whatever_the_kind_claims() {
        // A Numeric kind is a claim about the column, not a guarantee about the
        // value. Nothing unparsed may reach the query as a bare literal.
        assert_eq!(
            format_offset_value("not-a-number", OffsetKind::Numeric),
            "'not-a-number'"
        );
        assert_eq!(format_offset_value("1e400", OffsetKind::Numeric), "'1e400'");
    }

    #[test]
    fn given_unknown_kind_should_keep_content_based_quoting() {
        // Before the first result set resolves the column, the value's own text is
        // all there is to go on.
        assert_eq!(format_offset_value("42", OffsetKind::Unknown), "42");
        assert_eq!(
            format_offset_value("2024-01-01", OffsetKind::Unknown),
            "'2024-01-01'"
        );
    }

    #[test]
    fn given_stale_kind_rendering_a_different_literal_should_report_divergence() {
        // The first fetch on an unresolved table builds its filter from the cached
        // kind. A numeric-looking offset against a column the result set then reports
        // as collation-ordered is the case that strands rows: the filter ran
        // numerically while ORDER BY sorted by collation.
        assert!(offset_literal_diverged(
            "200",
            OffsetKind::Unknown,
            OffsetKind::Lexical
        ));
        assert!(offset_literal_diverged(
            "200",
            OffsetKind::Numeric,
            OffsetKind::Lexical
        ));
    }

    #[test]
    fn given_stale_kind_rendering_the_same_literal_should_not_report_divergence() {
        // Both kinds emit the same literal, so the query was byte-identical to the one
        // the corrected kind would have built and its batch is sound. Discarding it
        // would drop the first batch of every table that was created after open().
        assert!(!offset_literal_diverged(
            "200",
            OffsetKind::Unknown,
            OffsetKind::Numeric
        ));
        assert!(!offset_literal_diverged(
            "2024-01-01",
            OffsetKind::Unknown,
            OffsetKind::Lexical
        ));
    }

    #[test]
    fn given_pk_value_should_produce_stable_message_key() {
        // as_key feeds the deterministic message id. Text passes through and
        // Bytes is base64, both matching the pre-typing value_as_string output,
        // so message ids downstream dedups on stay stable across this change.
        assert_eq!(PkValue::Text("123".to_string()).as_key(), "123");
        assert_eq!(
            PkValue::Bytes(vec![
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ])
            .as_key(),
            "VQ6EAOKbQdSnFkRmVUQAAA=="
        );
    }

    #[test]
    fn given_payload_format_strings_should_map_to_variants() {
        // Operator-facing aliases (and casing) must map to the right variant;
        // unknown/missing values default to Json.
        assert_eq!(
            PayloadFormat::from_config(Some("bytea")),
            PayloadFormat::Bytea
        );
        assert_eq!(
            PayloadFormat::from_config(Some("RAW")),
            PayloadFormat::Bytea
        );
        assert_eq!(
            PayloadFormat::from_config(Some("text")),
            PayloadFormat::Text
        );
        assert_eq!(
            PayloadFormat::from_config(Some("json_direct")),
            PayloadFormat::JsonDirect
        );
        assert_eq!(
            PayloadFormat::from_config(Some("unknown")),
            PayloadFormat::Json
        );
        assert_eq!(PayloadFormat::from_config(None), PayloadFormat::Json);
    }

    #[test]
    fn given_empty_payload_column_should_force_json() {
        // payload_format only takes effect when a payload_column is set; without
        // one the source always builds the full JSON record regardless of config.
        let mut config = test_config();
        config.payload_column = None;
        config.payload_format = Some("bytea".to_string());
        let source = MySqlSource::new(1, config, None);
        assert_eq!(source.payload_format(), PayloadFormat::Json);

        let mut payload_config = test_config();
        payload_config.payload_column = Some("data".to_string());
        payload_config.payload_format = Some("bytea".to_string());
        let payload_source = MySqlSource::new(1, payload_config, None);
        assert_eq!(payload_source.payload_format(), PayloadFormat::Bytea);
    }

    #[test]
    fn given_zero_max_connections_should_fail_open() {
        let mut config = test_config();
        config.max_connections = Some(0);
        let mut source = MySqlSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("max_connections")),
            "expected an InvalidConfigValue naming max_connections, got {result:?}"
        );
    }

    #[test]
    fn given_unparsable_durations_should_fail_open_naming_the_field() {
        let mut bad_delay = test_config();
        bad_delay.retry_delay = Some("500".to_string());
        let mut bad_interval = test_config();
        bad_interval.poll_interval = Some("ten seconds".to_string());

        let runtime = tokio::runtime::Runtime::new().unwrap();
        for (field, config) in [("retry_delay", bad_delay), ("poll_interval", bad_interval)] {
            let mut source = MySqlSource::new(1, config, None);

            let result = runtime.block_on(source.open());
            assert!(
                matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains(field)),
                "expected an InvalidConfigValue naming {field}, got {result:?}"
            );
        }
    }

    #[test]
    fn given_zero_batch_size_should_fail_open() {
        // Zero would make every fetch count as a full batch, so poll would never
        // sleep again and would spin on empty `LIMIT 0` queries.
        let mut config = test_config();
        config.batch_size = Some(0);
        let mut source = MySqlSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("batch_size")),
            "expected an InvalidConfigValue naming batch_size, got {result:?}"
        );
    }

    #[test]
    fn given_single_row_batches_under_an_offset_filtered_custom_query_should_fail_open() {
        // With one row per batch the ordering check has only the resume cursor to
        // compare against, and a descending $offset query opens above that cursor on
        // every poll, so the rows it skips are never seen by anything.
        let mut config = test_config();
        config.batch_size = Some(1);
        config.custom_query =
            Some("SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit".to_string());
        let mut source = MySqlSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("batch_size")),
            "expected an InvalidConfigValue naming batch_size, got {result:?}"
        );
    }

    #[test]
    fn given_single_row_batches_on_the_built_query_should_pass_the_batch_size_gate() {
        // The connector writes that query's ORDER BY itself, so one row per batch is
        // safe there and legitimate for a slow table. `payload_column` is set to trip
        // the next gate, which keeps the assertion off the network.
        let mut config = test_config();
        config.batch_size = Some(1);
        config.payload_column = Some("data".to_string());
        let mut source = MySqlSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("payload_format")),
            "batch_size 1 must survive the gate without an $offset custom_query, got {result:?}"
        );
    }

    #[test]
    fn given_empty_tables_should_fail_open() {
        // Every poll iterates `tables`, so an empty list would leave the connector
        // running and producing nothing instead of reporting the misconfiguration.
        let mut config = test_config();
        config.tables = vec![];
        let mut source = MySqlSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("tables")),
            "expected an InvalidConfigValue naming tables, got {result:?}"
        );
    }

    #[test]
    fn given_a_table_name_that_cannot_exist_should_fail_open_naming_it() {
        for name in ["", "shop.", ".users", "a.b.c", "us\0ers"] {
            let result = validate_table_name(name);

            assert!(
                matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains(&format!("'{name}'"))),
                "expected {name:?} to be refused, got {result:?}"
            );
        }
        for name in ["users", "shop.users", "my table"] {
            assert!(validate_table_name(name).is_ok(), "{name}");
        }
    }

    #[test]
    fn given_a_repeated_table_should_fail_and_name_it() {
        for repeated in ["users", "shop.users"] {
            let tables = ["users", "orders", repeated].map(str::to_string);

            let result = ensure_tables_unique(&tables, "shop", false);

            assert!(
                matches!(result, Err(Error::InitError(ref message)) if message.contains(&format!("as 'users' and '{repeated}'"))),
                "expected an InitError naming {repeated}, got {result:?}"
            );
        }
    }

    #[test]
    fn given_tables_differing_only_in_case_should_follow_the_server_setting() {
        for repeated in ["Users", "SHOP.users"] {
            let tables = ["users", repeated].map(str::to_string);

            assert!(ensure_tables_unique(&tables, "shop", false).is_ok());
            assert!(matches!(
                ensure_tables_unique(&tables, "shop", true),
                Err(Error::InitError(_))
            ));
        }
    }

    #[test]
    fn given_null_cleanup_key_should_name_the_row_and_column() {
        let FetchError::UnusableCleanupKey(reason) = unusable_cleanup_key("sku", "42") else {
            panic!("expected an UnusableCleanupKey");
        };

        assert!(reason.contains("tracking value 42"));
        assert!(reason.contains("'sku'"));
    }

    #[test]
    fn given_same_table_name_in_different_databases_should_pass() {
        let tables = ["users", "orders", "archive.users"].map(str::to_string);

        assert!(ensure_tables_unique(&tables, "shop", false).is_ok());
    }

    #[test]
    fn given_unset_tracking_column_should_fail_open() {
        // The column decides whether polling is lossless and the connector cannot
        // verify a guess, so the operator has to name it. An empty string is the same
        // omission spelled differently.
        for unset in [None, Some(String::new())] {
            let mut config = test_config();
            config.tracking_column = unset.clone();
            let mut source = MySqlSource::new(1, config, None);

            let runtime = tokio::runtime::Runtime::new().unwrap();
            let result = runtime.block_on(source.open());
            assert!(
                matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("tracking_column must be set")),
                "expected an InvalidConfigValue naming tracking_column for {unset:?}, got {result:?}"
            );
        }
    }

    #[test]
    fn given_unset_tracking_column_with_custom_query_should_say_the_query_is_not_parsed() {
        // On the built path the operator can restore the old default in one line; under
        // a custom_query nothing can check that guess against the query's ORDER BY, so
        // the message has to say why.
        let mut config = test_config();
        config.tracking_column = None;
        config.custom_query =
            Some("SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit".to_string());
        let mut source = MySqlSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        let Err(Error::InvalidConfigValue(message)) = result else {
            panic!("expected an InvalidConfigValue, got {result:?}");
        };
        assert!(message.contains("custom_query orders by"), "{message}");
    }

    #[test]
    fn given_valid_poll_interval_and_retry_delay_should_parse() {
        // Valid humantime strings are parsed into the corresponding Durations.
        let mut config = test_config();
        config.poll_interval = Some("5s".to_string());
        config.retry_delay = Some("2s".to_string());
        let source = MySqlSource::new(1, config, None);
        assert_eq!(source.poll_interval, Duration::from_secs(5));
        assert_eq!(source.retry_delay, Duration::from_secs(2));
    }

    #[test]
    fn given_invalid_or_missing_cadence_should_fall_back_to_defaults() {
        // `new` cannot fail, so it falls back to the defaults and `open` refuses the
        // unparsable value.
        let mut config = test_config();
        config.poll_interval = Some("not-a-duration".to_string());
        config.retry_delay = None;
        let source = MySqlSource::new(1, config, None);
        assert_eq!(source.poll_interval, Duration::from_secs(10));
        assert_eq!(source.retry_delay, Duration::from_secs(1));
    }

    #[tokio::test]
    async fn given_maximum_retries_should_still_retry() {
        let calls = AtomicU32::new(0);

        let result = with_retry(
            || async {
                if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                    Err(sqlx::Error::PoolTimedOut)
                } else {
                    Ok(())
                }
            },
            u32::MAX,
            Duration::ZERO,
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn given_max_retries_should_cap_total_attempts_at_least_once() {
        for (max_retries, expected_calls) in [(0, 1), (1, 1), (3, 3)] {
            let calls = AtomicU32::new(0);

            let result: Result<(), Error> = with_retry(
                || async {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Err(sqlx::Error::PoolTimedOut)
                },
                max_retries,
                Duration::ZERO,
            )
            .await;

            assert!(matches!(result, Err(Error::Connection(_))));
            assert_eq!(
                calls.load(Ordering::Relaxed),
                expected_calls,
                "max_retries = {max_retries}"
            );
        }
    }

    #[test]
    fn given_pool_errors_should_classify_transience() {
        // A pool timeout is worth retrying (likely transient contention); a
        // closed pool is terminal and must not be retried.
        assert!(is_transient_error(&sqlx::Error::PoolTimedOut));
        assert!(!is_transient_error(&sqlx::Error::PoolClosed));
    }

    #[test]
    fn given_same_table_and_key_should_produce_same_message_id() {
        // The whole point of the deterministic id: a row replayed after a
        // restart must hash to the same message id so downstream can dedup it.
        let source = identity("server-a", "db");
        assert_eq!(
            message_id(&source, "users", &["42"]),
            message_id(&source, "users", &["42"])
        );
    }

    #[test]
    fn given_different_key_or_table_should_produce_different_message_id() {
        // Distinct rows (different key, or same key in a different table) must
        // not collide, or dedup would drop genuinely different messages.
        let source = identity("server-a", "db");
        assert_ne!(
            message_id(&source, "users", &["42"]),
            message_id(&source, "users", &["43"])
        );
        assert_ne!(
            message_id(&source, "users", &["42"]),
            message_id(&source, "orders", &["42"])
        );
    }

    #[test]
    fn given_same_table_and_key_in_another_source_should_produce_different_message_id() {
        let id = message_id(&identity("server-a", "db"), "users", &["42"]);

        assert_ne!(
            id,
            message_id(&identity("server-b", "db"), "users", &["42"])
        );
        assert_ne!(
            id,
            message_id(&identity("server-a", "other"), "users", &["42"])
        );
    }

    #[test]
    fn given_nul_inside_a_key_or_tracking_value_should_not_collide() {
        let source = identity("server-a", "db");

        assert_ne!(
            message_id(&source, "users", &["a\0b", "c"]),
            message_id(&source, "users", &["a", "b\0c"])
        );
    }

    #[test]
    fn given_no_key_should_still_yield_an_id() {
        // The contract-unreachable fallback must return an id rather than
        // panic; it is random, so we only assert it produces a value.
        let _: u128 = message_id(&identity("server-a", "db"), "users", &[]);
    }

    #[test]
    fn given_cleanup_column_of_the_configured_table_should_be_accepted() {
        for (origin, ignore_case) in [
            (("shop.users", "id"), false),
            (("shop.users", "ID"), false),
            (("Shop.Users", "id"), true),
        ] {
            let result = ensure_cleanup_column_origin(
                "primary_key_column",
                "id",
                Some(origin),
                "shop.users",
                ignore_case,
            );
            assert!(result.is_ok(), "{origin:?} is the table's own column");
        }
    }

    #[test]
    fn given_cleanup_column_from_elsewhere_should_be_rejected() {
        for (origin, named) in [
            (Some(("shop.customers", "id")), "shop.customers"),
            (Some(("other.users", "id")), "other.users"),
            (Some(("users", "id")), "'users'"),
            (Some(("shop.Users", "id")), "shop.Users"),
            (Some(("shop.users", "seq")), "column 'seq'"),
            (None, "an expression"),
        ] {
            let result = ensure_cleanup_column_origin(
                "primary_key_column",
                "id",
                origin,
                "shop.users",
                false,
            );
            assert!(
                matches!(
                    &result,
                    Err(FetchError::ForeignCleanupColumn(reason)) if reason.contains(named)
                ),
                "{origin:?} should be rejected and named in the error"
            );
        }
    }

    #[test]
    fn given_row_should_serialize_its_columns_in_order_inside_the_envelope() {
        let data = ColumnValues(vec![
            ("name", serde_json::json!("John")),
            ("id", serde_json::json!(7)),
        ]);
        assert_eq!(
            serde_json::to_string(&data).unwrap(),
            r#"{"name":"John","id":7}"#
        );

        let record = DatabaseRecord {
            table_name: "users",
            operation_type: "SELECT",
            timestamp: Utc::now(),
            data,
            old_data: None,
        };
        let json: serde_json::Value =
            serde_json::from_slice(&serde_json::to_vec(&record).unwrap()).unwrap();
        assert_eq!(json["table_name"], "users");
        assert_eq!(json["operation_type"], "SELECT");
        assert_eq!(json["data"]["id"], 7);
        assert!(json["old_data"].is_null());
    }

    #[test]
    fn given_produced_row_should_stamp_timestamps_in_microseconds() {
        let before = Utc::now().timestamp_micros().cast_unsigned();
        let source = identity("server-a", "db");
        let config = RowProcessingConfig {
            source: &source,
            table: "users",
            full_table_name: "shop.users",
            tracking_column: "id",
            pk_column: "id",
            payload_format: PayloadFormat::Json,
            payload_col: "",
            snake_case_columns: false,
            include_metadata: true,
            cleanup: false,
        };
        let row = build_processed_row(&config, b"{}".to_vec(), Some("1".to_owned()), None);
        let after = Utc::now().timestamp_micros().cast_unsigned();

        let timestamp = row.message.timestamp.expect("timestamp should be set");
        let origin_timestamp = row
            .message
            .origin_timestamp
            .expect("origin timestamp should be set");
        assert_eq!(timestamp, origin_timestamp);
        assert!(
            (before..=after).contains(&timestamp),
            "timestamp {timestamp} is outside the micros range [{before}, {after}]"
        );
    }

    fn run_guard(
        tracking_column: &str,
        kind: OffsetKind,
        values: &[&str],
    ) -> Result<Option<String>, String> {
        resume_guard(tracking_column, kind, None, values)
    }

    /// Drives the guard as a poll would, resuming from `cursor`. The violation is
    /// flattened to a string tagged with its variant so a test can assert which of
    /// the two it got.
    fn resume_guard(
        tracking_column: &str,
        kind: OffsetKind,
        cursor: Option<&str>,
        values: &[&str],
    ) -> Result<Option<String>, String> {
        let mut guard = OrderingGuard::new(
            tracking_column,
            kind,
            true,
            cursor.map(str::to_string),
            false,
        );
        for value in values {
            guard
                .accept((*value).to_string())
                .map_err(|violation| match violation {
                    OrderingViolation::WithinBatch(reason) => format!("within_batch: {reason}"),
                    OrderingViolation::BelowCursor(reason) => format!("below_cursor: {reason}"),
                })?;
        }
        Ok(guard.into_cursor())
    }

    #[test]
    fn given_numeric_offsets_should_compare_numerically_not_lexically() {
        // The regression that would break every integer tracking column: "9" sorts
        // after "10" lexically, so a string compare would flag a correctly ordered
        // batch as a violation.
        assert_eq!(compare_offsets_numeric("9", "10"), Some(CmpOrdering::Less));
        assert_eq!(
            compare_offsets_numeric("100", "99"),
            Some(CmpOrdering::Greater)
        );
        assert_eq!(compare_offsets_numeric("7", "7"), Some(CmpOrdering::Equal));
        assert_eq!(compare_offsets_numeric("-5", "3"), Some(CmpOrdering::Less));
    }

    #[test]
    fn given_bigint_unsigned_offsets_should_compare_without_precision_loss() {
        // Values above i64::MAX must take the u64 branch; f64 cannot distinguish
        // adjacent integers up there and would report them equal.
        assert_eq!(
            compare_offsets_numeric("18446744073709551614", "18446744073709551615"),
            Some(CmpOrdering::Less)
        );
    }

    #[test]
    fn given_decimals_beyond_f64_precision_should_report_decrease() {
        assert!(offset_decreased(
            "9007199254740993.00",
            "9007199254740992.00",
            OffsetKind::Numeric
        ));
    }

    #[test]
    fn given_non_integer_numeric_offsets_should_compare_by_value() {
        // A DECIMAL or FLOAT tracking column still orders numerically.
        assert_eq!(
            compare_offsets_numeric("1.5", "10.25"),
            Some(CmpOrdering::Less)
        );
        assert_eq!(compare_offsets_numeric("abc", "10"), None);
    }

    #[test]
    fn given_case_only_difference_should_not_report_decrease() {
        // The server-side collation is unknown: utf8mb4_0900_ai_ci orders 'a'
        // before 'B', utf8mb4_bin orders 'B' first. Neither ordering may disable a
        // table, so a pair the two comparisons disagree on is allowed through.
        assert!(!offset_decreased("B", "a", OffsetKind::Lexical));
        assert!(!offset_decreased("a", "B", OffsetKind::Lexical));
    }

    #[test]
    fn given_unambiguously_reversed_strings_should_report_decrease() {
        // Both comparisons agree, so this is a real reversal regardless of collation.
        assert!(offset_decreased("zebra", "apple", OffsetKind::Lexical));
        assert!(!offset_decreased("apple", "zebra", OffsetKind::Lexical));
    }

    #[test]
    fn given_non_ascii_values_should_not_report_decrease() {
        // Accent-insensitive collations order 'é' before 'f' while its bytes do not,
        // so non-ASCII pairs are ambiguous and must never disable a table.
        assert!(!offset_decreased("é", "f", OffsetKind::Lexical));
    }

    #[test]
    fn given_string_typed_tracking_column_should_accept_mysql_lexical_order() {
        // The regression a purely numeric comparison would cause: on a VARCHAR
        // column MySQL's ORDER BY ASC really does return "10" before "5", so
        // treating that as a decrease would disable a healthy table on the default
        // polling path.
        assert!(!offset_decreased("10", "5", OffsetKind::Lexical));
        assert!(run_guard("id", OffsetKind::Lexical, &["10", "5"]).is_ok());
    }

    #[test]
    fn given_numeric_typed_tracking_column_should_reject_lexically_ordered_rows() {
        // The mirror case: on an INT column "10" then "5" is a genuine decrease.
        assert!(offset_decreased("10", "5", OffsetKind::Numeric));
        assert!(run_guard("id", OffsetKind::Numeric, &["10", "5"]).is_err());
    }

    #[test]
    fn given_unresolved_column_type_should_reject_only_unambiguous_decreases() {
        // Without the column's SQL type, only a pair that decreases under both
        // readings may disable a table. ("100", "99") decreases numerically but
        // increases lexically, so it is allowed through.
        assert!(offset_decreased("30", "20", OffsetKind::Unknown));
        assert!(!offset_decreased("100", "99", OffsetKind::Unknown));
        assert!(offset_decreased("zebra", "apple", OffsetKind::Unknown));
    }

    #[test]
    fn given_data_type_should_map_to_mysql_sort_order() {
        // information_schema data types decide how MySQL sorted the column.
        for numeric in ["int", "BIGINT", "tinyint", "decimal", "double", "year"] {
            assert_eq!(
                offset_kind_for_data_type(numeric),
                OffsetKind::Numeric,
                "{numeric} should sort numerically"
            );
        }
        for lexical in ["varchar", "char", "text", "datetime", "timestamp", "date"] {
            assert_eq!(
                offset_kind_for_data_type(lexical),
                OffsetKind::Lexical,
                "{lexical} should sort by collation"
            );
        }
    }

    #[test]
    fn given_declared_type_without_a_usable_cursor_should_be_rejected() {
        // Each family for a different reason: no scalar form at all, a domain too small
        // to hold one value per row, base64 text that does not order like the bytes it
        // stands for, labels MySQL sorts by declaration index instead, and a TIME that
        // is a repeating time of day or a duration unrelated to insertion. The whole
        // `data_type` decides it, so a `tinyint(1) unsigned` that MariaDB reports with
        // its width and MySQL 8.0.19+ reports without one is rejected either way.
        for data_type in [
            "json",
            "tinyint",
            "TINYINT",
            "binary",
            "varbinary",
            "blob",
            "longblob",
            "enum",
            "set",
            "time",
            "TIME",
        ] {
            assert!(
                unusable_tracking_type(data_type).is_some(),
                "{data_type} cannot carry a cursor and must be rejected"
            );
        }
    }

    #[test]
    fn given_declared_type_with_a_usable_cursor_should_be_accepted() {
        for data_type in [
            "int",
            "bigint",
            "smallint",
            "varchar",
            "timestamp",
            "datetime",
            "date",
            "decimal",
        ] {
            assert_eq!(
                unusable_tracking_type(data_type),
                None,
                "{data_type} should be accepted as a tracking column"
            );
        }
    }

    #[test]
    fn given_a_batch_whose_values_decrease_should_be_rejected() {
        // The guard reads the values, never the SQL, so a query whose result order
        // cannot be judged from its text - an ORDER BY confined to a derived table or
        // a CTE, a window clause, an ordering by some other column - is caught here
        // whenever it does return decreasing values, and left alone when it does not.
        let batches: &[(&str, &[&str])] = &[
            ("decreasing from the first pair", &["30", "20", "10"]),
            ("decreasing only at the last pair", &["10", "30", "20"]),
            ("two rows, the second below the first", &["2", "1"]),
        ];

        for (batch, values) in batches {
            let result = run_guard("id", OffsetKind::Numeric, values);
            assert!(result.is_err(), "expected rows to be rejected: {batch}");
        }
    }

    #[test]
    fn given_a_batch_whose_values_never_decrease_should_be_accepted() {
        // The mirror of the above: none of these may be rejected, or a working
        // deployment would be disabled.
        let batches: &[(&str, &[&str])] = &[
            ("ascending", &["10", "20", "30"]),
            (
                "ascending across the 9 to 10 lexical boundary",
                &["8", "9", "10", "11"],
            ),
            (
                "duplicate tracking values inside one batch",
                &["5", "5", "5"],
            ),
            ("single row", &["42"]),
        ];

        for (batch, values) in batches {
            let result = run_guard("id", OffsetKind::Numeric, values);
            assert!(result.is_ok(), "expected rows to be accepted: {batch}");
        }

        // Collation-ordered columns, where MySQL's ascending order is lexical.
        let lexical_batches: &[(&str, &[&str])] = &[
            (
                "timestamp tracking column ascending",
                &["2024-01-15T10:30:00Z", "2024-01-15T10:31:00Z"],
            ),
            (
                "string tracking column ascending",
                &["alpha", "beta", "gamma"],
            ),
            (
                "numeric-looking values in a VARCHAR column, ordered by collation",
                &["1", "10", "100", "2"],
            ),
        ];

        for (batch, values) in lexical_batches {
            let result = run_guard("id", OffsetKind::Lexical, values);
            assert!(result.is_ok(), "expected rows to be accepted: {batch}");
        }
    }

    #[test]
    fn given_accepted_batch_should_use_last_row_as_cursor() {
        // With ordering enforced the last row's value is the maximum, which is what
        // makes the existing last-row-wins cursor correct.
        assert_eq!(
            run_guard("id", OffsetKind::Numeric, &["10", "20", "30"]).unwrap(),
            Some("30".to_string())
        );
    }

    #[test]
    fn given_empty_batch_should_yield_no_cursor() {
        // An idle poll must leave the stored offset untouched.
        assert_eq!(run_guard("id", OffsetKind::Numeric, &[]).unwrap(), None);
    }

    #[test]
    fn given_a_single_row_below_its_resume_cursor_should_be_rejected() {
        // The only pair a one-row batch offers is the row against the cursor it
        // resumed from, so that is the whole of what the seed adds: a row reaching
        // behind the cursor. A row above it is indistinguishable from progress, which
        // is why a DESC query filtered on $offset walks past at batch_size=1.
        assert!(run_guard("id", OffsetKind::Numeric, &["30"]).is_ok());
        assert!(resume_guard("id", OffsetKind::Numeric, Some("30"), &["40"]).is_ok());
        let error = resume_guard("id", OffsetKind::Numeric, Some("30"), &["20"]).unwrap_err();
        assert!(error.starts_with("below_cursor:"), "{error}");
    }

    #[test]
    fn given_timestamp_tracking_value_should_render_a_cursor_without_a_zone_suffix() {
        // chrono renders DateTime<Utc> as "... UTC", which MySQL accepts only by
        // prefix-parsing and warns is a deprecated delimiter. Fixed-width fractional
        // digits keep the collation comparison the cursor is ordered by agreeing with
        // the instants.
        let whole_second = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let fractional = DateTime::from_timestamp(1_700_000_000, 500_000_000).unwrap();
        assert_eq!(timestamp_cursor(whole_second), "2023-11-14 22:13:20.000000");
        assert_eq!(timestamp_cursor(fractional), "2023-11-14 22:13:20.500000");
        assert!(!offset_decreased(
            &timestamp_cursor(whole_second),
            &timestamp_cursor(fractional),
            OffsetKind::Lexical
        ));
        assert!(offset_decreased(
            &timestamp_cursor(fractional),
            &timestamp_cursor(whole_second),
            OffsetKind::Lexical
        ));
    }

    #[test]
    fn given_batch_opening_below_its_cursor_should_report_regression_not_disorder() {
        // Ascending within the batch, but the batch reaches behind the offset it
        // resumed from. That is a different fault from a misordered query and must
        // not latch the table off.
        let error = resume_guard("id", OffsetKind::Numeric, Some("30"), &["15", "25"]).unwrap_err();
        assert!(error.starts_with("below_cursor:"), "{error}");

        // Disorder inside the batch stays the latching variant even when resumed.
        let disorder =
            resume_guard("id", OffsetKind::Numeric, Some("10"), &["30", "20"]).unwrap_err();
        assert!(disorder.starts_with("within_batch:"), "{disorder}");
    }

    #[test]
    fn given_batch_resuming_at_its_cursor_should_accept_rows() {
        // A query filtering with >= legitimately re-reads the boundary row, and
        // equality is not a decrease.
        assert_eq!(
            resume_guard("id", OffsetKind::Numeric, Some("30"), &["30", "40"]).unwrap(),
            Some("40".to_string())
        );
    }

    #[test]
    fn given_delivered_cursor_row_returned_again_should_skip_it() {
        let guard = OrderingGuard::new(
            "id",
            OffsetKind::Numeric,
            true,
            Some("30".to_string()),
            true,
        );

        assert!(guard.repeats_delivered_cursor("30"));
        assert!(!guard.repeats_delivered_cursor("40"));
        assert_eq!(guard.into_cursor(), None, "an idle poll saves nothing");
    }

    #[test]
    fn given_initial_offset_row_or_a_later_equal_value_should_be_published() {
        // A row at initial_offset was never delivered.
        let initial = OrderingGuard::new(
            "id",
            OffsetKind::Numeric,
            true,
            Some("30".to_string()),
            false,
        );
        assert!(!initial.repeats_delivered_cursor("30"));

        let mut delivered = OrderingGuard::new(
            "id",
            OffsetKind::Numeric,
            true,
            Some("30".to_string()),
            true,
        );
        assert!(delivered.accept("40".to_string()).is_ok());
        assert!(!delivered.repeats_delivered_cursor("40"));
        // `30.0` is not how the cursor row renders, so it is another row.
        let fresh = OrderingGuard::new(
            "id",
            OffsetKind::Numeric,
            true,
            Some("30".to_string()),
            true,
        );
        assert!(!fresh.repeats_delivered_cursor("30.0"));
    }

    #[test]
    fn given_payload_above_the_iggy_limit_should_be_refused_naming_the_row() {
        let limit = MAX_PAYLOAD_SIZE as usize;
        assert!(!exceeds_payload_limit(limit));
        assert!(exceeds_payload_limit(limit + 1));

        let FetchError::OversizedPayload(reason) = oversized_payload(limit + 1, "42") else {
            panic!("expected an oversized-payload error");
        };
        assert!(reason.contains("pk 42"), "{reason}");
    }

    #[test]
    fn given_empty_batch_should_not_rewrite_the_cursor_it_resumed_from() {
        // An idle poll must leave the stored offset untouched rather than
        // re-persisting the seed as though it were this batch's maximum.
        assert_eq!(
            resume_guard("id", OffsetKind::Numeric, Some("30"), &[]).unwrap(),
            None
        );
    }

    #[test]
    fn given_result_set_type_should_resolve_comparison_order() {
        // Types come off the result set as sqlx names, which carry the unsigned
        // widths that information_schema reports as a separate column.
        for numeric in ["INT", "BIGINT UNSIGNED", "DECIMAL", "YEAR", "BIT"] {
            assert_eq!(
                offset_kind_for_type_name(numeric),
                OffsetKind::Numeric,
                "{numeric} should sort numerically"
            );
        }
        for lexical in ["VARCHAR", "TEXT", "DATETIME", "TIMESTAMP"] {
            assert_eq!(
                offset_kind_for_type_name(lexical),
                OffsetKind::Lexical,
                "{lexical} should sort by collation"
            );
        }
        // No usable cursor comes out of these, so they get no claimed order: the first
        // three yield no scalar at all, ENUM/SET sort by declaration index rather than
        // by the labels that reach the connector, and binary values are compared as
        // base64, which does not order the way their bytes do.
        for unknown in [
            "BOOLEAN",
            "JSON",
            "NULL",
            "GEOMETRY",
            "ENUM",
            "SET",
            "BINARY",
            "VARBINARY",
            "BLOB",
            "LONGBLOB",
        ] {
            assert_eq!(
                offset_kind_for_type_name(unknown),
                OffsetKind::Unknown,
                "{unknown} should not claim an order"
            );
        }
    }

    #[test]
    fn given_spatial_or_vector_type_should_have_no_native_decoder() {
        for fallback in ["GEOMETRY", "VECTOR"] {
            assert!(!has_native_decoder(fallback), "{fallback}");
        }
        for native in [
            "INT",
            "BIGINT UNSIGNED",
            "VARCHAR",
            "BLOB",
            "JSON",
            "TIMESTAMP",
        ] {
            assert!(has_native_decoder(native), "{native}");
        }
    }

    fn fallback(column: &str, type_name: &str) -> (String, String) {
        (column.to_string(), type_name.to_string())
    }

    #[tokio::test]
    async fn given_same_fallback_column_in_every_batch_should_report_it_once() {
        let source = MySqlSource::new(1, test_config(), None);
        let columns = [fallback("location", "GEOMETRY")];

        source.report_fallback_columns("users", &columns).await;
        source.report_fallback_columns("users", &columns).await;
        source.report_fallback_columns("orders", &columns).await;

        assert_eq!(source.reported_fallback_columns.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn given_fallback_column_whose_type_changed_should_report_it_again() {
        let source = MySqlSource::new(1, test_config(), None);

        source
            .report_fallback_columns("users", &[fallback("location", "GEOMETRY")])
            .await;
        source
            .report_fallback_columns("users", &[fallback("location", "VECTOR")])
            .await;

        let reported = source.reported_fallback_columns.lock().await.clone();
        assert_eq!(reported.len(), 2);
        assert!(reported.contains(&(
            "users".to_string(),
            "location".to_string(),
            "VECTOR".to_string()
        )));
    }

    #[test]
    fn given_computed_tracking_column_typed_by_the_result_set_should_reject_descending_rows() {
        // The case information_schema cannot answer: a custom_query aliasing a
        // computed column. Left Unknown, ("100", "99") passes because the two
        // readings disagree; typed Numeric from the result set, it is caught.
        assert!(!offset_decreased("100", "99", OffsetKind::Unknown));
        assert_eq!(offset_kind_for_type_name("BIGINT"), OffsetKind::Numeric);
        assert!(run_guard("tracking_id", OffsetKind::Numeric, &["100", "99"]).is_err());
    }

    #[test]
    fn given_ordering_violation_should_name_column_and_both_values() {
        // The operator has to be able to fix the query from the log line alone.
        let error = run_guard("updated_at", OffsetKind::Numeric, &["30", "20"]).unwrap_err();
        assert!(error.contains("updated_at"));
        assert!(error.contains("'30'"));
        assert!(error.contains("'20'"));
    }

    #[test]
    fn given_result_set_projecting_the_tracking_column_should_accept_the_batch() {
        assert!(ensure_tracking_column_projected(["id", "name"], "id").is_ok());
    }

    #[test]
    fn given_result_set_without_the_tracking_column_should_reject_the_batch() {
        // The replay loop this closes: no column means no row yields a cursor, so
        // every poll re-publishes the same rows and the offset never moves.
        let error = ensure_tracking_column_projected(["row_id", "name"], "id")
            .expect_err("a result set missing the tracking column must not produce a batch");
        assert!(matches!(error, FetchError::MissingTrackingColumn(_)));
    }

    #[test]
    fn given_case_mismatched_tracking_column_should_accept_the_batch() {
        // MySQL matches column identifiers case-insensitively, and so does the
        // information_schema probe at open(), so `tracking_column = "ID"` against a
        // column declared `id` starts up. An exact match here would then disable the
        // table on every poll, telling the operator to fix an alias that never existed.
        assert!(ensure_tracking_column_projected(["id", "name"], "ID").is_ok());
        assert!(ensure_tracking_column_projected(["ID", "name"], "id").is_ok());
    }

    #[test]
    fn given_aliased_tracking_column_should_reject_the_batch() {
        // `SELECT id AS row_id` projects `row_id`. The alias is what the result set
        // carries, so matching on the underlying column name would be wrong.
        assert!(ensure_tracking_column_projected(["row_id"], "id").is_err());
    }

    #[test]
    fn given_missing_tracking_column_should_name_it_and_the_projected_columns() {
        // Both halves of the fix are in the message: what was looked for, and what
        // the query actually returned.
        let FetchError::MissingTrackingColumn(reason) =
            ensure_tracking_column_projected(["row_id", "payload"], "id").unwrap_err()
        else {
            panic!("expected a missing-tracking-column violation");
        };
        assert!(reason.contains("'id'"), "{reason}");
        assert!(reason.contains("row_id, payload"), "{reason}");
    }

    #[test]
    fn given_unusable_tracking_value_should_name_the_column_and_the_row() {
        // A single bad row stalls the table, so the log has to identify which one.
        let FetchError::UnusableTrackingValue(reason) = unusable_tracking_value("updated_at", "42")
        else {
            panic!("expected an unusable-tracking-value violation");
        };
        assert!(reason.contains("updated_at"), "{reason}");
        assert!(reason.contains("42"), "{reason}");
    }

    fn config_with_offset(
        initial_offset: &serde_json::Value,
    ) -> serde_json::Result<MySqlSourceConfig> {
        serde_json::from_value(serde_json::json!({
            "connection_string": "mysql://localhost/db",
            "tables": ["users"],
            "initial_offset": initial_offset,
        }))
    }

    #[test]
    fn given_integer_initial_offset_should_read_it_as_its_decimal_string() {
        for (value, expected) in [
            (serde_json::json!(0), "0"),
            (serde_json::json!(-5), "-5"),
            (serde_json::json!(u64::MAX), "18446744073709551615"),
        ] {
            let config = config_with_offset(&value).expect("an integer offset is accepted");
            assert_eq!(config.initial_offset.as_deref(), Some(expected));
        }
    }

    #[test]
    fn given_string_initial_offset_should_keep_it_as_written() {
        for value in ["0007", "2024-01-01 00:00:00", "1.50"] {
            let config = config_with_offset(&serde_json::json!(value)).expect("a string is kept");
            assert_eq!(config.initial_offset.as_deref(), Some(value));
        }
        let config = config_with_offset(&serde_json::Value::Null).expect("null means unset");
        assert_eq!(config.initial_offset, None);
    }

    #[test]
    fn given_float_initial_offset_should_be_refused() {
        let error = config_with_offset(&serde_json::json!(1.5)).expect_err("1.50 became 1.5");
        assert!(error.to_string().contains("config file"), "{error}");
    }

    #[test]
    fn given_offset_filtered_custom_query_without_order_by_should_fail_open() {
        // The cursor is the last row's tracking value, which is only the batch maximum
        // when the rows arrive ascending. Nothing downstream can recover the rows an
        // unordered batch skipped, so this cannot be left to the guard.
        let source = MySqlSource::new(1, test_config(), None);
        let result =
            source.validate_custom_query("SELECT * FROM $table WHERE id > $offset LIMIT $limit");
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("ORDER BY")),
            "expected an InvalidConfigValue naming ORDER BY, got {result:?}"
        );
    }

    #[test]
    fn given_order_by_split_across_lines_should_satisfy_the_check() {
        // The check hard-fails, so how the clause is wrapped and indented must not
        // decide whether the connector starts.
        let source = MySqlSource::new(1, test_config(), None);
        let result = source.validate_custom_query(
            "SELECT * FROM $table\n  WHERE id > $offset\n  ORDER\n    BY id\n  LIMIT $limit",
        );
        assert!(result.is_ok(), "got {result:?}");
    }

    #[test]
    fn given_custom_query_without_offset_or_a_consuming_mode_should_fail_open() {
        // Nothing limits such a poll: the offset is written but never read back, so
        // the same rows are republished on every cycle forever.
        let source = MySqlSource::new(1, test_config(), None);
        let result = source.validate_custom_query("SELECT * FROM $table WHERE status = 'new'");
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("$offset")),
            "expected an InvalidConfigValue naming $offset, got {result:?}"
        );
    }

    #[test]
    fn given_custom_query_without_offset_should_pass_when_rows_are_consumed() {
        // delete_after_read and processed_column both take the rows out of the next
        // poll's result set, which is what $offset would otherwise have done.
        let mut deleting = test_config();
        deleting.delete_after_read = Some(true);
        let mut marking = test_config();
        marking.processed_column = Some("is_processed".to_string());

        for (config, query) in [
            (
                deleting,
                "SELECT * FROM $table WHERE status = 'new' ORDER BY id",
            ),
            (
                marking,
                "SELECT * FROM $table WHERE IS_PROCESSED = FALSE ORDER BY id",
            ),
        ] {
            let source = MySqlSource::new(1, config, None);
            let result = source.validate_custom_query(query);
            assert!(result.is_ok(), "got {result:?}");
        }
    }

    #[test]
    fn given_queue_custom_query_that_never_names_processed_column_should_fail_open() {
        // The connector adds no processed_column filter to a custom_query, so this
        // one would publish the same rows on every poll.
        let mut config = test_config();
        config.processed_column = Some("is_processed".to_string());
        let source = MySqlSource::new(1, config, None);

        let result =
            source.validate_custom_query("SELECT * FROM $table WHERE status = 'new' ORDER BY id");
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("is_processed")),
            "expected an InvalidConfigValue naming is_processed, got {result:?}"
        );
    }

    #[test]
    fn given_queue_custom_query_without_order_by_should_fail_open() {
        // The cleanup bound is the last row's tracking value too, so a queue query
        // needs the order as much as an $offset one.
        let mut config = test_config();
        config.processed_column = Some("is_processed".to_string());
        let source = MySqlSource::new(1, config, None);
        let result = source
            .validate_custom_query("SELECT * FROM $table WHERE NOT is_processed LIMIT $limit");
        assert!(
            matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("ORDER BY")),
            "expected an InvalidConfigValue naming ORDER BY, got {result:?}"
        );
    }

    #[test]
    fn given_custom_query_that_is_not_a_read_should_fail_open() {
        // The query re-executes once per table on every poll for the life of the
        // process, so a mistyped statement that writes runs forever.
        let source = MySqlSource::new(1, test_config(), None);
        for query in [
            "DELETE FROM $table WHERE id IN (SELECT id FROM stale) ORDER BY id",
            "INSERT INTO archive SELECT * FROM $table WHERE id > $offset ORDER BY id",
            "UPDATE $table SET flag = 1 WHERE id > $offset ORDER BY id",
        ] {
            let result = source.validate_custom_query(query);
            assert!(
                matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("must be a read")),
                "expected an InvalidConfigValue for {query}, got {result:?}"
            );
        }
    }

    #[test]
    fn given_read_statement_shapes_should_pass_the_leading_token_check() {
        // Comments and a parenthesized union are all legitimate ways to open a read,
        // and the check hard-fails, so none of them may be mistaken for a write.
        let source = MySqlSource::new(1, test_config(), None);
        for query in [
            "  \n SELECT * FROM $table WHERE id > $offset ORDER BY id",
            "-- resume from the cursor\nSELECT * FROM $table WHERE id > $offset ORDER BY id",
            "# resume from the cursor\nSELECT * FROM $table WHERE id > $offset ORDER BY id",
            "/* resume from\n the cursor */ SELECT * FROM $table WHERE id > $offset ORDER BY id",
            "WITH recent AS (SELECT * FROM $table WHERE id > $offset) \
             SELECT * FROM recent ORDER BY id",
            "(SELECT * FROM $table WHERE id > $offset) UNION (SELECT * FROM $table WHERE id > \
             $offset) ORDER BY id",
        ] {
            let result = source.validate_custom_query(query);
            assert!(result.is_ok(), "expected {query} to pass, got {result:?}");
        }
    }

    #[test]
    fn given_a_query_that_is_only_comments_should_fail_open() {
        // An unterminated block comment leaves no statement at all, which MySQL would
        // reject on the first poll rather than at startup.
        let source = MySqlSource::new(1, test_config(), None);
        for query in ["   ", "-- nothing here", "/* never closed"] {
            let result = source.validate_custom_query(query);
            assert!(
                matches!(result, Err(Error::InvalidConfigValue(ref message)) if message.contains("no statement")),
                "expected an InvalidConfigValue for {query:?}, got {result:?}"
            );
        }
    }
}
