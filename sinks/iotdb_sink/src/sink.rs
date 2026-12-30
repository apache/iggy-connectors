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

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::Serialize;
use serde_json::Value as JsonValue;
use tracing::{debug, info};

use crate::config::{IotdbSinkConfig, Settings, TimestampPrecision};
use crate::mapping::{build_tablets, map_messages};
use crate::precision::ServerPrecision;
use crate::schema::{TableLayout, TableSchema};

const REST_PING_PATH: &str = "/ping";
const REST_TABLE_QUERY_PATH: &str = "/rest/table/v1/query";
const REST_TABLE_INSERT_PATH: &str = "/rest/table/v1/insertTablet";
const TRANSIENT_SERVER_CODES: [i64; 6] = [602, 606, 712, 1701, 1704, 1705];
const AUTH_ERROR_CODES: [i64; 4] = [800, 801, 802, 804];
const AUTH_ERROR_STATUSES: [u16; 6] = [401, 403, 800, 801, 802, 804];

/// Writes JSON message batches to an existing Apache `IoTDB` table through REST.
#[derive(Debug)]
pub struct IotdbSink {
    id: u32,
    config: IotdbSinkConfig,
    state: Option<OpenState>,
}

struct OpenState {
    client: RestClient,
    database: String,
    layout: TableLayout,
    precision: ServerPrecision,
    batch_size: usize,
    verbose: bool,
}

impl fmt::Debug for OpenState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OpenState")
            .field("database", &self.database)
            .field("layout", &self.layout)
            .field("precision", &self.precision)
            .field("batch_size", &self.batch_size)
            .field("verbose", &self.verbose)
            .finish_non_exhaustive()
    }
}

struct RestClient {
    client: reqwest::Client,
    base_url: String,
}

struct QueryResult {
    columns: Vec<String>,
    rows: Vec<Vec<JsonValue>>,
}

impl QueryResult {
    fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
    }
}

#[derive(Debug)]
enum RestError {
    Transport(String),
    Status {
        status: u16,
        code: Option<i64>,
        message: String,
    },
    Protocol(String),
}

impl RestError {
    fn is_auth(&self) -> bool {
        match self {
            Self::Status { status, code, .. } => {
                AUTH_ERROR_STATUSES.contains(status)
                    || code
                        .as_ref()
                        .is_some_and(|code| AUTH_ERROR_CODES.contains(code))
            }
            Self::Transport(_) | Self::Protocol(_) => false,
        }
    }

    fn is_transient(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Protocol(_) => false,
            Self::Status { status, code, .. } => {
                code.as_ref()
                    .is_some_and(|code| TRANSIENT_SERVER_CODES.contains(code))
                    || matches!(*status, 429 | 503)
                    || (code.is_none() && *status >= 500)
            }
        }
    }

    fn into_sdk_error(self) -> Error {
        let auth = self.is_auth();
        let transient = self.is_transient();
        match self {
            Self::Transport(message) => {
                Error::Connection(format!("IoTDB REST request failed: {message}"))
            }
            Self::Protocol(message) => {
                Error::PermanentHttpError(format!("IoTDB REST response error: {message}"))
            }
            Self::Status {
                status,
                code,
                message,
            } => {
                let detail = code.map_or_else(
                    || format!("HTTP {status}: {message}"),
                    |code| format!("HTTP {status}, IoTDB code {code}: {message}"),
                );
                if auth {
                    Error::PermanentHttpError(format!("IoTDB authentication failed: {detail}"))
                } else if transient {
                    Error::CannotStoreData(format!("IoTDB REST error: {detail}"))
                } else {
                    Error::PermanentHttpError(format!("IoTDB REST error: {detail}"))
                }
            }
        }
    }
}

impl fmt::Display for RestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(message) => write!(formatter, "transport error: {message}"),
            Self::Protocol(message) => write!(formatter, "unexpected response: {message}"),
            Self::Status {
                status,
                code,
                message,
            } => match code {
                Some(code) => {
                    write!(formatter, "HTTP {status}, IoTDB code {code}: {message}")
                }
                None => write!(formatter, "HTTP {status}: {message}"),
            },
        }
    }
}

#[derive(Serialize)]
struct QueryRequest<'a> {
    database: &'a str,
    sql: &'a str,
}

#[derive(Serialize)]
struct InsertTabletRequest<'a> {
    database: &'a str,
    table: &'a str,
    column_names: &'a [String],
    column_categories: &'a [&'static str],
    data_types: &'a [&'static str],
    timestamps: &'a [i64],
    values: &'a [Vec<JsonValue>],
}

impl IotdbSink {
    /// Creates a sink that opens its `IoTDB` REST client on [`Sink::open`].
    #[must_use]
    pub const fn new(id: u32, config: IotdbSinkConfig) -> Self {
        Self {
            id,
            config,
            state: None,
        }
    }
}

#[async_trait::async_trait]
impl Sink for IotdbSink {
    async fn open(&mut self) -> Result<(), Error> {
        if self.state.is_some() {
            return Err(Error::InvalidState);
        }
        let settings = Settings::from_config(&self.config)?;
        let database = settings.database.clone();
        let table = settings.table.clone();
        info!(
            "Opening IoTDB sink connector with ID: {}. Target: {database}.{table}",
            self.id
        );
        let client = build_rest_client(&settings).await?;
        let ping = client
            .get_json(REST_PING_PATH)
            .await
            .map_err(|error| {
                Error::InitError(format!(
                    "IoTDB REST health check failed at {}; check url and enable_rest_service=true: {error}",
                    settings.base_url
                ))
            })?;
        debug!("IoTDB REST ping succeeded: {ping}");
        let precision =
            resolve_precision(&client, &settings.database, settings.timestamp_precision).await?;
        let layout = load_table_layout(&client, &settings).await?;
        let column_count = layout.columns.len();
        info!(
            "Opened IoTDB sink connector with ID: {}, table: {database}.{table}, precision: {}, columns: {column_count}",
            self.id,
            precision.as_str()
        );
        self.state = Some(OpenState {
            client,
            database: settings.database,
            layout,
            precision,
            batch_size: settings.batch_size,
            verbose: settings.verbose,
        });
        Ok(())
    }

    async fn consume(
        &self,
        _topic_metadata: &TopicMetadata,
        _messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        if messages.is_empty() {
            return Ok(());
        }
        let state = self.state.as_ref().ok_or(Error::InvalidState)?;
        let message_count = messages.len();
        let rows = map_messages(messages, &state.layout, state.precision)?;
        let tablets = build_tablets(&state.layout, rows, state.batch_size);
        let row_count: usize = tablets.iter().map(|tablet| tablet.timestamps.len()).sum();
        let tablet_count = tablets.len();
        for tablet in &tablets {
            let request = InsertTabletRequest {
                database: &state.database,
                table: &state.layout.table,
                column_names: &tablet.column_names,
                column_categories: &tablet.column_categories,
                data_types: &tablet.data_types,
                timestamps: &tablet.timestamps,
                values: &tablet.values,
            };
            state
                .client
                .post_command(REST_TABLE_INSERT_PATH, &request)
                .await
                .map_err(RestError::into_sdk_error)?;
        }
        if state.verbose {
            info!(
                "IoTDB sink connector ID: {} wrote {row_count} rows in {tablet_count} tablets from {message_count} messages",
                self.id
            );
        } else {
            debug!(
                "IoTDB sink connector ID: {} wrote {row_count} rows in {tablet_count} tablets from {message_count} messages",
                self.id
            );
        }
        Ok(())
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        info!(
            "IoTDB sink connector ID: {} delivers at least once",
            self.id
        );
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        if self.state.take().is_some() {
            info!("Closed IoTDB sink connector with ID: {}", self.id);
        }
        Ok(())
    }
}

async fn build_rest_client(settings: &Settings) -> Result<RestClient, Error> {
    let credentials = format!("{}:{}", settings.username, settings.password);
    let authorization = HeaderValue::from_str(&format!(
        "Basic {}",
        STANDARD.encode(credentials.as_bytes())
    ))
    .map_err(|error| {
        Error::InvalidConfigValue(format!(
            "IoTDB credentials cannot form an Authorization header: {error}"
        ))
    })?;
    let mut headers = HeaderMap::new();
    let _previous = headers.insert(AUTHORIZATION, authorization);

    let mut builder = reqwest::Client::builder()
        .timeout(settings.timeout)
        .pool_max_idle_per_host(settings.max_connections)
        .default_headers(headers);
    if let Some(path) = &settings.tls_ca_cert_path {
        let pem = tokio::fs::read(path).await.map_err(|error| {
            Error::InvalidConfigValue(format!(
                "Cannot read IoTDB tls_ca_cert_path '{}': {error}",
                path.display()
            ))
        })?;
        let certificate = reqwest::Certificate::from_pem(&pem).map_err(|error| {
            Error::InvalidConfigValue(format!(
                "IoTDB tls_ca_cert_path '{}' holds no usable PEM certificate: {error}",
                path.display()
            ))
        })?;
        builder = builder.add_root_certificate(certificate);
    }
    let client = builder
        .build()
        .map_err(|error| Error::InitError(format!("Failed to build IoTDB HTTP client: {error}")))?;
    Ok(RestClient {
        client,
        base_url: settings.base_url.clone(),
    })
}

impl RestClient {
    async fn get_json(&self, path: &str) -> Result<JsonValue, RestError> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|error| RestError::Transport(format!("{path}: {error}")))?;
        parse_response(response, path).await
    }

    async fn post_json<T: Serialize + Sync>(
        &self,
        path: &str,
        body: &T,
    ) -> Result<JsonValue, RestError> {
        let url = format!("{}{path}", self.base_url);
        let response = self
            .client
            .post(url)
            .json(body)
            .send()
            .await
            .map_err(|error| RestError::Transport(format!("{path}: {error}")))?;
        parse_response(response, path).await
    }

    async fn post_command<T: Serialize + Sync>(
        &self,
        path: &str,
        body: &T,
    ) -> Result<(), RestError> {
        let _response = self.post_json(path, body).await?;
        Ok(())
    }
}

async fn parse_response(response: reqwest::Response, path: &str) -> Result<JsonValue, RestError> {
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|error| RestError::Transport(format!("{path}: {error}")))?;
    if !status.is_success() {
        let (code, message) = error_details(&text);
        return Err(RestError::Status {
            status: status.as_u16(),
            code,
            message,
        });
    }
    let value = serde_json::from_str::<JsonValue>(&text).map_err(|error| {
        RestError::Protocol(format!(
            "{path} returned invalid JSON: {error}; body: {}",
            snippet(&text)
        ))
    })?;
    if let Some(code) = extract_code(&value)
        && code != 200
    {
        let message = extract_message(&value).unwrap_or_else(|| "unknown IoTDB error".to_owned());
        return Err(RestError::Status {
            status: status.as_u16(),
            code: Some(code),
            message,
        });
    }
    Ok(value)
}

fn error_details(body: &str) -> (Option<i64>, String) {
    let parsed = serde_json::from_str::<JsonValue>(body).ok();
    let (code, message) = parsed.as_ref().map_or_else(
        || (None, snippet(body)),
        |value| {
            (
                extract_code(value),
                extract_message(value).unwrap_or_else(|| snippet(body)),
            )
        },
    );
    let message = if message.is_empty() {
        "empty response body".to_owned()
    } else {
        message
    };
    (code, message)
}

fn extract_code(value: &JsonValue) -> Option<i64> {
    let code = value.get("code")?;
    code.as_i64()
        .or_else(|| code.as_str().and_then(|text| text.parse().ok()))
}

fn extract_message(value: &JsonValue) -> Option<String> {
    value
        .get("message")
        .and_then(JsonValue::as_str)
        .or_else(|| value.get("desc").and_then(JsonValue::as_str))
        .map(str::to_owned)
}

fn snippet(text: &str) -> String {
    text.chars().take(500).collect()
}

async fn resolve_precision(
    client: &RestClient,
    database: &str,
    requested: TimestampPrecision,
) -> Result<ServerPrecision, Error> {
    if let Some(precision) = requested.server_precision() {
        return Ok(precision);
    }
    match query_table(client, database, "SHOW VARIABLES").await {
        Ok(result) => {
            if let Some(precision) = precision_from_variables(&result) {
                return Ok(precision);
            }
        }
        Err(error) if error.is_auth() => return Err(error.into_sdk_error()),
        Err(error) => debug!("IoTDB SHOW VARIABLES failed: {error}"),
    }
    let result = query_table(
        client,
        database,
        "SELECT now() FROM information_schema.databases LIMIT 1",
    )
    .await
    .map_err(RestError::into_sdk_error)?;
    let ticks = result
        .rows
        .first()
        .and_then(|row| row.first())
        .and_then(json_value_to_i64)
        .ok_or_else(|| {
            Error::InitError(
                "unable to determine IoTDB timestamp precision; set timestamp_precision to ms, us or ns"
                    .into(),
            )
        })?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    Ok(ServerPrecision::from_numeric_ticks(ticks, now_ms))
}

fn precision_from_variables(result: &QueryResult) -> Option<ServerPrecision> {
    let variable_index = result.column_index("Variable")?;
    let value_index = result.column_index("Value")?;
    for row in &result.rows {
        let Some(variable) = row.get(variable_index).and_then(json_value_to_string) else {
            continue;
        };
        if variable.trim().eq_ignore_ascii_case("timestampprecision") {
            let value = row.get(value_index).and_then(json_value_to_string)?;
            return ServerPrecision::from_variable(&value);
        }
    }
    None
}

async fn load_table_layout(client: &RestClient, settings: &Settings) -> Result<TableLayout, Error> {
    let sql = format!("DESC {}", quote_identifier(&settings.table));
    let result = query_table(client, &settings.database, &sql)
        .await
        .map_err(RestError::into_sdk_error)?;
    let name_index = result
        .column_index("ColumnName")
        .ok_or_else(|| Error::SchemaMismatch("DESC result has no ColumnName column".into()))?;
    let type_index = result
        .column_index("DataType")
        .ok_or_else(|| Error::SchemaMismatch("DESC result has no DataType column".into()))?;
    let category_index = result
        .column_index("Category")
        .ok_or_else(|| Error::SchemaMismatch("DESC result has no Category column".into()))?;
    let mut describe = Vec::with_capacity(result.rows.len());
    for row in result.rows {
        let name = row
            .get(name_index)
            .and_then(json_value_to_string)
            .ok_or_else(|| Error::SchemaMismatch("DESC row has no column name".into()))?;
        let data_type = row
            .get(type_index)
            .and_then(json_value_to_string)
            .ok_or_else(|| {
                Error::SchemaMismatch(format!("DESC row for '{name}' has no data type"))
            })?;
        let category = row
            .get(category_index)
            .and_then(json_value_to_string)
            .ok_or_else(|| {
                Error::SchemaMismatch(format!("DESC row for '{name}' has no category"))
            })?;
        describe.push((name, data_type, category));
    }
    let schema = TableSchema::from_describe(describe)?;
    schema.layout(&settings.table, &settings.columns)
}

async fn query_table(
    client: &RestClient,
    database: &str,
    sql: &str,
) -> Result<QueryResult, RestError> {
    let response = client
        .post_json(REST_TABLE_QUERY_PATH, &QueryRequest { database, sql })
        .await?;
    let column_values = response
        .get("column_names")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| {
            RestError::Protocol("table query response has no column_names array".into())
        })?;
    let mut columns = Vec::with_capacity(column_values.len());
    for column in column_values {
        let Some(column) = column.as_str() else {
            return Err(RestError::Protocol(
                "table query response has a non-string column name".into(),
            ));
        };
        columns.push(column.to_owned());
    }
    let raw_rows = response
        .get("values")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| RestError::Protocol("table query response has no values array".into()))?;
    let mut rows = Vec::with_capacity(raw_rows.len());
    for row in raw_rows {
        let Some(values) = row.as_array() else {
            return Err(RestError::Protocol(
                "table query response has a non-array row".into(),
            ));
        };
        if values.len() != columns.len() {
            return Err(RestError::Protocol(format!(
                "table query response row has {} values for {} columns",
                values.len(),
                columns.len()
            )));
        }
        rows.push(values.clone());
    }
    Ok(QueryResult { columns, rows })
}

fn json_value_to_string(value: &JsonValue) -> Option<String> {
    match value {
        JsonValue::Bool(value) => Some(value.to_string()),
        JsonValue::Number(value) => Some(value.to_string()),
        JsonValue::String(value) => Some(value.clone()),
        JsonValue::Null | JsonValue::Array(_) | JsonValue::Object(_) => None,
    }
}

fn json_value_to_i64(value: &JsonValue) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use iggy_connector_sdk::{Payload, Schema};
    use serde_json::json;
    use tokio::sync::Mutex;

    use super::*;

    #[derive(Clone)]
    struct MockState {
        inner: Arc<Mutex<MockInner>>,
    }

    struct MockInner {
        inserts: Vec<JsonValue>,
        insert_failures: VecDeque<MockFailure>,
        precision: &'static str,
        fail_variables: bool,
    }

    struct MockFailure {
        status: u16,
        code: i64,
        message: &'static str,
    }

    struct MockServer {
        base_url: String,
        state: MockState,
    }

    impl MockServer {
        async fn start(fail_variables: bool) -> Self {
            let state = MockState {
                inner: Arc::new(Mutex::new(MockInner {
                    inserts: Vec::new(),
                    insert_failures: VecDeque::new(),
                    precision: "ms",
                    fail_variables,
                })),
            };
            let app = Router::new()
                .route("/ping", get(mock_ping))
                .route("/rest/table/v1/query", post(mock_query))
                .route("/rest/table/v1/insertTablet", post(mock_insert))
                .with_state(state.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind mock IoTDB server");
            let address = listener.local_addr().expect("mock IoTDB address");
            let _server_task = tokio::spawn(async move {
                axum::serve(listener, app).await.expect("serve mock IoTDB");
            });
            Self {
                base_url: format!("http://{address}"),
                state,
            }
        }

        async fn queue_insert_failure(&self, status: u16, code: i64, message: &'static str) {
            self.state
                .inner
                .lock()
                .await
                .insert_failures
                .push_back(MockFailure {
                    status,
                    code,
                    message,
                });
        }

        async fn inserts(&self) -> Vec<JsonValue> {
            self.state.inner.lock().await.inserts.clone()
        }
    }

    async fn mock_ping() -> Json<JsonValue> {
        Json(json!({"code": 200, "message": "SUCCESS_STATUS"}))
    }

    async fn mock_query(
        State(state): State<MockState>,
        Json(request): Json<JsonValue>,
    ) -> (StatusCode, Json<JsonValue>) {
        let (fail_variables, precision) = {
            let inner = state.inner.lock().await;
            (inner.fail_variables, inner.precision)
        };
        let Some(sql) = request.get("sql").and_then(JsonValue::as_str) else {
            return mock_error(StatusCode::BAD_REQUEST, 700, "missing sql");
        };
        if sql.eq_ignore_ascii_case("SHOW VARIABLES") {
            if fail_variables {
                return mock_error(StatusCode::OK, 803, "permission denied");
            }
            return (
                StatusCode::OK,
                Json(json!({
                    "column_names": ["Variable", "Value"],
                    "data_types": ["TEXT", "TEXT"],
                    "values": [["TimestampPrecision", precision]],
                })),
            );
        }
        if sql.starts_with("DESC ") {
            return (
                StatusCode::OK,
                Json(json!({
                    "column_names": ["ColumnName", "DataType", "Category"],
                    "data_types": ["TEXT", "TEXT", "TEXT"],
                    "values": [
                        ["time", "TIMESTAMP", "TIME"],
                        ["device_id", "STRING", "TAG"],
                        ["model", "STRING", "ATTRIBUTE"],
                        ["temperature", "FLOAT", "FIELD"],
                        ["humidity", "DOUBLE", "FIELD"],
                    ],
                })),
            );
        }
        if sql.starts_with("SELECT now()") {
            return (
                StatusCode::OK,
                Json(json!({
                    "column_names": ["_col0"],
                    "data_types": ["INT64"],
                    "values": [[chrono::Utc::now().timestamp_millis()]],
                })),
            );
        }
        mock_error(StatusCode::OK, 701, "unexpected query")
    }

    async fn mock_insert(
        State(state): State<MockState>,
        Json(request): Json<JsonValue>,
    ) -> (StatusCode, Json<JsonValue>) {
        let failure = {
            let mut inner = state.inner.lock().await;
            inner.inserts.push(request);
            inner.insert_failures.pop_front()
        };
        if let Some(failure) = failure {
            return mock_error(
                StatusCode::from_u16(failure.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                failure.code,
                failure.message,
            );
        }
        (
            StatusCode::OK,
            Json(json!({"code": 200, "message": "SUCCESS_STATUS"})),
        )
    }

    fn mock_error(
        status: StatusCode,
        code: i64,
        message: &'static str,
    ) -> (StatusCode, Json<JsonValue>) {
        (status, Json(json!({"code": code, "message": message})))
    }

    fn sink_config(url: &str) -> IotdbSinkConfig {
        toml::from_str(&format!(
            r#"
url = "{url}"
database = "demo"
table = "readings"
columns = ["device_id", "model", "temperature", "humidity"]
batch_size = 10
"#
        ))
        .expect("valid IoTDB sink config")
    }

    fn consumed_message(payload: Payload, timestamp: u64) -> ConsumedMessage {
        ConsumedMessage {
            id: 1,
            offset: 1,
            checksum: 0,
            timestamp,
            origin_timestamp: timestamp,
            headers: None,
            payload,
        }
    }

    fn topic_metadata() -> TopicMetadata {
        TopicMetadata {
            stream: "events".into(),
            topic: "iotdb".into(),
        }
    }

    fn messages_metadata() -> MessagesMetadata {
        MessagesMetadata {
            partition_id: 0,
            current_offset: 0,
            schema: Schema::Json,
        }
    }

    #[test]
    fn given_rest_server_when_consumed_should_group_tablets_by_attribute() {
        let runtime = tokio::runtime::Runtime::new().expect("test runtime");
        runtime.block_on(async {
            let server = MockServer::start(false).await;
            let mut sink = IotdbSink::new(1, sink_config(&server.base_url));
            sink.open().await.expect("open sink");
            let messages = vec![
                consumed_message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d1",
                        "model": "m1",
                        "temperature": 21.5,
                        "humidity": 40.25
                    })),
                    1_700_000_000_123_456,
                ),
                consumed_message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d2",
                        "temperature": 22.5,
                        "humidity": 41.25
                    })),
                    1_700_000_001_234_567,
                ),
            ];
            sink.consume(&topic_metadata(), messages_metadata(), messages)
                .await
                .expect("consume messages");

            let inserts = server.inserts().await;
            assert_eq!(inserts.len(), 2);
            let with_attribute = inserts
                .iter()
                .find(|insert| {
                    insert["column_names"]
                        .as_array()
                        .is_some_and(|columns| columns.iter().any(|column| column == "model"))
                })
                .expect("request with the attribute");
            assert_eq!(
                with_attribute,
                &json!({
                    "database": "demo",
                    "table": "readings",
                    "column_names": ["device_id", "model", "temperature", "humidity"],
                    "column_categories": ["TAG", "ATTRIBUTE", "FIELD", "FIELD"],
                    "data_types": ["STRING", "STRING", "FLOAT", "DOUBLE"],
                    "timestamps": [1_700_000_000_123_i64],
                    "values": [["d1", "m1", 21.5, 40.25]],
                })
            );
            let without_attribute = inserts
                .iter()
                .find(|insert| {
                    !insert["column_names"]
                        .as_array()
                        .is_some_and(|columns| columns.iter().any(|column| column == "model"))
                })
                .expect("request without the attribute");
            assert_eq!(
                without_attribute,
                &json!({
                    "database": "demo",
                    "table": "readings",
                    "column_names": ["device_id", "temperature", "humidity"],
                    "column_categories": ["TAG", "FIELD", "FIELD"],
                    "data_types": ["STRING", "FLOAT", "DOUBLE"],
                    "timestamps": [1_700_000_001_234_i64],
                    "values": [["d2", 22.5, 41.25]],
                })
            );
        });
    }

    #[test]
    fn given_denied_show_variables_when_opened_should_fall_back_to_now() {
        let runtime = tokio::runtime::Runtime::new().expect("test runtime");
        runtime.block_on(async {
            let server = MockServer::start(true).await;
            let mut sink = IotdbSink::new(1, sink_config(&server.base_url));
            sink.open()
                .await
                .expect("open sink with fallback precision");
        });
    }

    #[test]
    fn given_overload_when_consuming_should_return_transient_error() {
        let runtime = tokio::runtime::Runtime::new().expect("test runtime");
        runtime.block_on(async {
            let server = MockServer::start(false).await;
            let mut sink = IotdbSink::new(1, sink_config(&server.base_url));
            sink.open().await.expect("open sink");
            server.queue_insert_failure(200, 602, "busy").await;
            let message = vec![consumed_message(
                Payload::Json(simd_json::json!({
                    "device_id": "d1",
                    "model": "m1",
                    "temperature": 21.5,
                    "humidity": 40.25
                })),
                1_700_000_000_123_456,
            )];
            let error = sink
                .consume(&topic_metadata(), messages_metadata(), message)
                .await
                .expect_err("overload must fail");
            assert!(matches!(error, Error::CannotStoreData(_)));
        });
    }

    #[test]
    fn given_permanent_error_when_consuming_should_return_permanent_error() {
        let runtime = tokio::runtime::Runtime::new().expect("test runtime");
        runtime.block_on(async {
            let server = MockServer::start(false).await;
            let mut sink = IotdbSink::new(1, sink_config(&server.base_url));
            sink.open().await.expect("open sink");
            server.queue_insert_failure(200, 700, "bad insert").await;
            let message = vec![consumed_message(
                Payload::Json(simd_json::json!({
                    "device_id": "d1",
                    "model": "m1",
                    "temperature": 21.5,
                    "humidity": 40.25
                })),
                1_700_000_000_123_456,
            )];
            let error = sink
                .consume(&topic_metadata(), messages_metadata(), message)
                .await
                .expect_err("permanent error must fail");
            assert!(matches!(error, Error::PermanentHttpError(_)));
        });
    }

    #[test]
    fn given_invalid_message_when_consuming_should_not_insert() {
        let runtime = tokio::runtime::Runtime::new().expect("test runtime");
        runtime.block_on(async {
            let server = MockServer::start(false).await;
            let mut sink = IotdbSink::new(1, sink_config(&server.base_url));
            sink.open().await.expect("open sink");
            let message = vec![consumed_message(
                Payload::Json(simd_json::json!({
                    "model": "m1",
                    "temperature": 21.5,
                    "humidity": 40.25
                })),
                1_700_000_000_123_456,
            )];
            let error = sink
                .consume(&topic_metadata(), messages_metadata(), message)
                .await
                .expect_err("missing tag must fail");
            assert!(matches!(error, Error::InvalidRecordValue(_)));
            assert_eq!(server.inserts().await, Vec::<JsonValue>::new());
        });
    }

    #[test]
    fn given_identifier_with_quote_when_quoted_should_escape_it() {
        assert_eq!(quote_identifier("sensors"), "\"sensors\"");
        assert_eq!(quote_identifier("odd\"name"), "\"odd\"\"name\"");
    }

    #[test]
    fn given_transient_server_code_when_mapped_should_retry() {
        for code in TRANSIENT_SERVER_CODES {
            let error = RestError::Status {
                status: 500,
                code: Some(code),
                message: "busy".into(),
            }
            .into_sdk_error();
            assert!(matches!(error, Error::CannotStoreData(_)), "{code}");
        }
    }

    #[test]
    fn given_permanent_server_code_when_mapped_should_not_retry() {
        let error = RestError::Status {
            status: 200,
            code: Some(701),
            message: "bad query".into(),
        }
        .into_sdk_error();
        assert!(matches!(error, Error::PermanentHttpError(_)));
    }

    #[test]
    fn given_auth_error_when_mapped_should_be_permanent() {
        let error = RestError::Status {
            status: 401,
            code: Some(801),
            message: "WRONG_LOGIN_PASSWORD".into(),
        }
        .into_sdk_error();
        assert!(matches!(error, Error::PermanentHttpError(_)));
    }

    #[test]
    fn given_transport_error_when_mapped_should_be_connection_error() {
        let error = RestError::Transport("connection refused".into()).into_sdk_error();
        assert!(matches!(error, Error::Connection(_)));
    }
}
