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

use async_trait::async_trait;
use iggy_common::{HeaderKey, HeaderValue};
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source,
    source::SourceBatchResult, source_connector,
};
use redis::AsyncCommands;
use redis::{
    Client, ErrorKind, IntoConnectionInfo, Value, ValueType,
    aio::{ConnectionManager, ConnectionManagerConfig},
    from_redis_value_ref,
    streams::{StreamId, StreamInfoStreamReply, StreamReadOptions, StreamReadReply},
};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;
use tokio::{sync::Mutex, time::sleep};
use tracing::{info, warn};

source_connector!(RedisSource);

const CONNECTOR_NAME: &str = "Redis source";

const DEFAULT_BLOCK_TIME: Duration = Duration::from_secs(1);
const RESPONSE_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);
const DEFAULT_BATCH_SIZE: usize = 100;
const START_ID: &str = "0";
const STREAM_HEADER: &str = "redis.stream";
const ENTRY_ID_HEADER: &str = "redis.entry_id";
const MAX_HEADER_VALUE_LENGTH: usize = 255;

static STREAM_HEADER_KEY: std::sync::LazyLock<HeaderKey> = std::sync::LazyLock::new(|| {
    HeaderKey::try_from(STREAM_HEADER).expect("Redis stream header key is valid")
});
static ENTRY_ID_HEADER_KEY: std::sync::LazyLock<HeaderKey> = std::sync::LazyLock::new(|| {
    HeaderKey::try_from(ENTRY_ID_HEADER).expect("Redis entry ID header key is valid")
});

#[derive(Debug, Deserialize)]
pub struct RedisSourceConfig {
    connection_string: SecretString,
    stream_name: String,
    block_time: Option<String>,
    batch_size: Option<usize>,
}

#[derive(Debug)]
pub struct RedisSource {
    id: u32,
    config: RedisSourceConfig,
    connection: Option<ConnectionManager>,
    last_id: Mutex<String>,
    // Kept until Ack, which the runtime sends after the batch and its state are
    // saved. A Nack sends it again, because Redis may have trimmed its entries.
    pending_batch: Mutex<Option<PendingBatch>>,
    settings: Settings,
}

#[derive(Debug)]
struct PendingBatch {
    stream_key: String,
    entries: Vec<StreamId>,
    last_id: String,
}

#[derive(Serialize, Deserialize)]
struct State {
    source: String,
    stream_name: String,
    last_id: String,
}

impl RedisSource {
    fn new(id: u32, config: RedisSourceConfig, state: Option<ConnectorState>) -> Self {
        let last_id = match config.source() {
            Ok(source) => Self::restore_last_id(id, &source, &config.stream_name, state),
            // open() rejects the same URL, so this position is never read.
            Err(_) => START_ID.to_string(),
        };

        Self {
            id,
            config,
            connection: None,
            last_id: Mutex::new(last_id),
            pending_batch: Mutex::new(None),
            settings: Settings::default(),
        }
    }

    fn restore_last_id(
        id: u32,
        source: &str,
        stream_name: &str,
        state: Option<ConnectorState>,
    ) -> String {
        match state {
            None => START_ID.to_string(),
            Some(state) => match state.deserialize::<State>(CONNECTOR_NAME, id) {
                None => START_ID.to_string(),
                // The same stream name in another server or database is another stream.
                Some(saved) if saved.source != source => {
                    warn!(
                        "{CONNECTOR_NAME} connector with ID: {id}. Saved state is for Redis {}, not {}, starting from 0",
                        saved.source, source
                    );
                    START_ID.to_string()
                }
                Some(saved) if saved.stream_name != stream_name => {
                    warn!(
                        "{CONNECTOR_NAME} connector with ID: {id}. Saved state is for stream {}, not {}, starting from 0",
                        saved.stream_name, stream_name
                    );
                    START_ID.to_string()
                }
                Some(saved) => {
                    // An ID that XREAD rejects would make every poll fail.
                    if saved.last_id.parse::<EntryId>().is_ok() {
                        info!(
                            "{CONNECTOR_NAME} connector with ID: {id}. Restored last ID: {} for stream {}",
                            saved.last_id, saved.stream_name
                        );
                        saved.last_id
                    } else {
                        warn!(
                            "{CONNECTOR_NAME} connector with ID: {id}. Saved last ID {} is not a Redis entry ID, starting from 0",
                            saved.last_id
                        );
                        START_ID.to_string()
                    }
                }
            },
        }
    }
}

#[async_trait]
impl Source for RedisSource {
    async fn open(&mut self) -> Result<(), Error> {
        self.settings = Settings::try_from(&self.config)?;

        let mut connection = self.connect().await?;
        let last_id = self.last_id.get_mut().clone();
        self.validate_stream_key(&mut connection, &last_id).await?;

        self.connection = Some(connection);
        info!(
            "{CONNECTOR_NAME} connector with ID: {} opened. Stream: {}, block time: {:?}, batch size: {}",
            self.id, self.settings.stream_name, self.settings.block_time, self.settings.batch_size
        );
        Ok(())
    }

    async fn poll(&self) -> Result<ProducedMessages, Error> {
        if let Some(pending) = self.pending_batch.lock().await.as_ref() {
            return self.build_batch(pending);
        }

        let last_id = self.last_id.lock().await.clone();

        let reply = match self.read_entries(&last_id).await {
            Ok(reply) => reply,
            Err(error) => {
                // XREAD BLOCK paces empty polls, but errors such as WRONGTYPE
                // return at once and the SDK calls poll() again with no pause.
                sleep(self.settings.block_time).await;
                return Err(error);
            }
        };
        let Some(stream) = reply.keys.into_iter().next() else {
            return Ok(Self::empty_batch());
        };
        let Some(last_entry) = stream.ids.last() else {
            return Ok(Self::empty_batch());
        };

        let pending = PendingBatch {
            last_id: last_entry.id.clone(),
            stream_key: stream.key,
            entries: stream.ids,
        };
        let batch = self.build_batch(&pending)?;
        *self.pending_batch.lock().await = Some(pending);

        Ok(batch)
    }

    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        if result == SourceBatchResult::Ack
            && let Some(pending) = self.pending_batch.lock().await.take()
        {
            *self.last_id.lock().await = pending.last_id;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.connection = None;
        info!(
            "{CONNECTOR_NAME} connector with ID: {} closed. Stream: {}, last ID: {}",
            self.id,
            self.settings.stream_name,
            self.last_id.get_mut()
        );
        Ok(())
    }
}

impl RedisSource {
    async fn connect(&self) -> Result<ConnectionManager, Error> {
        // With both ring and aws-lc-rs compiled in, rustls panics on the first TLS
        // connection unless a default provider is set.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let client = Client::open(self.config.connection_string.expose_secret())
            .map_err(|error| Error::InvalidConfigValue(format!("connection_string: {error}")))?;

        let connection_config = ConnectionManagerConfig::new()
            .set_response_timeout(Some(self.settings.response_timeout));
        ConnectionManager::new_with_config(client, connection_config)
            .await
            .map_err(|error| Error::Connection(format!("Failed to connect to Redis: {error}")))
    }

    async fn validate_stream_key(
        &self,
        connection: &mut ConnectionManager,
        last_id: &str,
    ) -> Result<(), Error> {
        let key_type: ValueType = connection
            .key_type(&self.settings.stream_name)
            .await
            .map_err(|error| {
                Error::Connection(format!(
                    "Failed to check the type of Redis key {}: {error}",
                    self.settings.stream_name
                ))
            })?;
        match key_type {
            ValueType::Stream => self.validate_checkpoint(connection, last_id).await?,
            ValueType::None if last_id != START_ID => {
                return Err(Error::InitError(format!(
                    "Redis stream {} does not exist, but the saved position is {last_id}. \
                     Delete the connector state to start from the beginning",
                    self.settings.stream_name
                )));
            }
            ValueType::None => {
                warn!(
                    "{CONNECTOR_NAME} connector with ID: {}. Stream {} does not exist yet, waiting for the first XADD",
                    self.id, self.settings.stream_name
                );
            }

            other => {
                return Err(Error::InvalidConfigValue(format!(
                    "stream_name: Redis key {} holds a {other:?}, not a stream",
                    self.settings.stream_name
                )));
            }
        }
        Ok(())
    }

    // XREAD returns only entries above the saved position and gives no error when
    // there are none. A stream that was deleted and recreated, or restored from an
    // older copy, can hold only lower IDs, and every new entry would be skipped.
    async fn validate_checkpoint(
        &self,
        connection: &mut ConnectionManager,
        last_id: &str,
    ) -> Result<(), Error> {
        if last_id == START_ID {
            return Ok(());
        }

        let info: StreamInfoStreamReply = connection
            .xinfo_stream(&self.settings.stream_name)
            .await
            .map_err(|error| {
                Error::Connection(format!(
                    "Failed to read the info of Redis stream {}: {error}",
                    self.settings.stream_name
                ))
            })?;

        if Self::is_ahead_of_stream(last_id, &info.last_generated_id)? {
            return Err(Error::InitError(format!(
                "Saved position {last_id} is ahead of {}, the last ID Redis stream {} has issued. \
                 The stream was deleted, recreated or restored from an older copy. \
                 Delete the connector state to start from the beginning",
                info.last_generated_id, self.settings.stream_name
            )));
        }
        Ok(())
    }

    fn is_ahead_of_stream(last_id: &str, last_generated_id: &str) -> Result<bool, Error> {
        let parse = |entry_id: &str| {
            entry_id
                .parse::<EntryId>()
                .map(u128::from)
                .map_err(|error| {
                    Error::InitError(format!("Redis entry ID {entry_id} is not valid: {error}"))
                })
        };
        Ok(parse(last_id)? > parse(last_generated_id)?)
    }

    fn empty_batch() -> ProducedMessages {
        ProducedMessages {
            schema: Schema::Json,
            messages: vec![],
            state: None,
        }
    }

    fn build_batch(&self, pending: &PendingBatch) -> Result<ProducedMessages, Error> {
        let stream_header =
            HeaderValue::try_from(pending.stream_key.as_str()).map_err(|error| {
                Error::Serialization(format!(
                    "{STREAM_HEADER} header for stream {}: {error}",
                    pending.stream_key
                ))
            })?;

        let mut batch = Self::empty_batch();
        batch.messages.reserve(pending.entries.len());
        for entry in &pending.entries {
            if let Some(message) = self.entry_to_message(&stream_header, entry)? {
                batch.messages.push(message);
            }
        }

        let state = State {
            source: self.settings.source.clone(),
            stream_name: self.settings.stream_name.clone(),
            last_id: pending.last_id.clone(),
        };
        batch.state = Some(
            ConnectorState::serialize(&state, CONNECTOR_NAME, self.id).ok_or_else(|| {
                Error::Serialization("Failed to serialize Redis source state".to_string())
            })?,
        );

        Ok(batch)
    }

    async fn read_entries(&self, last_id: &str) -> Result<StreamReadReply, Error> {
        let Some(connection) = self.connection.as_ref() else {
            return Err(Error::Connection(
                "poll() called without a Redis connection, open() did not succeed".to_string(),
            ));
        };

        // Cheap: clones share one connection. XREAD needs &mut, poll() only has &self.
        let mut connection = connection.clone();

        let block_ms = usize::try_from(self.settings.block_time.as_millis()).unwrap_or(usize::MAX);
        let read_options = StreamReadOptions::default()
            .block(block_ms)
            .count(self.settings.batch_size);

        connection
            .xread_options(&[&self.settings.stream_name], &[last_id], &read_options)
            .await
            .map_err(|error| match error.kind() {
                // A parse error embeds the whole reply, field values included
                ErrorKind::Parse => Error::Connection(
                    "Failed to read from Redis stream: the reply could not be parsed".to_string(),
                ),
                _ => Error::Connection(format!("Failed to read from Redis stream: {error}")),
            })
    }

    fn entry_to_message(
        &self,
        stream_header: &HeaderValue,
        entry: &StreamId,
    ) -> Result<Option<ProducedMessage>, Error> {
        let mut fields = HashMap::with_capacity(entry.map.len());

        for (field, value) in &entry.map {
            let text = match value {
                // Borrow the bytes Redis sent, so only the UTF-8 check runs.
                Value::BulkString(bytes) => std::str::from_utf8(bytes)
                    .map(Cow::Borrowed)
                    .map_err(|error| error.to_string()),
                // Integers and doubles have no stored text to borrow.
                other => from_redis_value_ref::<String>(other)
                    .map(Cow::Owned)
                    .map_err(|error| error.to_string()),
            };
            let text = match text {
                Ok(text) => text,
                Err(error) => {
                    warn!(
                        "{CONNECTOR_NAME} connector with ID: {}. Skipped entry {} in stream {}: field {field} is not valid UTF-8 ({error})",
                        self.id, entry.id, self.settings.stream_name
                    );
                    return Ok(None);
                }
            };

            fields.insert(field, text);
        }

        let payload = simd_json::to_vec(&fields)
            .map_err(|error| Error::Serialization(format!("entry {}: {error}", entry.id)))?;

        let message_id = match entry.id.parse::<EntryId>() {
            Ok(entry_id) => u128::from(entry_id),
            Err(error) => {
                warn!(
                    "{CONNECTOR_NAME} connector with ID: {}. Skipped entry {} in stream {}: not a Redis entry ID ({error})",
                    self.id, entry.id, self.settings.stream_name
                );
                return Ok(None);
            }
        };
        let entry_id_header = match HeaderValue::try_from(entry.id.as_str()) {
            Ok(entry_id_header) => entry_id_header,
            Err(error) => {
                warn!(
                    "{CONNECTOR_NAME} connector with ID: {}. Skipped entry {} in stream {}: {ENTRY_ID_HEADER} header ({error})",
                    self.id, entry.id, self.settings.stream_name
                );
                return Ok(None);
            }
        };
        let headers = BTreeMap::from([
            (STREAM_HEADER_KEY.clone(), stream_header.clone()),
            (ENTRY_ID_HEADER_KEY.clone(), entry_id_header),
        ]);

        Ok(Some(ProducedMessage {
            id: Some(message_id),
            checksum: None,
            timestamp: None,
            origin_timestamp: None,
            headers: Some(headers),
            payload,
        }))
    }
}

#[derive(Debug)]
struct Settings {
    source: String,
    stream_name: String,
    block_time: Duration,
    response_timeout: Duration,
    batch_size: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            source: String::new(),
            stream_name: String::new(),
            block_time: DEFAULT_BLOCK_TIME,
            response_timeout: DEFAULT_BLOCK_TIME + RESPONSE_TIMEOUT_MARGIN,
            batch_size: DEFAULT_BATCH_SIZE,
        }
    }
}

impl TryFrom<&RedisSourceConfig> for Settings {
    type Error = Error;

    fn try_from(config: &RedisSourceConfig) -> Result<Self, Self::Error> {
        if config.stream_name.is_empty() {
            return Err(Error::InvalidConfigValue(
                "stream_name: must not be empty".to_string(),
            ));
        }
        // The name becomes a header value, and a header that fails to build
        // would fail every batch.
        if config.stream_name.len() > MAX_HEADER_VALUE_LENGTH {
            return Err(Error::InvalidConfigValue(format!(
                "stream_name: must be at most {MAX_HEADER_VALUE_LENGTH} bytes, got {}",
                config.stream_name.len()
            )));
        }

        let source = config.source()?;

        let block_time = match config.block_time.as_deref() {
            None => DEFAULT_BLOCK_TIME,
            Some(block_time_text) => {
                let block_time = *humantime::Duration::from_str(block_time_text)
                    .map_err(|error| Error::InvalidConfigValue(format!("block_time: {error}")))?;
                // XREAD BLOCK 0 waits forever.
                if block_time.as_millis() == 0 {
                    return Err(Error::InvalidConfigValue(format!(
                        "block_time: {block_time_text} is below 1ms"
                    )));
                }
                block_time
            }
        };

        // Longer than block_time, or a healthy XREAD with nothing new would time out.
        let response_timeout =
            block_time
                .checked_add(RESPONSE_TIMEOUT_MARGIN)
                .ok_or_else(|| {
                    Error::InvalidConfigValue(format!("block_time: {block_time:?} is too large"))
                })?;

        let batch_size = config.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
        // XREAD COUNT 0 means no limit.
        if batch_size == 0 {
            return Err(Error::InvalidConfigValue(
                "batch_size: must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            source,
            stream_name: config.stream_name.clone(),
            block_time,
            response_timeout,
            batch_size,
        })
    }
}

impl RedisSourceConfig {
    // Server and database without credentials, so the state file never holds a password.
    fn source(&self) -> Result<String, Error> {
        let connection_info = self
            .connection_string
            .expose_secret()
            .into_connection_info()
            .map_err(|error| Error::InvalidConfigValue(format!("connection_string: {error}")))?;
        Ok(format!(
            "{}/{}",
            connection_info.addr(),
            connection_info.redis_settings().db()
        ))
    }
}

// A Redis stream entry ID, `<milliseconds>-<sequence>` or `<milliseconds>`.
struct EntryId {
    milliseconds: u64,
    sequence: u64,
}

impl FromStr for EntryId {
    type Err = std::num::ParseIntError;

    fn from_str(entry_id: &str) -> Result<Self, Self::Err> {
        let (milliseconds, sequence) = match entry_id.split_once('-') {
            Some((milliseconds, sequence)) => (milliseconds.parse()?, sequence.parse()?),
            None => (entry_id.parse()?, 0),
        };
        Ok(Self {
            milliseconds,
            sequence,
        })
    }
}

// Both halves fit exactly, so the same entry always gets the same message ID,
// in Redis order.
impl From<EntryId> for u128 {
    fn from(entry_id: EntryId) -> Self {
        (u128::from(entry_id.milliseconds) << 64) | u128::from(entry_id.sequence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The source of test_config()'s connection string.
    const TEST_SOURCE: &str = "127.0.0.1:6379/0";

    // The production config with nothing optional set. Tests change only the
    // field they are about.
    fn test_config() -> RedisSourceConfig {
        RedisSourceConfig {
            connection_string: SecretString::from("redis://127.0.0.1:6379"),
            stream_name: "orders".to_string(),
            block_time: None,
            batch_size: None,
        }
    }

    // A stream entry built by hand, as redis-rs would parse it from XREAD.
    fn test_entry(id: &str, fields: &[(&str, &[u8])]) -> StreamId {
        StreamId {
            id: id.to_string(),
            map: fields
                .iter()
                .map(|(field, value)| (field.to_string(), Value::BulkString(value.to_vec())))
                .collect(),
            milliseconds_elapsed_from_delivery: None,
            delivered_count: None,
        }
    }

    fn header_text<'a>(message: &'a ProducedMessage, key: &HeaderKey) -> &'a str {
        message
            .headers
            .as_ref()
            .expect("message should have headers")
            .get(key)
            .expect("header should be present")
            .as_str()
            .expect("header should be a string")
    }

    // The four canonical source state tests, then the other restore cases.

    #[test]
    fn given_persisted_state_should_restore_last_id() {
        let state = State {
            source: TEST_SOURCE.to_string(),
            stream_name: "orders".to_string(),
            last_id: "1795271805964-0".to_string(),
        };
        let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");
        let source = RedisSource::new(1, test_config(), Some(ConnectorState(serialized)));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_eq!(*source.last_id.lock().await, "1795271805964-0");
        });
    }

    #[test]
    fn given_no_state_should_start_fresh() {
        let source = RedisSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_eq!(*source.last_id.lock().await, START_ID);
            assert!(source.pending_batch.lock().await.is_none());
        });
    }

    // Starting fresh is right here, not refusing to open: the state is only a
    // cursor, so losing it means reading the stream again from "0". That
    // costs duplicates, which at-least-once delivery already allows.
    #[test]
    fn given_invalid_state_should_start_fresh() {
        let invalid = ConnectorState(b"not valid msgpack".to_vec());
        let source = RedisSource::new(1, test_config(), Some(invalid));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_eq!(*source.last_id.lock().await, START_ID);
        });
    }

    #[test]
    fn state_should_be_serializable_and_deserializable() {
        let original = State {
            source: TEST_SOURCE.to_string(),
            stream_name: "orders".to_string(),
            last_id: "1795271805964-3".to_string(),
        };
        let bytes = rmp_serde::to_vec(&original).expect("Failed to serialize state");
        let restored: State = rmp_serde::from_slice(&bytes).expect("Failed to deserialize state");
        assert_eq!(original.source, restored.source);
        assert_eq!(original.stream_name, restored.stream_name);
        assert_eq!(original.last_id, restored.last_id);
    }

    // The saved ID is a position in another stream, so using it could skip
    // entries.
    #[test]
    fn given_state_for_another_stream_should_start_fresh() {
        let state = State {
            source: TEST_SOURCE.to_string(),
            stream_name: "payments".to_string(),
            last_id: "1795271805964-0".to_string(),
        };
        let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");
        let last_id = RedisSource::restore_last_id(
            1,
            TEST_SOURCE,
            "orders",
            Some(ConnectorState(serialized)),
        );
        assert_eq!(last_id, START_ID);
    }

    // Same stream name in another database: the saved ID would skip every
    // entry at or below it there.
    #[test]
    fn given_state_for_another_database_should_start_fresh() {
        let state = State {
            source: TEST_SOURCE.to_string(),
            stream_name: "orders".to_string(),
            last_id: "1795271805964-0".to_string(),
        };
        let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");
        let config = RedisSourceConfig {
            connection_string: SecretString::from("redis://127.0.0.1:6379/2"),
            ..test_config()
        };
        let source = RedisSource::new(1, config, Some(ConnectorState(serialized)));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_eq!(*source.last_id.lock().await, START_ID);
        });
    }

    #[test]
    fn given_connection_string_should_build_source_without_credentials() {
        let cases = [
            ("redis://127.0.0.1:6379", "127.0.0.1:6379/0"),
            ("redis://user:secret-password@cache:6380/2", "cache:6380/2"),
            ("rediss://cache:6380/2", "cache:6380/2"),
        ];
        for (connection_string, expected) in cases {
            let config = RedisSourceConfig {
                connection_string: SecretString::from(connection_string),
                ..test_config()
            };
            assert_eq!(config.source().unwrap(), expected, "{connection_string}");
        }
    }

    // An ID that XREAD rejects would make every poll fail.
    #[test]
    fn given_state_with_invalid_last_id_should_start_fresh() {
        for last_id in ["hello", "12-abc", "-1", ""] {
            let state = State {
                source: TEST_SOURCE.to_string(),
                stream_name: "orders".to_string(),
                last_id: last_id.to_string(),
            };
            let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");
            let restored = RedisSource::restore_last_id(
                1,
                TEST_SOURCE,
                "orders",
                Some(ConnectorState(serialized)),
            );
            assert_eq!(restored, START_ID, "last_id {last_id:?}");
        }
    }

    // XREAD also accepts the milliseconds alone, like the "0" a fresh start
    // uses.
    #[test]
    fn given_state_with_milliseconds_only_should_restore_it() {
        let state = State {
            source: TEST_SOURCE.to_string(),
            stream_name: "orders".to_string(),
            last_id: "1795271805964".to_string(),
        };
        let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");
        let last_id = RedisSource::restore_last_id(
            1,
            TEST_SOURCE,
            "orders",
            Some(ConnectorState(serialized)),
        );
        assert_eq!(last_id, "1795271805964");
    }

    // Through ConnectorState::serialize, the same path poll() uses, so a change
    // to the SDK's state format shows up here.
    #[test]
    fn given_state_in_poll_format_should_restore_last_id() {
        let state = State {
            source: TEST_SOURCE.to_string(),
            stream_name: "orders".to_string(),
            last_id: "1795271805964-0".to_string(),
        };
        let connector_state =
            ConnectorState::serialize(&state, CONNECTOR_NAME, 1).expect("state should serialize");
        let source = RedisSource::new(1, test_config(), Some(connector_state));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_eq!(*source.last_id.lock().await, "1795271805964-0");
            assert!(source.pending_batch.lock().await.is_none());
        });
    }

    // on_batch_result: the pending batch moves `last_id` only on Ack.

    fn pending_batch(entries: &[(&str, &str)]) -> PendingBatch {
        let entries: Vec<StreamId> = entries
            .iter()
            .map(|(id, item)| test_entry(id, &[("item", item.as_bytes())]))
            .collect();
        PendingBatch {
            stream_key: "orders".to_string(),
            last_id: entries.last().expect("batch has entries").id.clone(),
            entries,
        }
    }

    #[test]
    fn given_ack_should_commit_pending_last_id() {
        let source = RedisSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            *source.pending_batch.lock().await = Some(pending_batch(&[
                ("1795271805963-0", "first"),
                ("1795271805964-0", "second"),
            ]));
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("on_batch_result should succeed");

            assert_eq!(*source.last_id.lock().await, "1795271805964-0");
            assert!(source.pending_batch.lock().await.is_none());
        });
    }

    // A Nack means the batch did not reach Iggy. Redis may trim its entries
    // before the next poll(), so the batch is sent again from memory.
    #[test]
    fn given_nack_should_keep_last_id_and_pending_batch() {
        let source = RedisSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            *source.pending_batch.lock().await =
                Some(pending_batch(&[("1795271805964-0", "first")]));
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("on_batch_result should succeed");

            assert_eq!(*source.last_id.lock().await, START_ID);
            assert!(source.pending_batch.lock().await.is_some());
        });
    }

    // The source has no Redis connection here, so a poll() that reads Redis fails.
    #[test]
    fn given_nack_when_polling_again_should_resend_the_same_batch() {
        let source = RedisSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            *source.pending_batch.lock().await = Some(pending_batch(&[
                ("1795271805963-0", "first"),
                ("1795271805964-0", "second"),
            ]));

            let first = source.poll().await.expect("poll should succeed");
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("on_batch_result should succeed");
            let second = source.poll().await.expect("poll should succeed");

            let ids = |batch: &ProducedMessages| -> Vec<Option<u128>> {
                batch.messages.iter().map(|message| message.id).collect()
            };
            assert_eq!(ids(&first).len(), 2);
            assert_eq!(ids(&first), ids(&second));
            assert_eq!(
                first.state.expect("batch has state").0,
                second.state.expect("batch has state").0
            );
        });
    }

    #[test]
    fn given_ack_when_polling_again_should_read_redis_not_the_old_batch() {
        let mut source = RedisSource::new(1, test_config(), None);
        source.settings.block_time = Duration::ZERO;

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            *source.pending_batch.lock().await =
                Some(pending_batch(&[("1795271805964-0", "first")]));
            source.poll().await.expect("poll should succeed");
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("on_batch_result should succeed");

            assert!(source.poll().await.is_err());
        });
    }

    // An empty batch leaves nothing pending. Its Ack must leave `last_id` alone.
    #[test]
    fn given_ack_without_pending_should_keep_last_id() {
        let source = RedisSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            *source.last_id.lock().await = "1795271805964-0".to_string();
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("on_batch_result should succeed");

            assert_eq!(*source.last_id.lock().await, "1795271805964-0");
        });
    }

    // Settings: the config checks and defaults. No Redis needed.

    #[test]
    fn given_no_optional_fields_should_use_defaults() {
        let settings = Settings::try_from(&test_config()).expect("defaults should be valid");
        assert_eq!(settings.stream_name, "orders");
        assert_eq!(settings.block_time, Duration::from_secs(1));
        assert_eq!(settings.batch_size, 100);
    }

    #[test]
    fn given_block_time_and_batch_size_should_use_them() {
        let config = RedisSourceConfig {
            block_time: Some("250ms".to_string()),
            batch_size: Some(7),
            ..test_config()
        };
        let settings = Settings::try_from(&config).expect("config should be valid");
        assert_eq!(settings.block_time, Duration::from_millis(250));
        assert_eq!(settings.response_timeout, Duration::from_millis(1250));
        assert_eq!(settings.batch_size, 7);
    }

    #[test]
    fn given_empty_stream_name_should_reject_config() {
        let config = RedisSourceConfig {
            stream_name: String::new(),
            ..test_config()
        };
        let result = Settings::try_from(&config);
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    // 255 bytes is the most a string header value can hold, so it is the
    // longest stream name that still fits `redis.stream`.
    #[test]
    fn given_stream_name_of_255_bytes_should_accept_config() {
        let config = RedisSourceConfig {
            stream_name: "s".repeat(MAX_HEADER_VALUE_LENGTH),
            ..test_config()
        };
        assert!(Settings::try_from(&config).is_ok());
    }

    #[test]
    fn given_stream_name_over_255_bytes_should_reject_config() {
        let config = RedisSourceConfig {
            stream_name: "s".repeat(MAX_HEADER_VALUE_LENGTH + 1),
            ..test_config()
        };
        let result = Settings::try_from(&config);
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    #[test]
    fn given_unparsable_block_time_should_reject_config() {
        let config = RedisSourceConfig {
            block_time: Some("soon".to_string()),
            ..test_config()
        };
        let result = Settings::try_from(&config);
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    // BLOCK 0 means "wait forever", so a zero block time must not pass.
    #[test]
    fn given_zero_block_time_should_reject_config() {
        let config = RedisSourceConfig {
            block_time: Some("0s".to_string()),
            ..test_config()
        };
        let result = Settings::try_from(&config);
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    // 500 µs rounds down to 0 ms, which is BLOCK 0 again.
    #[test]
    fn given_sub_millisecond_block_time_should_reject_config() {
        let config = RedisSourceConfig {
            block_time: Some("500us".to_string()),
            ..test_config()
        };
        let result = Settings::try_from(&config);
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    // COUNT 0 means no limit, so a zero batch size must not pass.
    #[test]
    fn given_zero_batch_size_should_reject_config() {
        let config = RedisSourceConfig {
            batch_size: Some(0),
            ..test_config()
        };
        let result = Settings::try_from(&config);
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    // The placeholder new() stores before open(). A zero block time there
    // would be BLOCK 0 if it were ever read.
    #[test]
    fn given_default_settings_should_not_block_forever() {
        let settings = Settings::default();
        assert_eq!(settings.block_time, DEFAULT_BLOCK_TIME);
        assert_eq!(settings.batch_size, DEFAULT_BATCH_SIZE);
    }

    // open() checks the config before any network call, so these fail
    // without a Redis server.

    // A password in the URL must not appear in Debug output, for example in a
    // log line or a panic message.
    #[test]
    fn given_password_in_connection_string_should_not_show_it_in_debug_output() {
        let config = RedisSourceConfig {
            connection_string: SecretString::from("redis://user:secret-password@127.0.0.1:6379"),
            ..test_config()
        };
        let source = RedisSource::new(1, config, None);
        assert!(!format!("{source:?}").contains("secret-password"));
    }

    #[test]
    fn given_malformed_connection_string_when_opening_should_reject_config() {
        let config = RedisSourceConfig {
            connection_string: SecretString::from("not-a-url"),
            ..test_config()
        };
        let mut source = RedisSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
        assert!(source.connection.is_none());
    }

    // Nothing listens on port 1, so reaching the network would give a
    // Connection error instead.
    #[test]
    fn given_invalid_settings_when_opening_should_reject_before_connecting() {
        let config = RedisSourceConfig {
            connection_string: SecretString::from("redis://127.0.0.1:1"),
            stream_name: String::new(),
            ..test_config()
        };
        let mut source = RedisSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
        assert!(source.connection.is_none());
    }

    // The largest block time humantime accepts. Adding the response timeout
    // margin overflows Duration, which would panic in connect().
    #[test]
    fn given_block_time_too_large_for_response_timeout_when_opening_should_reject_config() {
        let config = RedisSourceConfig {
            connection_string: SecretString::from("redis://127.0.0.1:1"),
            block_time: Some("18446744073709551615s".to_string()),
            ..test_config()
        };
        let mut source = RedisSource::new(1, config, None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(source.open());
        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
        assert!(source.connection.is_none());
    }

    // entry_to_message: one stream entry as one message.

    #[test]
    fn given_entry_should_build_json_payload_from_fields() {
        let source = RedisSource::new(1, test_config(), None);
        let stream_header = HeaderValue::try_from("orders").expect("valid header value");
        let entry = test_entry("1795271805964-0", &[("item", b"book"), ("qty", b"1")]);

        let message = source
            .entry_to_message(&stream_header, &entry)
            .expect("entry should convert")
            .expect("entry should not be skipped");

        let mut payload = message.payload.clone();
        let fields: HashMap<String, String> =
            simd_json::from_slice(&mut payload).expect("payload should be JSON");
        assert_eq!(fields.len(), 2);
        assert_eq!(fields["item"], "book");
        // A string, not the number 1: values are never typed by guessing.
        assert_eq!(fields["qty"], "1");
    }

    #[test]
    fn given_entry_should_set_stream_and_entry_id_headers() {
        let source = RedisSource::new(1, test_config(), None);
        let stream_header = HeaderValue::try_from("orders").expect("valid header value");
        let entry = test_entry("1795271805964-0", &[("item", b"book")]);

        let message = source
            .entry_to_message(&stream_header, &entry)
            .expect("entry should convert")
            .expect("entry should not be skipped");

        assert_eq!(header_text(&message, &STREAM_HEADER_KEY), "orders");
        assert_eq!(
            header_text(&message, &ENTRY_ID_HEADER_KEY),
            "1795271805964-0"
        );
        assert_eq!(message.headers.as_ref().map(BTreeMap::len), Some(2));
    }

    // A message read again after a Nack keeps its ID, so a consumer can drop
    // the duplicate.
    #[test]
    fn given_entry_should_set_message_id_from_entry_id() {
        let source = RedisSource::new(1, test_config(), None);
        let stream_header = HeaderValue::try_from("orders").expect("valid header value");
        let entry = test_entry("1795271805964-3", &[("item", b"book")]);

        let message = source
            .entry_to_message(&stream_header, &entry)
            .expect("entry should convert")
            .expect("entry should not be skipped");

        assert_eq!(message.id, Some((1_795_271_805_964_u128 << 64) | 3));
    }

    // EntryId: the parser shared by restore_last_id and entry_to_message.

    #[test]
    fn given_entry_id_should_put_milliseconds_in_upper_half_and_sequence_in_lower() {
        let entry_id: EntryId = "1795271896222-1".parse().expect("valid entry ID");
        let message_id = u128::from(entry_id);
        assert_eq!(message_id >> 64, 1_795_271_896_222);
        assert_eq!(message_id & u128::from(u64::MAX), 1);
    }

    #[test]
    fn given_milliseconds_only_entry_id_should_use_sequence_zero() {
        let entry_id: EntryId = "1795271896222".parse().expect("valid entry ID");
        assert_eq!(u128::from(entry_id), 1_795_271_896_222_u128 << 64);
    }

    #[test]
    fn given_later_entry_id_should_give_larger_message_id() {
        let ordered = [
            "0-1",
            "1795271896222-0",
            "1795271896222-1",
            "1795271896223-0",
        ];
        let message_ids: Vec<u128> = ordered
            .iter()
            .map(|entry_id| u128::from(entry_id.parse::<EntryId>().expect("valid entry ID")))
            .collect();
        assert!(message_ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(message_ids[0], 1);
    }

    #[test]
    fn given_position_above_last_generated_id_should_be_ahead_of_stream() {
        assert!(RedisSource::is_ahead_of_stream("2000-0", "6-0").unwrap());
        assert!(RedisSource::is_ahead_of_stream("6-3", "6-2").unwrap());
    }

    #[test]
    fn given_position_at_or_below_last_generated_id_should_not_be_ahead_of_stream() {
        assert!(!RedisSource::is_ahead_of_stream("6-2", "6-2").unwrap());
        assert!(!RedisSource::is_ahead_of_stream("6-1", "6-2").unwrap());
        assert!(!RedisSource::is_ahead_of_stream("5-9", "6-0").unwrap());
    }

    #[test]
    fn given_invalid_entry_id_when_comparing_with_stream_should_fail() {
        assert!(RedisSource::is_ahead_of_stream("abc", "6-0").is_err());
        assert!(RedisSource::is_ahead_of_stream("6-0", "abc").is_err());
    }

    #[test]
    fn given_invalid_entry_id_should_not_parse() {
        for entry_id in ["hello", "12-abc", "-1", "", "1-2-3"] {
            assert!(
                entry_id.parse::<EntryId>().is_err(),
                "entry ID {entry_id:?}"
            );
        }
    }

    // A value that is not UTF-8 skips the entry (Ok(None)) instead of failing
    // the batch, which would repeat on every poll.
    #[test]
    fn given_non_utf8_value_should_skip_entry() {
        let source = RedisSource::new(1, test_config(), None);
        let stream_header = HeaderValue::try_from("orders").expect("valid header value");
        let entry = test_entry(
            "1795271805964-0",
            &[("item", b"book"), ("blob", &[0xff, 0xfe])],
        );

        let result = source.entry_to_message(&stream_header, &entry);
        assert!(matches!(result, Ok(None)));
    }

    // Only a BulkString is borrowed. Other value types are converted to text.
    #[test]
    fn given_integer_field_should_become_json_string() {
        let source = RedisSource::new(1, test_config(), None);
        let stream_header = HeaderValue::try_from("orders").expect("valid header value");
        let mut entry = test_entry("1795271805964-0", &[("item", b"book")]);
        entry.map.insert("qty".to_string(), Value::Int(42));

        let message = source
            .entry_to_message(&stream_header, &entry)
            .expect("entry should convert")
            .expect("entry should not be skipped");

        let mut payload = message.payload.clone();
        let fields: HashMap<String, String> =
            simd_json::from_slice(&mut payload).expect("payload should be JSON");
        assert_eq!(fields["item"], "book");
        assert_eq!(fields["qty"], "42");
    }
}
