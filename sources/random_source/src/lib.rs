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

//! Produces random JSON records in batches and checkpoints the acknowledged count.

use async_trait::async_trait;
use iggy_common::{HeaderKey, HeaderValue};
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source,
    source::SourceBatchResult, source_connector,
};
use rand::{
    RngExt,
    distr::{Alphanumeric, Uniform},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::{sync::Mutex, time::sleep};
use tracing::{error, info};
use uuid::Uuid;

source_connector!(RandomSource);

const CONNECTOR_NAME: &str = "Random source";

const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_KEY_COUNT: u32 = 16;

/// Resumes generation from the last acknowledged batch after a restart.
#[derive(Debug)]
pub struct RandomSource {
    id: u32,
    max_count: Option<usize>,
    interval: Duration,
    messages_range: (u32, u32),
    payload_size: u32,
    key_header: Option<String>,
    key_count: Option<u32>,
    /// The parsed `key_header` and `key_count`, set by `open`.
    keys: Option<Keys>,
    state: Mutex<State>,
    pending_state: Mutex<Option<State>>,
}

/// Controls the polling interval, batch size range, payload size and message limit.
#[derive(Debug, Serialize, Deserialize)]
pub struct RandomSourceConfig {
    interval: Option<String>,
    max_count: Option<usize>,
    messages_range: Option<(u32, u32)>,
    payload_size: Option<u32>,
    /// A header that carries the key `key-<n % key_count>` of message `n`.
    key_header: Option<String>,
    /// The number of distinct keys in `key_header`.
    key_count: Option<u32>,
}

/// Puts `key-<n % count>` in `header` of message `n`.
#[derive(Debug)]
struct Keys {
    header: HeaderKey,
    count: NonZeroUsize,
}

impl Keys {
    fn parse(header: Option<&str>, count: Option<u32>) -> Result<Option<Self>, Error> {
        let Some(header) = header else {
            return Ok(None);
        };
        let header = HeaderKey::try_from(header)
            .map_err(|error| Error::InvalidConfigValue(format!("key_header: {error}")))?;
        let count = usize::try_from(count.unwrap_or(DEFAULT_KEY_COUNT))
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| Error::InvalidConfigValue("key_count must be at least 1".to_owned()))?;
        Ok(Some(Self { header, count }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    messages_produced: usize,
}

impl RandomSource {
    /// Restores the produced count, starting at zero if the saved state is absent or invalid.
    #[must_use]
    pub fn new(id: u32, config: RandomSourceConfig, state: Option<ConnectorState>) -> Self {
        let interval = config
            .interval
            .and_then(|value| humantime::parse_duration(&value).ok())
            .unwrap_or(DEFAULT_INTERVAL);

        let restored_state = state
            .and_then(|s| s.deserialize::<State>(CONNECTOR_NAME, id))
            .inspect(|s| {
                info!(
                    "Restored state for {CONNECTOR_NAME} connector with ID: {id}. \
                     Messages produced: {}",
                    s.messages_produced
                );
            });

        Self {
            id,
            max_count: config.max_count,
            interval,
            messages_range: config.messages_range.unwrap_or((10, 50)),
            payload_size: config.payload_size.unwrap_or(100),
            key_header: config.key_header,
            key_count: config.key_count,
            keys: None,
            state: Mutex::new(restored_state.unwrap_or(State {
                messages_produced: 0,
            })),
            pending_state: Mutex::new(None),
        }
    }

    fn serialize_state(&self, state: &State) -> Option<ConnectorState> {
        ConnectorState::serialize(state, CONNECTOR_NAME, self.id)
    }

    /// The key header of the message with the absolute index `index`, `None` without a
    /// configured `key_header`.
    fn key_headers(&self, index: usize) -> Result<Option<BTreeMap<HeaderKey, HeaderValue>>, Error> {
        let Some(keys) = &self.keys else {
            return Ok(None);
        };
        let value = HeaderValue::try_from(format!("key-{}", index % keys.count).as_str())
            .map_err(|error| Error::InvalidConfigValue(format!("key_header value: {error}")))?;
        Ok(Some(BTreeMap::from([(keys.header.clone(), value)])))
    }

    fn generate_messages(
        &self,
        produced: usize,
        remaining: Option<usize>,
    ) -> Result<Vec<ProducedMessage>, Error> {
        let mut messages = Vec::new();
        let mut rng = rand::rng();
        let distribution = Uniform::new(self.messages_range.0, self.messages_range.1)
            .map_err(|error| Error::InvalidConfigValue(format!("messages_range: {error}")))?;
        let messages_count = rng.sample(distribution) as usize;
        let messages_count =
            remaining.map_or(messages_count, |remaining| messages_count.min(remaining));
        for offset in 0..messages_count {
            let record = Record {
                id: Uuid::new_v4(),
                title: "Hello".to_string(),
                name: "World".to_string(),
                text: self.generate_random_text(),
            };
            let Ok(payload) = simd_json::to_vec(&record) else {
                error!(
                    "Failed to serialize record by random source connector with ID: {}",
                    self.id
                );
                continue;
            };

            let message = ProducedMessage {
                id: None,
                headers: self.key_headers(produced.wrapping_add(offset))?,
                checksum: None,
                timestamp: None,
                origin_timestamp: None,
                payload,
            };
            messages.push(message);
        }
        Ok(messages)
    }

    fn generate_random_text(&self) -> String {
        let mut rng = rand::rng();
        let text: String = (0..self.payload_size)
            .map(|_| rng.sample(Alphanumeric) as char)
            .collect();
        text
    }
}

#[async_trait]
impl Source for RandomSource {
    async fn open(&mut self) -> Result<(), iggy_connector_sdk::Error> {
        self.keys = Keys::parse(self.key_header.as_deref(), self.key_count)?;
        let keys = &self.keys;
        info!(
            "Opened random source connector with ID: {}. Interval: {:#?}, max offset: {:#?}, messages range: {} - {}, payload size: {}, keys: {keys:?}",
            self.id,
            self.interval,
            self.max_count,
            self.messages_range.0,
            self.messages_range.1,
            self.payload_size
        );
        Ok(())
    }

    async fn poll(&self) -> Result<ProducedMessages, iggy_connector_sdk::Error> {
        sleep(self.interval).await;
        let messages_produced = self.state.lock().await.messages_produced;
        if let Some(max_count) = self.max_count
            && messages_produced >= max_count
        {
            info!(
                "Reached max number of {max_count} messages for {CONNECTOR_NAME} connector with ID: {}",
                self.id
            );
            return Ok(ProducedMessages {
                schema: Schema::Json,
                messages: vec![],
                state: None,
            });
        }

        let remaining = self
            .max_count
            .map(|max_count| max_count.saturating_sub(messages_produced));
        let messages = self.generate_messages(messages_produced, remaining)?;
        let candidate_state = State {
            messages_produced: messages_produced.saturating_add(messages.len()),
        };
        let persisted_state = self.serialize_state(&candidate_state).ok_or_else(|| {
            Error::Serialization("failed to serialize random source state".to_string())
        })?;
        *self.pending_state.lock().await = Some(candidate_state.clone());
        info!(
            "{CONNECTOR_NAME} connector with ID: {} generated {} messages. Total produced: {}",
            self.id,
            messages.len(),
            candidate_state.messages_produced
        );

        Ok(ProducedMessages {
            schema: Schema::Json,
            messages,
            state: Some(persisted_state),
        })
    }

    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        let candidate_state = self.pending_state.lock().await.take();
        if result == SourceBatchResult::Ack
            && let Some(candidate_state) = candidate_state
        {
            *self.state.lock().await = candidate_state;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        let state = self.state.lock().await;
        info!(
            "{CONNECTOR_NAME} connector with ID: {} closed. Total messages produced: {}",
            self.id, state.messages_produced
        );
        drop(state);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    id: Uuid,
    title: String,
    name: String,
    text: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> RandomSourceConfig {
        RandomSourceConfig {
            interval: Some("100ms".to_string()),
            max_count: Some(100),
            messages_range: Some((5, 10)),
            payload_size: Some(50),
            key_header: None,
            key_count: None,
        }
    }

    #[tokio::test]
    async fn given_invalid_key_config_when_opening_should_fail_at_start() {
        for (key_header, key_count) in [("", None), ("host", Some(0))] {
            let mut config = test_config();
            config.key_header = Some(key_header.to_owned());
            config.key_count = key_count;
            let mut source = RandomSource::new(1, config, None);

            let result = source.open().await;

            assert!(
                matches!(result, Err(Error::InvalidConfigValue(_))),
                "{key_header:?}, {key_count:?}: {result:?}"
            );
        }
        // Without a key header the key count is not used.
        let mut config = test_config();
        config.key_count = Some(0);
        assert!(RandomSource::new(1, config, None).open().await.is_ok());
    }

    #[tokio::test]
    async fn given_key_header_when_polling_should_cycle_the_keys() {
        let mut config = test_config();
        config.key_header = Some("host".to_owned());
        config.key_count = Some(3);
        config.messages_range = Some((7, 8));
        let mut source = RandomSource::new(1, config, None);
        source.open().await.expect("open should succeed");
        let name = HeaderKey::try_from("host").expect("header key");

        let produced = source.poll().await.expect("poll should succeed");
        let keys: Vec<String> = produced
            .messages
            .iter()
            .map(|message| {
                let headers = message.headers.as_ref().expect("message should be keyed");
                String::from_utf8(headers[&name].as_bytes().to_vec()).expect("utf-8 header value")
            })
            .collect();

        assert_eq!(
            keys,
            [
                "key-0", "key-1", "key-2", "key-0", "key-1", "key-2", "key-0"
            ]
        );

        let mut unkeyed = RandomSource::new(1, test_config(), None);
        unkeyed.open().await.expect("open should succeed");
        let messages = unkeyed.poll().await.expect("poll should succeed").messages;
        assert!(!messages.is_empty());
        assert!(messages.iter().all(|message| message.headers.is_none()));
    }

    #[tokio::test]
    async fn given_non_increasing_message_ranges_when_polling_should_return_config_error() {
        for messages_range in [(0, 0), (5, 5), (10, 5)] {
            let mut config = test_config();
            config.messages_range = Some(messages_range);
            let source = RandomSource::new(1, config, None);
            let error = source
                .poll()
                .await
                .expect_err("an invalid range must return an error instead of panicking");
            assert!(
                matches!(error, Error::InvalidConfigValue(ref reason) if reason.contains("messages_range")),
                "range {messages_range:?} returned the wrong error: {error:?}"
            );
            assert_eq!(source.state.lock().await.messages_produced, 0);
            assert!(source.pending_state.lock().await.is_none());
        }
    }

    #[test]
    fn given_persisted_state_should_restore_messages_produced() {
        let state = State {
            messages_produced: 500,
        };

        let serialized = rmp_serde::to_vec(&state).expect("Failed to serialize state");
        let connector_state = ConnectorState(serialized);

        let src = RandomSource::new(1, test_config(), Some(connector_state));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let restored = src.state.lock().await;
            assert_eq!(restored.messages_produced, 500);
        });
    }

    #[test]
    fn given_no_state_should_start_fresh() {
        let src = RandomSource::new(1, test_config(), None);

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let state = src.state.lock().await;
            assert_eq!(state.messages_produced, 0);
        });
    }

    #[test]
    fn given_invalid_state_should_start_fresh() {
        let invalid_state = ConnectorState(b"not valid msgpack".to_vec());
        let src = RandomSource::new(1, test_config(), Some(invalid_state));

        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let state = src.state.lock().await;
            assert_eq!(state.messages_produced, 0);
        });
    }

    #[test]
    fn state_should_be_serializable_and_deserializable() {
        let original = State {
            messages_produced: 1000,
        };

        let serialized = rmp_serde::to_vec(&original).expect("Failed to serialize");
        let deserialized: State =
            rmp_serde::from_slice(&serialized).expect("Failed to deserialize");

        assert_eq!(original.messages_produced, deserialized.messages_produced);
    }

    #[test]
    fn serialize_state_helper_should_produce_valid_connector_state() {
        let src = RandomSource::new(1, test_config(), None);
        let state = State {
            messages_produced: 42,
        };

        let bytes = src
            .serialize_state(&state)
            .expect("state should be serializable")
            .0;
        let restored: State = rmp_serde::from_slice(&bytes).expect("Failed to deserialize state");
        assert_eq!(restored.messages_produced, 42);
    }

    #[test]
    fn given_nack_when_batch_is_staged_should_keep_committed_state() {
        let src = RandomSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let produced = src.poll().await.expect("poll should succeed");
            assert!(!produced.messages.is_empty());

            src.on_batch_result(SourceBatchResult::Nack)
                .await
                .expect("NACK should be applied");

            assert_eq!(src.state.lock().await.messages_produced, 0);
            assert!(src.pending_state.lock().await.is_none());
        });
    }

    #[test]
    fn given_ack_when_batch_is_staged_should_commit_candidate_state() {
        let src = RandomSource::new(1, test_config(), None);
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let produced = src.poll().await.expect("poll should succeed");
            let count = produced.messages.len();

            src.on_batch_result(SourceBatchResult::Ack)
                .await
                .expect("ACK should be applied");

            assert_eq!(src.state.lock().await.messages_produced, count);
            assert!(src.pending_state.lock().await.is_none());
        });
    }
}
