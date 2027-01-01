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

//! A source plugin that is slow or fails on request. The runtime tests load it to check what a
//! source whose plugin calls take time or fail does to the runtime and to the sources next to it.
//! The SDK macros leave the exported functions out of test builds, so these tests need a library
//! of their own.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source, source_connector,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::info;

source_connector!(SlowSource);

const CONNECTOR_NAME: &str = "Slow source";
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Configuration of a [`SlowSource`]. Without any field it polls one message every 50 ms.
#[derive(Debug, Deserialize)]
pub struct SlowSourceConfig {
    /// How long `open` takes, in milliseconds.
    open_delay_ms: Option<u64>,
    /// How long `close` takes, in milliseconds.
    close_delay_ms: Option<u64>,
    /// How long `on_batch_result` takes, in milliseconds.
    batch_result_delay_ms: Option<u64>,
    /// How long each `poll` waits before it returns a message, in milliseconds.
    poll_interval_ms: Option<u64>,
    /// How many of the first polls of each instance return an error.
    failing_polls: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct State {
    delivered: u64,
}

/// A source that produces one numbered message per poll and saves the count of delivered
/// messages as its state.
#[derive(Debug)]
pub struct SlowSource {
    id: u32,
    open_delay: Duration,
    close_delay: Duration,
    batch_result_delay: Duration,
    poll_interval: Duration,
    failing_polls: AtomicU64,
    delivered: AtomicU64,
    pending: Mutex<Option<u64>>,
}

impl SlowSource {
    /// Creates the source for the connector with the given ID and restores its count.
    #[must_use]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The SDK passes the deserialized configuration by value"
    )]
    pub fn new(id: u32, config: SlowSourceConfig, state: Option<ConnectorState>) -> Self {
        let delivered = state
            .and_then(|state| state.deserialize::<State>(CONNECTOR_NAME, id))
            .map_or(0, |state| state.delivered);
        info!("Slow source connector with ID: {id} restored delivered: {delivered}");
        Self {
            id,
            open_delay: Duration::from_millis(config.open_delay_ms.unwrap_or_default()),
            close_delay: Duration::from_millis(config.close_delay_ms.unwrap_or_default()),
            batch_result_delay: Duration::from_millis(
                config.batch_result_delay_ms.unwrap_or_default(),
            ),
            poll_interval: config
                .poll_interval_ms
                .map_or(DEFAULT_POLL_INTERVAL, Duration::from_millis),
            failing_polls: AtomicU64::new(config.failing_polls.unwrap_or_default()),
            delivered: AtomicU64::new(delivered),
            pending: Mutex::new(None),
        }
    }
}

#[async_trait]
impl Source for SlowSource {
    async fn open(&mut self) -> Result<(), Error> {
        info!(
            "Opening slow source connector with ID: {} in {:?}",
            self.id, self.open_delay
        );
        tokio::time::sleep(self.open_delay).await;
        info!("Opened slow source connector with ID: {}", self.id);
        Ok(())
    }

    async fn poll(&self) -> Result<ProducedMessages, Error> {
        tokio::time::sleep(self.poll_interval).await;
        if self
            .failing_polls
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(Error::Storage("the test asked this poll to fail".into()));
        }
        let number = self.delivered.load(Ordering::SeqCst) + 1;
        let state =
            ConnectorState::serialize(&State { delivered: number }, CONNECTOR_NAME, self.id)
                .ok_or_else(|| {
                    Error::Serialization("failed to serialize the slow source state".into())
                })?;
        *self.pending.lock().await = Some(number);
        Ok(ProducedMessages {
            schema: Schema::Json,
            messages: vec![ProducedMessage {
                id: None,
                checksum: None,
                timestamp: None,
                origin_timestamp: None,
                headers: None,
                payload: format!(r#"{{"number":{number}}}"#).into_bytes(),
            }],
            state: Some(state),
        })
    }

    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        tokio::time::sleep(self.batch_result_delay).await;
        let pending = self.pending.lock().await.take();
        if result == SourceBatchResult::Ack
            && let Some(number) = pending
        {
            self.delivered.store(number, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!(
            "Closing slow source connector with ID: {} in {:?}",
            self.id, self.close_delay
        );
        tokio::time::sleep(self.close_delay).await;
        info!(
            "Slow source connector with ID: {} is closed. Delivered: {}",
            self.id,
            self.delivered.load(Ordering::SeqCst)
        );
        Ok(())
    }
}
