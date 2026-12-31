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

//! Connector plugins that misbehave on request. The runtime tests load them to check what one
//! faulty plugin does to the runtime and to the connectors next to it. The SDK macros leave the
//! exported functions out of test builds, so these tests need a library of their own.

use std::time::Duration;

use async_trait::async_trait;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use serde::Deserialize;
use tracing::info;

pub mod foreign_source;

sink_connector!(FaultySink);

/// A sink call that a [`FaultySink`] can be told to panic in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkCall {
    /// `Sink::open`.
    Open,
    /// `Sink::consume`.
    Consume,
    /// `Sink::close`.
    Close,
}

/// Configuration of a [`FaultySink`]. Without any field it behaves.
#[derive(Debug, Deserialize)]
pub struct FaultySinkConfig {
    /// The call that panics.
    panic_in: Option<SinkCall>,
    /// How long `open` takes, in milliseconds.
    open_delay_ms: Option<u64>,
    /// How long `close` takes, in milliseconds.
    close_delay_ms: Option<u64>,
    /// How long each `consume` takes, in milliseconds.
    consume_delay_ms: Option<u64>,
}

/// A sink that accepts every batch, unless its configuration makes it panic, open slowly or
/// close slowly.
#[derive(Debug)]
pub struct FaultySink {
    id: u32,
    panic_in: Option<SinkCall>,
    open_delay: Duration,
    close_delay: Duration,
    consume_delay: Duration,
}

impl FaultySink {
    /// Creates the sink for the connector with the given ID.
    #[must_use]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The SDK passes the deserialized configuration by value"
    )]
    pub fn new(id: u32, config: FaultySinkConfig) -> Self {
        Self {
            id,
            panic_in: config.panic_in,
            open_delay: Duration::from_millis(config.open_delay_ms.unwrap_or_default()),
            close_delay: Duration::from_millis(config.close_delay_ms.unwrap_or_default()),
            consume_delay: Duration::from_millis(config.consume_delay_ms.unwrap_or_default()),
        }
    }

    fn panic_if_told(&self, call: SinkCall) {
        assert_ne!(
            self.panic_in,
            Some(call),
            "Faulty sink connector with ID: {} panics in {call:?} as configured",
            self.id
        );
    }
}

#[async_trait]
impl Sink for FaultySink {
    async fn open(&mut self) -> Result<(), Error> {
        info!(
            "Opening faulty sink connector with ID: {} in {:?}",
            self.id, self.open_delay
        );
        if !self.open_delay.is_zero() {
            tokio::time::sleep(self.open_delay).await;
        }
        self.panic_if_told(SinkCall::Open);
        info!("Opened faulty sink connector with ID: {}", self.id);
        Ok(())
    }

    async fn consume(
        &self,
        _topic_metadata: &TopicMetadata,
        _messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        self.panic_if_told(SinkCall::Consume);
        info!(
            "Faulty sink connector with ID: {} consumes {} messages in {:?}",
            self.id,
            messages.len(),
            self.consume_delay
        );
        if !self.consume_delay.is_zero() {
            tokio::time::sleep(self.consume_delay).await;
        }
        info!(
            "Faulty sink connector with ID: {} consumed {} messages",
            self.id,
            messages.len()
        );
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!(
            "Closing faulty sink connector with ID: {} in {:?}",
            self.id, self.close_delay
        );
        if !self.close_delay.is_zero() {
            tokio::time::sleep(self.close_delay).await;
        }
        self.panic_if_told(SinkCall::Close);
        info!("Faulty sink connector with ID: {} is closed.", self.id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[tokio::test]
    async fn given_zero_delays_when_opening_and_closing_many_instances_should_not_sleep() {
        const ITERATIONS: u32 = 200;
        let started = Instant::now();
        for id in 1..=ITERATIONS {
            let mut sink = FaultySink::new(
                id,
                FaultySinkConfig {
                    panic_in: None,
                    open_delay_ms: None,
                    close_delay_ms: None,
                    consume_delay_ms: None,
                },
            );
            sink.open().await.expect("zero-delay open should succeed");
            sink.close().await.expect("zero-delay close should succeed");
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(100),
            "zero delays should not await a timer tick, took {elapsed:?}"
        );
    }
}
