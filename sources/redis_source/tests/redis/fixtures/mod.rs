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
use integration::harness::{TestBinaryError, TestFixture};
use redis::AsyncCommands;
use std::collections::HashMap;

mod container;

use container::RedisContainer;

pub const STREAM_NAME: &str = "iggy_test_entries";

const ENV_SOURCE_CONNECTION_STRING: &str =
    "IGGY_CONNECTORS_SOURCE_REDIS_PLUGIN_CONFIG_CONNECTION_STRING";
const ENV_SOURCE_STREAM_NAME: &str = "IGGY_CONNECTORS_SOURCE_REDIS_PLUGIN_CONFIG_STREAM_NAME";
const ENV_SOURCE_BLOCK_TIME: &str = "IGGY_CONNECTORS_SOURCE_REDIS_PLUGIN_CONFIG_BLOCK_TIME";
const ENV_SOURCE_BATCH_SIZE: &str = "IGGY_CONNECTORS_SOURCE_REDIS_PLUGIN_CONFIG_BATCH_SIZE";
const ENV_SOURCE_STREAM: &str = "IGGY_CONNECTORS_SOURCE_REDIS_STREAMS_0_STREAM";
const ENV_SOURCE_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_REDIS_STREAMS_0_TOPIC";
const ENV_SOURCE_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_REDIS_STREAMS_0_SCHEMA";
const ENV_SOURCE_PATH: &str = "IGGY_CONNECTORS_SOURCE_REDIS_PATH";

// Short, so a test waiting for "nothing new" does not wait long.
const TEST_BLOCK_TIME: &str = "200ms";
// Small, so a backlog of a dozen entries takes several XREAD pages.
pub const SMALL_BATCH_SIZE: usize = 5;
pub const BACKLOG_ENTRY_COUNT: usize = 12;

struct RedisFixture {
    container: RedisContainer,
    batch_size: usize,
}

impl RedisFixture {
    async fn start(batch_size: usize) -> Result<Self, TestBinaryError> {
        Ok(Self {
            container: RedisContainer::start().await?,
            batch_size,
        })
    }

    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection, String> {
        redis::Client::open(self.container.connection_string.as_str())
            .map_err(|error| format!("Invalid Redis URL: {error}"))?
            .get_multiplexed_async_connection()
            .await
            .map_err(|error| format!("Failed to connect to Redis: {error}"))
    }

    // XADD with a Redis-generated ID. Returns the ID.
    async fn add_entry(&self, fields: &[(&str, &[u8])]) -> Result<String, String> {
        let mut connection = self.connection().await?;
        connection
            .xadd(STREAM_NAME, "*", fields)
            .await
            .map_err(|error| format!("XADD failed: {error}"))
    }

    fn runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([
            (
                ENV_SOURCE_CONNECTION_STRING.to_string(),
                self.container.connection_string.clone(),
            ),
            (ENV_SOURCE_STREAM_NAME.to_string(), STREAM_NAME.to_string()),
            (
                ENV_SOURCE_BLOCK_TIME.to_string(),
                TEST_BLOCK_TIME.to_string(),
            ),
            (
                ENV_SOURCE_BATCH_SIZE.to_string(),
                self.batch_size.to_string(),
            ),
            (
                ENV_SOURCE_STREAM.to_string(),
                integration::harness::seeds::names::STREAM.to_string(),
            ),
            (
                ENV_SOURCE_TOPIC.to_string(),
                integration::harness::seeds::names::TOPIC.to_string(),
            ),
            (ENV_SOURCE_SCHEMA.to_string(), "json".to_string()),
            (
                ENV_SOURCE_PATH.to_string(),
                "libiggy_connector_redis_source".to_string(),
            ),
        ])
    }
}

pub struct RedisSourceFixture(RedisFixture);

impl RedisSourceFixture {
    pub async fn add_entry(&self, fields: &[(&str, &[u8])]) -> Result<String, String> {
        self.0.add_entry(fields).await
    }

    pub async fn delete_stream(&self) -> Result<(), String> {
        let mut connection = self.0.connection().await?;
        connection
            .del(STREAM_NAME)
            .await
            .map_err(|error| format!("DEL failed: {error}"))
    }

    pub async fn add_entry_with_id(
        &self,
        id: &str,
        fields: &[(&str, &[u8])],
    ) -> Result<String, String> {
        let mut connection = self.0.connection().await?;
        connection
            .xadd(STREAM_NAME, id, fields)
            .await
            .map_err(|error| format!("XADD failed: {error}"))
    }
}

#[async_trait]
impl TestFixture for RedisSourceFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self(RedisFixture::start(100).await?))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.runtime_envs()
    }
}

/// The stream already holds a backlog when the connector starts, and
/// `batch_size` is small, so the first read takes several pages.
pub struct RedisSourceBacklogFixture {
    fixture: RedisFixture,
    pub entry_ids: Vec<String>,
}

#[async_trait]
impl TestFixture for RedisSourceBacklogFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let fixture = RedisFixture::start(SMALL_BATCH_SIZE).await?;
        let mut entry_ids = Vec::with_capacity(BACKLOG_ENTRY_COUNT);
        for index in 0..BACKLOG_ENTRY_COUNT {
            let id = fixture
                .add_entry(&[("index", index.to_string().as_bytes())])
                .await
                .map_err(|message| TestBinaryError::FixtureSetup {
                    fixture_type: "RedisSourceBacklogFixture".to_string(),
                    message,
                })?;
            entry_ids.push(id);
        }
        Ok(Self { fixture, entry_ids })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.fixture.runtime_envs()
    }
}

/// The configured key holds a string, not a stream, before the connector
/// starts, so `open()` must refuse it.
pub struct RedisSourceWrongKeyTypeFixture(RedisFixture);

#[async_trait]
impl TestFixture for RedisSourceWrongKeyTypeFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let fixture = RedisFixture::start(100).await?;
        let mut connection =
            fixture
                .connection()
                .await
                .map_err(|message| TestBinaryError::FixtureSetup {
                    fixture_type: "RedisSourceWrongKeyTypeFixture".to_string(),
                    message,
                })?;
        let _: () = connection
            .set(STREAM_NAME, "not a stream")
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "RedisSourceWrongKeyTypeFixture".to_string(),
                message: format!("SET failed: {error}"),
            })?;
        Ok(Self(fixture))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.runtime_envs()
    }
}
