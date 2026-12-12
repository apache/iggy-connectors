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

use iggy_connector_testing::unique_container_name;
use integration::harness::TestBinaryError;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};

const REDIS_IMAGE: &str = "redis";
const REDIS_TAG: &str = "7.4-alpine";
const REDIS_PORT: u16 = 6379;

pub(super) struct RedisContainer {
    #[allow(dead_code)]
    container: ContainerAsync<GenericImage>,
    pub(super) connection_string: String,
}

impl RedisContainer {
    pub(super) async fn start() -> Result<Self, TestBinaryError> {
        let container = GenericImage::new(REDIS_IMAGE, REDIS_TAG)
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .with_exposed_port(REDIS_PORT.tcp())
            .with_mapped_port(0, REDIS_PORT.tcp())
            .with_container_name(unique_container_name("redis"))
            .start()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "RedisContainer".to_string(),
                message: format!("Failed to start Redis container: {error}"),
            })?;

        let host_port = container
            .get_host_port_ipv4(REDIS_PORT)
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "RedisContainer".to_string(),
                message: format!("Failed to get Redis port: {error}"),
            })?;

        Ok(Self {
            container,
            connection_string: format!("redis://127.0.0.1:{host_port}"),
        })
    }
}
