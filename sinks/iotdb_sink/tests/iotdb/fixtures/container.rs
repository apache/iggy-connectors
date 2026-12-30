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

use std::time::Duration;

use iggy_connector_testing::unique_container_name;
use integration::harness::TestBinaryError;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};

const IOTDB_IMAGE: &str = "docker.io/apache/iotdb";
const IOTDB_TAG: &str = "2.0.10-standalone";
const IOTDB_REST_PORT: u16 = 18080;
const IOTDB_READY_MESSAGE: &str = "DataNode is set up successfully";
const IOTDB_STARTUP_TIMEOUT: Duration = Duration::from_secs(180);

pub struct IotdbContainer {
    _container: ContainerAsync<GenericImage>,
    pub base_url: String,
}

impl IotdbContainer {
    pub async fn start(timestamp_precision: Option<&str>) -> Result<Self, TestBinaryError> {
        let precision = timestamp_precision.unwrap_or("ms");
        let command = startup_command(precision);
        let container = GenericImage::new(IOTDB_IMAGE, IOTDB_TAG)
            .with_exposed_port(IOTDB_REST_PORT.tcp())
            .with_wait_for(WaitFor::message_on_stdout(IOTDB_READY_MESSAGE))
            .with_startup_timeout(IOTDB_STARTUP_TIMEOUT)
            .with_cmd(["bash", "-c", command.as_str()])
            .with_mapped_port(0, IOTDB_REST_PORT.tcp())
            .with_container_name(unique_container_name("iotdb"))
            .start()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "IotdbContainer".to_string(),
                message: format!("Failed to start IoTDB container: {error}"),
            })?;

        let port = container
            .ports()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "IotdbContainer".to_string(),
                message: format!("Failed to get IoTDB ports: {error}"),
            })?
            .map_to_host_port_ipv4(IOTDB_REST_PORT)
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "IotdbContainer".to_string(),
                message: "No host mapping for IoTDB REST port 18080".to_string(),
            })?;

        Ok(Self {
            _container: container,
            base_url: format!("http://127.0.0.1:{port}"),
        })
    }
}

fn startup_command(timestamp_precision: &str) -> String {
    format!(
        "set -e; \
         sed -i '/^MEMORY_SIZE=/d' /iotdb/conf/datanode-env.sh; \
         echo 'MEMORY_SIZE=768M' >> /iotdb/conf/datanode-env.sh; \
         sed -i '/^enable_rest_service=/d' /iotdb/conf/iotdb-system.properties; \
         echo 'enable_rest_service=true' >> /iotdb/conf/iotdb-system.properties; \
         sed -i '/^rest_service_port=/d' /iotdb/conf/iotdb-system.properties; \
         echo 'rest_service_port={IOTDB_REST_PORT}' >> /iotdb/conf/iotdb-system.properties; \
         sed -i '/^timestamp_precision=/d' /iotdb/conf/iotdb-system.properties; \
         echo 'timestamp_precision={timestamp_precision}' >> /iotdb/conf/iotdb-system.properties; \
         exec /iotdb/sbin/entrypoint.sh all"
    )
}
