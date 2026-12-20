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
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::value::CqlTimestamp;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::Duration;
use testcontainers_modules::cassandra::Cassandra;
use testcontainers_modules::scylladb::ScyllaDB;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ContainerRequest, Image, ImageExt};

const CQL_PORT: u16 = 9042;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);
const SCHEMA: [&str; 2] = [
    "CREATE KEYSPACE iggy WITH replication = {'class':'SimpleStrategy','replication_factor':1}",
    "CREATE TABLE iggy.readings (device text, ts timestamp, temp double, note text, PRIMARY KEY (device, ts))",
];

/// A single-node cluster with the table `iggy.readings`, and a session to read it.
pub struct CqlContainer<I: Image> {
    _container: ContainerAsync<I>,
    host: String,
    session: Session,
}

/// One row of `iggy.readings`, with the write timestamp of `temp` in microseconds.
#[derive(Debug, PartialEq)]
pub struct Reading {
    pub device: String,
    pub ts: CqlTimestamp,
    pub temp: Option<f64>,
    pub note: Option<String>,
    pub temp_written_at: Option<u64>,
}

pub async fn start_cassandra() -> CqlContainer<Cassandra> {
    CqlContainer::start(
        Cassandra::default().with_container_name(unique_container_name("cassandra")),
    )
    .await
}

pub async fn start_scylla() -> CqlContainer<ScyllaDB> {
    // Without these limits, ScyllaDB claims most of the memory and every CPU of the machine.
    let image = ScyllaDB::default()
        .with_cmd([
            "--smp",
            "1",
            "--memory",
            "750M",
            "--overprovisioned",
            "1",
            "--developer-mode",
            "1",
        ])
        .with_container_name(unique_container_name("scylladb"));
    CqlContainer::start(image).await
}

impl<I: Image> CqlContainer<I> {
    async fn start(request: ContainerRequest<I>) -> Self {
        let container = request
            .with_startup_timeout(STARTUP_TIMEOUT)
            .start()
            .await
            .expect("the database container should start");
        // The driver reaches each node at the address the node reports, with the port of its
        // first connection, so a port that Docker maps to another number never reaches it.
        let address = container
            .get_bridge_ip_address()
            .await
            .expect("the container should have a bridge address");
        let host = SocketAddr::new(address, CQL_PORT).to_string();
        let session = SessionBuilder::new()
            .known_node(&host)
            .build()
            .await
            .expect("the test session should connect");
        for statement in SCHEMA {
            session
                .query_unpaged(statement, ())
                .await
                .expect("the test schema should be created");
        }
        Self {
            _container: container,
            host,
            session,
        }
    }

    /// Every row of `iggy.readings`, ordered by device.
    pub async fn rows(&self) -> Vec<Reading> {
        let mut readings: Vec<Reading> = self
            .session
            .query_unpaged(
                "SELECT device, ts, temp, note, writetime(temp) FROM iggy.readings",
                (),
            )
            .await
            .expect("the rows should be readable")
            .into_rows_result()
            .expect("the query should return rows")
            .rows::<(
                String,
                CqlTimestamp,
                Option<f64>,
                Option<String>,
                Option<i64>,
            )>()
            .expect("the columns should match `Reading`")
            .map(|row| {
                let (device, ts, temp, note, written_at) = row.expect("the row should decode");
                Reading {
                    device,
                    ts,
                    temp,
                    note,
                    temp_written_at: written_at.map(|micros| {
                        u64::try_from(micros).expect("the tests write positive timestamps")
                    }),
                }
            })
            .collect();
        readings.sort_by(|left, right| left.device.cmp(&right.device));
        readings
    }

    /// The smallest sink configuration that writes to `iggy.readings`.
    pub fn sink_config(&self) -> Value {
        json!({ "hosts": [self.host], "keyspace": "iggy", "table": "readings" })
    }
}
