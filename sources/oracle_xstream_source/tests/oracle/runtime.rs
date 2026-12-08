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

//! The connector as the connectors runtime runs it: the runtime loads the plugin, reads the rows of an outbound server
//! and writes them to a topic of a real Iggy server. The runtime process needs the Oracle client library, so run this
//! test where the library is installed (see the README).

use std::collections::HashMap;
use std::fs;
use std::time::Duration;

use async_trait::async_trait;
use iggy_common::MessageClient;
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{CommitPolicy, Consumer, Identifier, PollOptions, PollingStrategy};
use iggy_connector_sdk::ConnectorState;
use integration::harness::{TestBinaryError, TestFixture, seeds};
use integration::iggy_harness;
use serde_json::Value;
use tokio::time::{sleep, timeout};

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;

const ENV_PREFIX: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_XSTREAM_PLUGIN_CONFIG";
const ENV_STREAM: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_XSTREAM_STREAMS_0_STREAM";
const ENV_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_XSTREAM_STREAMS_0_TOPIC";
const ENV_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_XSTREAM_STREAMS_0_SCHEMA";
const STREAM_SCHEMA: &str = "json";
const ROW_COUNT: usize = 3;
const POLL_BATCH: u32 = 10;
const RETRY_INTERVAL: Duration = Duration::from_millis(200);
const DELIVERY_DEADLINE: Duration = Duration::from_secs(120);
const CONSUMER_NAME: &str = "oracle_test_consumer";
const STATE_FILE: &str = "source_oracle_xstream.state";
const STATE_CONNECTOR_NAME: &str = "Oracle source";
const STATE_PRODUCED_FIELD: usize = 3;
const STATE_ACKED_POSITION_FIELD: usize = 2;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
const PROCESSED: &str = "PROCESSED";

struct OracleRuntimeFixture {
    oracle: OracleFixture,
}

#[async_trait]
impl TestFixture for OracleRuntimeFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let env = OracleEnv::require().ok_or_else(|| TestBinaryError::InvalidState {
            message: "the ORACLE_XSTREAM_* settings of the README are missing".to_string(),
        })?;
        let oracle = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY, V VARCHAR2(50))")]);
        Ok(Self { oracle })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = HashMap::new();
        for (field, value) in self.oracle.plugin_settings(&[&self.oracle.table("T")]) {
            envs.insert(format!("{ENV_PREFIX}_{field}"), value);
        }
        envs.insert(ENV_STREAM.to_string(), seeds::names::STREAM.to_string());
        envs.insert(ENV_TOPIC.to_string(), seeds::names::TOPIC.to_string());
        envs.insert(ENV_SCHEMA.to_string(), STREAM_SCHEMA.to_string());
        envs
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/oracle/runtime.toml")),
    seed = seeds::connector_stream
)]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_committed_rows_when_runtime_runs_the_source_should_write_them_to_the_topic(
    harness: &TestHarness,
    fixture: OracleRuntimeFixture,
) {
    let table = fixture.oracle.table("T");
    let mut script = String::new();
    for id in 1..=ROW_COUNT {
        script.push_str(&format!(
            "INSERT INTO {table} VALUES ({id}, 'row_{id}');\nCOMMIT;\n"
        ));
    }
    fixture.oracle.sql(&script);

    let client = harness.root_client().await.expect("root client");
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream id");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic id");
    let consumer = Consumer::new(CONSUMER_NAME.try_into().expect("consumer id"));

    let mut events: Vec<Value> = Vec::new();
    let mut last_error = None;
    timeout(DELIVERY_DEADLINE, async {
        while events.len() < ROW_COUNT {
            match client
                .poll_messages(
                    &stream_id,
                    &topic_id,
                    DEFAULT_PARTITION_ID,
                    &consumer,
                    &PollingStrategy::next(),
                    PollOptions {
                        count: POLL_BATCH,
                        commit: CommitPolicy::OnRead,
                        ..PollOptions::default()
                    },
                )
                .await
            {
                Ok(polled) => {
                    for message in polled.messages {
                        events
                            .push(serde_json::from_slice(&message.payload).expect("JSON payload"));
                    }
                }
                Err(error) => last_error = Some(error),
            }
            sleep(RETRY_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {ROW_COUNT} events within {DELIVERY_DEADLINE:?}, got {}, last poll error: {last_error:?}",
            events.len()
        )
    });

    assert_eq!(
        events.len(),
        ROW_COUNT,
        "expected exactly {ROW_COUNT} events"
    );
    for (index, event) in events.iter().enumerate() {
        let id = index + 1;
        assert_eq!(event["table"], table);
        assert_eq!(event["op"], "insert");
        assert_eq!(event["after"]["ID"], id);
        assert_eq!(event["after"]["V"], format!("row_{id}"));
    }

    let state_file = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .state_path()
        .join(STATE_FILE);
    let acknowledged = timeout(DELIVERY_DEADLINE, async {
        loop {
            if let Ok(bytes) = fs::read(&state_file)
                && let Some(state) =
                    ConnectorState(bytes).deserialize::<Value>(STATE_CONNECTOR_NAME, 0)
                && state[STATE_PRODUCED_FIELD] == ROW_COUNT
            {
                return state;
            }
            sleep(RETRY_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("state file {state_file:?} did not record {ROW_COUNT} acknowledged rows")
    });
    let position: String = acknowledged[STATE_ACKED_POSITION_FIELD]
        .as_array()
        .expect("an acknowledged batch must save the commit position")
        .iter()
        .map(|byte| format!("{:02X}", byte.as_u64().expect("position byte")))
        .collect();

    // The runtime saves the checkpoint before it calls the plugin, so the state file alone does not show that Oracle
    // received the acknowledgement.
    let query = format!(
        "SELECT CASE WHEN processed_low_position >= HEXTORAW('{position}') THEN '{PROCESSED}' ELSE 'PENDING' END FROM dba_xstream_outbound_progress WHERE server_name = '{}';\n",
        fixture.oracle.server()
    );
    timeout(DELIVERY_DEADLINE, async {
        while !fixture.oracle.query_root(&query).contains(PROCESSED) {
            sleep(PROGRESS_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "Oracle did not reach the saved commit position {position} within {DELIVERY_DEADLINE:?}"
        )
    });
}
