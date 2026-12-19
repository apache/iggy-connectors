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
use std::fmt::Write;
use std::fs;
use std::time::Duration;

use async_trait::async_trait;
use iggy_common::MessageClient;
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{CommitPolicy, Consumer, Identifier, PollOptions, PollingStrategy};
use iggy_connector_sdk::ConnectorState;
use integration::harness::{TestBinary, TestBinaryError, TestFixture, seeds};
use integration::iggy_harness;
use serde_json::Value;
use tokio::time::{sleep, timeout};

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::SavedState;

const ENV_PREFIX: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_PLUGIN_CONFIG";
const ENV_STREAM: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_STREAMS_0_STREAM";
const ENV_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_STREAMS_0_TOPIC";
const ENV_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_STREAMS_0_SCHEMA";
const STREAM_SCHEMA: &str = "json";
const ROW_COUNT: usize = 3;
const ROWS_AFTER_RESTART: usize = 2;
const POLL_BATCH: u32 = 10;
const RETRY_INTERVAL: Duration = Duration::from_millis(200);
const DELIVERY_DEADLINE: Duration = Duration::from_secs(120);
const CONSUMER_NAME: &str = "oracle_test_consumer";
const STATE_FILE: &str = "source_oracle.state";

struct OracleRuntimeFixture {
    oracle: OracleFixture,
}

#[async_trait]
impl TestFixture for OracleRuntimeFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let env = OracleEnv::read_validated().map_err(|name| TestBinaryError::InvalidState {
            message: format!("set {name} to run the Oracle runtime test, see the README"),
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

/// Polls the topic as the test consumer until `count` events arrived. The consumer commits on read, so a later call
/// starts after the events of the earlier ones.
async fn poll_events(client: &(impl MessageClient + Sync), count: usize) -> Vec<Value> {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream id");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic id");
    let consumer = Consumer::new(CONSUMER_NAME.try_into().expect("consumer id"));
    let mut events: Vec<Value> = Vec::new();
    let mut last_error = None;
    timeout(DELIVERY_DEADLINE, async {
        while events.len() < count {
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
            "expected {count} events within {DELIVERY_DEADLINE:?}, got {}, last poll error: {last_error:?}",
            events.len()
        )
    });
    events
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/oracle/runtime.toml")),
    seed = seeds::connector_stream
)]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_committed_rows_when_runtime_restarts_the_source_should_write_each_row_once(
    harness: &mut TestHarness,
    fixture: OracleRuntimeFixture,
) {
    let table = fixture.oracle.table("T");
    fixture.oracle.sql(&insert_script(&table, 1..=ROW_COUNT));

    let client = harness.root_client().await.expect("root client");
    let events = poll_events(&client, ROW_COUNT).await;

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
    let acknowledged =
        wait_for_checkpoint_past(&state_file, &event_position(&events[ROW_COUNT - 1])).await;

    // The runtime saves the checkpoint before it calls the plugin, so the state file alone does not show that Oracle
    // received the acknowledgement.
    fixture.oracle.wait_until_processed(&acknowledged);

    let runtime = harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connectors runtime");
    runtime.stop().expect("stop the runtime");
    runtime.start().expect("start the runtime");

    let first_new = ROW_COUNT + 1;
    for id in first_new..=ROW_COUNT + ROWS_AFTER_RESTART {
        fixture.oracle.sql(&insert_script(&table, id..=id));
    }
    let resumed = poll_events(&client, ROWS_AFTER_RESTART).await;
    let ids: Vec<u64> = resumed
        .iter()
        .map(|event| event["after"]["ID"].as_u64().expect("numeric ID"))
        .collect();
    let expected: Vec<u64> = (first_new as u64..).take(ROWS_AFTER_RESTART).collect();
    assert_eq!(
        ids, expected,
        "after the restart the source must continue behind the saved position, without a replay, in commit order"
    );

    let covering_both_commits = wait_for_checkpoint_past(
        &state_file,
        &event_position(&resumed[ROWS_AFTER_RESTART - 1]),
    )
    .await;
    assert!(
        covering_both_commits > acknowledged,
        "the checkpoint did not move behind the commit of the last row"
    );
    fixture.oracle.wait_until_processed(&covering_both_commits);
}

fn event_position(event: &Value) -> Vec<u8> {
    hex::decode(event["position"].as_str().expect("position of the event")).expect("hex position")
}

/// Waits until the saved position lies behind `row_position`, the position of a row that the topic delivered. The
/// position of a commit follows the positions of its rows, so this proves that the commit of that row is saved.
/// Counting produced rows would accept a batch that ends before the commit.
async fn wait_for_checkpoint_past(state_file: &std::path::Path, row_position: &[u8]) -> Vec<u8> {
    timeout(DELIVERY_DEADLINE, async {
        loop {
            if let Ok(bytes) = fs::read(state_file)
                && let Some(state) = SavedState::decode(&ConnectorState(bytes))
                && let Some(position) = state.last_acked_position
                && position.as_slice() > row_position
            {
                return position;
            }
            sleep(RETRY_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "state file {} did not move behind the position of the last delivered row",
            state_file.display()
        )
    })
}

fn insert_script(table: &str, ids: std::ops::RangeInclusive<usize>) -> String {
    let mut script = String::new();
    for id in ids {
        writeln!(script, "INSERT INTO {table} VALUES ({id}, 'row_{id}');")
            .expect("writing to a String cannot fail");
    }
    script.push_str("COMMIT;\n");
    script
}
