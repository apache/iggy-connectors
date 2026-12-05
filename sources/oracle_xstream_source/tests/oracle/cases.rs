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

//! Behavior of the source against a real outbound server: order of changes, DDL, and the acknowledgement protocol.

use std::collections::HashSet;
use std::time::Instant;

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Source};
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{DEFAULT_DEADLINE, acknowledge, collect, settle};

fn ops(events: &[(u128, serde_json::Value)]) -> Vec<&str> {
    events
        .iter()
        .map(|(_, event)| event["op"].as_str().expect("op"))
        .collect()
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_insert_update_and_delete_of_one_row_when_polling_should_keep_the_commit_order() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY, V VARCHAR2(20))")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1, 'new');\nCOMMIT;\nUPDATE {table} SET V = 'changed' WHERE ID = 1;\nCOMMIT;\nDELETE FROM {table} WHERE ID = 1;\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 3).await;
    assert_eq!(ops(&events), ["insert", "update", "delete"]);
    assert_eq!(events[1].1["before"]["V"], "new");
    assert_eq!(events[1].1["after"]["V"], "changed");
    assert_eq!(events[2].1["before"]["V"], "changed");
    assert!(events[2].1["after"].is_null());
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_column_added_between_two_rows_when_polling_should_deliver_the_ddl_between_them() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1);\nCOMMIT;\nALTER TABLE {table} ADD (W VARCHAR2(10));\nINSERT INTO {table} VALUES (2, 'wide');\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 3).await;
    assert_eq!(ops(&events), ["insert", "ddl", "insert"]);
    assert_eq!(events[1].1["command"], "ALTER TABLE");
    assert_eq!(events[2].1["after"]["W"], "wide");
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_table_created_after_the_server_when_polling_should_deliver_the_ddl_before_its_rows()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("OLD", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("LATE");
    fixture.sql(&format!(
        "CREATE TABLE {table} (ID NUMBER PRIMARY KEY);\nINSERT INTO {table} VALUES (1);\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 2).await;
    assert_eq!(ops(&events), ["ddl", "insert"]);
    assert_eq!(events[0].1["command"], "CREATE TABLE");
    assert_eq!(events[1].1["table"], table);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// A rejected batch must come back unchanged, and the rows must not count as delivered until one batch is acknowledged.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_rejected_batch_when_polling_again_should_resend_the_same_messages() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1);\nINSERT INTO {table} VALUES (2);\nINSERT INTO {table} VALUES (3);\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    let mut first = Vec::new();
    while first.is_empty() && Instant::now() < deadline {
        first = source.poll().await.expect("poll").messages;
        if first.is_empty() {
            acknowledge(&source).await;
        }
    }
    assert!(!first.is_empty(), "no batch arrived");
    source
        .on_batch_result(SourceBatchResult::Nack)
        .await
        .expect("nack");

    let second = source.poll().await.expect("poll after the nack").messages;
    let ids = |messages: &[iggy_connector_sdk::ProducedMessage]| {
        messages
            .iter()
            .map(|message| message.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&first), ids(&second));
    acknowledge(&source).await;

    let mut state: Option<ConnectorState> = None;
    let mut delivered: HashSet<_> = ids(&second).into_iter().collect();
    for (id, _) in collect(&source, &mut state, 3 - delivered.len()).await {
        assert!(delivered.insert(Some(id)), "a change arrived twice");
    }
    assert_eq!(delivered.len(), 3);
    source.close().await.expect("close");
}
