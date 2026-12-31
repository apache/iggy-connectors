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

//! Behavior of `start_scn` against a real `XStream` outbound server.

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::{Error, Source};
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{SavedState, collect, settle};

const ROWS: i64 = 3;

/// The commit SCNs of the rows 1 to `ROWS`. The table has `ROWDEPENDENCIES`, so `ORA_ROWSCN` is the exact commit SCN of
/// the row and not the SCN of its block.
fn commit_scns(fixture: &OracleFixture, pdb: &str, table: &str) -> Vec<u64> {
    fixture
        .query_root(&format!(
            "ALTER SESSION SET CONTAINER = {pdb};\nSET HEADING OFF\nSELECT ORA_ROWSCN FROM {table} ORDER BY ID;\n"
        ))
        .split_whitespace()
        .map(|scn| scn.parse().expect("numeric SCN"))
        .collect()
}

fn fixture_with_committed_rows(env: OracleEnv) -> (OracleFixture, Vec<u64>) {
    let pdb = env.pdb.clone();
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY) ROWDEPENDENCIES")]);
    let table = fixture.table("T");
    for id in 1..=ROWS {
        fixture.sql(&format!("INSERT INTO {table} VALUES ({id});\nCOMMIT;\n"));
    }
    let scns = commit_scns(&fixture, &pdb, &table);
    assert_eq!(scns.len(), 3, "expected one commit SCN per row");
    (fixture, scns)
}

/// A start SCN equal to the commit SCN of a transaction includes that transaction. The snapshot of a later release
/// reads `AS OF SCN S`, which includes the same transaction, so it starts the stream at `S + 1`.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_equal_to_a_commit_scn_when_opening_should_deliver_that_transaction_first()
{
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let (fixture, scns) = fixture_with_committed_rows(env);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[1]);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 2).await;
    let ids: Vec<_> = events
        .iter()
        .map(|(_, event)| event["after"]["ID"].clone())
        .collect();
    assert_eq!(ids, [2, 3], "rows from the start SCN on, in commit order");
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// A start SCN above the last change delivers nothing from before it.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_after_the_last_change_when_opening_should_deliver_only_later_changes() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let (fixture, scns) = fixture_with_committed_rows(env);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[2] + 1);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    let new_row = ROWS + 1;
    fixture.sql(&format!(
        "INSERT INTO {} VALUES ({new_row});\nCOMMIT;\n",
        fixture.table("T")
    ));
    let mut state = None;
    let events = collect(&source, &mut state, 1).await;
    assert_eq!(events[0].1["after"]["ID"], new_row);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// The saved position decides where a restarted source continues, whatever `start_scn` says.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_saved_position_and_start_scn_when_restarting_should_continue_from_the_saved_position()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let (fixture, scns) = fixture_with_committed_rows(env);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[0]);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    let mut state = None;
    collect(&source, &mut state, 3).await;
    settle(&source, &mut state).await;
    source.close().await.expect("close");

    let mut again = fixture.config(None, None);
    again.start_scn = Some(scns[0]);
    let mut restarted = OracleSource::new(1, again, state.take());
    restarted.open().await.expect("reopen");
    let new_row = ROWS + 1;
    fixture.sql(&format!(
        "INSERT INTO {} VALUES ({new_row});\nCOMMIT;\n",
        fixture.table("T")
    ));
    let events = collect(&restarted, &mut state, 1).await;
    assert_eq!(events[0].1["after"]["ID"], new_row);
    settle(&restarted, &mut state).await;
    restarted.close().await.expect("close");
}

/// Oracle rejects a position below the processed low position, which an acknowledged batch advances. The same rule as
/// for a saved position applies: stop with advice, or skip the gap when `allow_position_reset` says so.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_below_the_low_position_when_opening_should_stop_unless_the_position_reset_is_allowed()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let (fixture, scns) = fixture_with_committed_rows(env);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[0]);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    let mut state = None;
    collect(&source, &mut state, 3).await;
    settle(&source, &mut state).await;
    source.close().await.expect("close");
    let acked = SavedState::acked_position(state.as_ref().expect("state"));
    fixture.wait_until_processed(&acked);

    let mut stale = fixture.config(None, None);
    stale.start_scn = Some(scns[0]);
    let mut refused = OracleSource::new(1, stale, None);
    let error = refused
        .open()
        .await
        .expect_err("start_scn below the low position");
    assert!(
        matches!(&error, Error::InitError(reason) if reason.contains("start_scn") && reason.contains("allow_position_reset")),
        "{error:?}"
    );

    let mut allowed = fixture.config(None, None);
    allowed.start_scn = Some(scns[0]);
    allowed.allow_position_reset = Some(true);
    let mut resumed = OracleSource::new(1, allowed, None);
    resumed.open().await.expect("open with position reset");
    let new_row = ROWS + 1;
    fixture.sql(&format!(
        "INSERT INTO {} VALUES ({new_row});\nCOMMIT;\n",
        fixture.table("T")
    ));
    let mut resumed_state = None;
    let events = collect(&resumed, &mut resumed_state, 1).await;
    assert_eq!(events[0].1["after"]["ID"], new_row);
    settle(&resumed, &mut resumed_state).await;
    resumed.close().await.expect("close");
}
