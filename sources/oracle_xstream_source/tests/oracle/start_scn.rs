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

use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Error, Source};
use serde_json::Value;
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{DEFAULT_DEADLINE, SavedState, collect, poll_before, row_id, settle};

const ROWS: usize = 3;
const ROW_TABLE: (&str, &str) = ("T", "(ID NUMBER PRIMARY KEY)");
/// The largest SCN that a version 1 position holds, the same value as in the connector.
const VERSION_1_MAX_SCN: u64 = (1 << 47) - 1;
/// Long enough for several idle receives, which return after about 2 seconds each on 19c.
const QUIET_OBSERVATION: Duration = Duration::from_secs(20);

fn ids(events: &[(u128, Value)]) -> Vec<Value> {
    events
        .iter()
        .map(|(_, event)| event["after"]["ID"].clone())
        .collect()
}

fn fixture_with_committed_rows(env: OracleEnv) -> (OracleFixture, Vec<u64>) {
    let fixture = OracleFixture::start(env, &[ROW_TABLE]);
    let scns = commit_rows(&fixture);
    (fixture, scns)
}

/// Commits `ROWS` rows into `T`, one transaction each, and returns their commit SCNs.
fn commit_rows(fixture: &OracleFixture) -> Vec<u64> {
    let table = fixture.table("T");
    for id in 1..=ROWS {
        fixture.sql(&format!("INSERT INTO {table} VALUES ({id});\nCOMMIT;\n"));
    }
    let scns = fixture.commit_scns(&table);
    assert_eq!(scns.len(), ROWS, "expected one commit SCN per row");
    scns
}

/// Inserts the row after the committed ones and checks that the source delivers it.
async fn insert_and_collect_new_row(
    fixture: &OracleFixture,
    source: &OracleSource,
    state: &mut Option<ConnectorState>,
) {
    let new_row = ROWS + 1;
    fixture.sql(&format!(
        "INSERT INTO {} VALUES ({new_row});\nCOMMIT;\n",
        fixture.table("T")
    ));
    let events = collect(source, state, 1).await;
    assert_eq!(events[0].1["after"]["ID"], new_row);
}

/// A start SCN equal to the commit SCN of a transaction includes that transaction.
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
    assert_eq!(
        ids(&events),
        [2, 3],
        "rows from the start SCN on, in commit order"
    );
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// The rows of a transaction carry change SCNs below its commit SCN when other transactions commit in between. A start
/// SCN equal to that commit SCN delivers every row of the transaction and nothing that committed before it.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_equal_to_the_commit_scn_of_a_multi_row_transaction_when_opening_should_deliver_all_its_rows()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[ROW_TABLE]);
    let table = fixture.table("T");
    // The autonomous transactions advance the SCN between the two inserts, so the change SCNs of rows 1 and 2 lie below
    // the commit SCN of their transaction.
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1);\n\
         DECLARE PRAGMA AUTONOMOUS_TRANSACTION; BEGIN INSERT INTO {table} VALUES (100); COMMIT; END;\n/\n\
         INSERT INTO {table} VALUES (2);\n\
         DECLARE PRAGMA AUTONOMOUS_TRANSACTION; BEGIN INSERT INTO {table} VALUES (101); COMMIT; END;\n/\n\
         COMMIT;\n\
         INSERT INTO {table} VALUES (3);\nCOMMIT;\n"
    ));
    let scns = fixture.commit_scns(&table);
    assert!(
        scns[0] == scns[1] && scns[3] < scns[0] && scns[4] < scns[0],
        "{scns:?}: rows 1 and 2 share a commit SCN above the autonomous commits of rows 100 and 101"
    );
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[0]);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 3).await;
    assert_eq!(
        ids(&events),
        [1, 2, 3],
        "the whole transaction committed at the start SCN, then the next one"
    );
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
    let mut state = None;
    insert_and_collect_new_row(&fixture, &source, &mut state).await;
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
    fixture.close(source).await;

    let mut again = fixture.config(None, None);
    again.start_scn = Some(scns[0]);
    let mut restarted = OracleSource::new(1, again, state.take());
    restarted.open().await.expect("reopen");
    insert_and_collect_new_row(&fixture, &restarted, &mut state).await;
    settle(&restarted, &mut state).await;
    restarted.close().await.expect("close");
}

/// A new outbound server has no processed low position yet, and on 19.3 it accepted a start SCN below the start SCN
/// of its capture process and delivered from that start SCN on, without an error. The connector refuses such a start
/// at `open`, and a start at the capture start delivers every row.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_below_the_capture_start_when_opening_should_refuse_it_and_deliver_from_the_capture_start()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1);\nCOMMIT;\nINSERT INTO {table} VALUES (2);\nCOMMIT;\n"
    ));
    let capture_start = fixture.capture_start_scn();
    let mut below = fixture.config(None, None);
    below.start_scn = Some(capture_start - 1);
    let mut refused = OracleSource::new(1, below, None);
    let error = refused
        .open()
        .await
        .expect_err("start_scn below the capture start");
    assert!(
        matches!(&error, Error::InitError(reason) if reason.contains(&capture_start.to_string()) && reason.contains("ALTER_OUTBOUND")),
        "{error:?}"
    );

    let mut at_start = fixture.config(None, None);
    at_start.start_scn = Some(capture_start);
    let mut source = OracleSource::new(1, at_start, None);
    source.open().await.expect("open at the capture start");
    let mut state = None;
    let events = collect(&source, &mut state, 2).await;
    assert_eq!(ids(&events), [1, 2], "every row since the capture start");
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// Oracle rejects a position below the processed low position, which an acknowledged batch advances. A `start_scn`
/// below it stops the connector with the advice to raise or remove it, also with `allow_position_reset`, which covers
/// a saved position only. Without `start_scn` the connector starts at the server's position.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_below_the_low_position_when_opening_should_stop_even_with_the_position_reset_allowed()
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
    fixture.close(source).await;
    let acked = SavedState::acked_position(state.as_ref().expect("state"));
    fixture.wait_until_processed(&acked);

    let mut stale = fixture.config(None, None);
    stale.start_scn = Some(scns[0]);
    let mut refused = OracleSource::new(1, stale, None);
    let error = refused
        .open()
        .await
        .expect_err("start_scn below the low position");
    let rejected = |error: &Error| matches!(error, Error::InitError(reason) if reason.contains("start_scn") && reason.contains("Remove start_scn") && !reason.contains("allow_position_reset"));
    assert!(rejected(&error), "{error:?}");

    let mut allowed = fixture.config(None, None);
    allowed.start_scn = Some(scns[0]);
    allowed.allow_position_reset = Some(true);
    let mut still_refused = OracleSource::new(1, allowed, None);
    let error = still_refused
        .open()
        .await
        .expect_err("allow_position_reset does not cover start_scn");
    assert!(rejected(&error), "{error:?}");

    let mut resumed = OracleSource::new(1, fixture.config(None, None), None);
    resumed.open().await.expect("open without start_scn");
    let mut resumed_state = None;
    insert_and_collect_new_row(&fixture, &resumed, &mut resumed_state).await;
    settle(&resumed, &mut resumed_state).await;
    resumed.close().await.expect("close");
}

/// A session lost before the first acknowledgement leaves no saved position, so the connector attaches at `start_scn`
/// again and delivers the rows from there once.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_killed_session_before_the_first_acknowledgement_when_polling_should_attach_at_start_scn_again()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let (fixture, scns) = fixture_with_committed_rows(env);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[1]);
    config.reattach_backoff = Some("1s".to_owned());
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    fixture.kill_outbound_session();

    let (mut failures, mut rows, mut last_error) = (0, Vec::new(), None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while rows.len() < ROWS - 1 && Instant::now() < deadline {
        match poll_before(&source, deadline).await {
            Ok(batch) => {
                rows.extend(
                    batch
                        .messages
                        .iter()
                        .map(|message| row_id(&message.payload)),
                );
                source
                    .on_batch_result(SourceBatchResult::Ack)
                    .await
                    .expect("acknowledgement");
            }
            Err(error) => {
                failures += 1;
                last_error = Some(error);
            }
        }
    }
    assert!(
        failures > 0,
        "the connector did not notice the killed session"
    );
    assert_eq!(
        rows,
        [2, 3],
        "{failures} polls failed, the last error was {last_error:?}"
    );
    let mut state = None;
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// The connect user of the outbound server is a common user with only the grants that the README lists for a login user
/// other than the administrator. The strict checks of a first start, the conversion of the SCN and the attach all work
/// with those grants.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_connect_user_with_the_documented_grants_when_opening_at_start_scn_should_deliver_from_there()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start_as_connect_user(env, &[ROW_TABLE]);
    let scns = commit_rows(&fixture);
    let table = fixture.table("T");
    let mut config = fixture.config(None, Some(&[&table]));
    config.start_scn = Some(scns[1]);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open as the connect user");
    let mut state = None;
    let events = collect(&source, &mut state, ROWS - 1).await;
    assert_eq!(ids(&events), [2, 3], "rows from the start SCN on");
    insert_and_collect_new_row(&fixture, &source, &mut state).await;
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// Oracle accepts a start SCN above its current SCN, also the largest 64 bit value, and delivers nothing until the
/// database reaches it. A row committed after the open does not arrive, and the position of the server does not move,
/// so a later start at an earlier SCN still delivers every row (measured on 19.3).
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_start_scn_ahead_of_the_database_when_opening_should_deliver_nothing_and_keep_the_position()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let (fixture, scns) = fixture_with_committed_rows(env);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(u64::MAX);
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    fixture.sql(&format!(
        "INSERT INTO {} VALUES ({});\nCOMMIT;\n",
        fixture.table("T"),
        ROWS + 1
    ));
    let deadline = Instant::now() + QUIET_OBSERVATION;
    while Instant::now() < deadline {
        let batch = poll_before(&source, deadline + DEFAULT_DEADLINE)
            .await
            .expect("poll");
        assert!(
            batch.messages.is_empty(),
            "a start SCN ahead of the database must hold every change back: {}",
            String::from_utf8_lossy(&batch.messages[0].payload)
        );
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .expect("acknowledgement");
    }
    fixture.close(source).await;

    let mut again = fixture.config(None, None);
    again.start_scn = Some(scns[0]);
    let mut reopened = OracleSource::new(1, again, None);
    reopened.open().await.expect("reopen at the first commit");
    let mut state = None;
    let events = collect(&reopened, &mut state, ROWS + 1).await;
    assert_eq!(
        ids(&events),
        [1, 2, 3, 4],
        "the attach ahead of the database must leave every change in place"
    );
    settle(&reopened, &mut state).await;
    reopened.close().await.expect("close");
}

/// The position for `start_scn` is built in the format that the outbound server reports as `LCRID_VERSION`. A server
/// with version 1 positions delivers from the start SCN, and a restart with its saved position continues after it.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_an_outbound_server_with_version_1_positions_when_opening_at_start_scn_should_deliver_from_there()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start_with_lcrid_version(env, &[ROW_TABLE], 1);
    let scns = commit_rows(&fixture);
    let mut config = fixture.config(None, None);
    config.start_scn = Some(scns[1]);
    let mut source = OracleSource::new(1, config, None);
    source
        .open()
        .await
        .expect("open at start_scn on a version 1 server");
    let mut state = None;
    let events = collect(&source, &mut state, ROWS - 1).await;
    assert_eq!(ids(&events), [2, 3], "rows from the start SCN on");
    settle(&source, &mut state).await;
    fixture.close(source).await;

    let mut restarted = OracleSource::new(1, fixture.config(None, None), state.take());
    restarted
        .open()
        .await
        .expect("reopen with a version 1 saved position");
    insert_and_collect_new_row(&fixture, &restarted, &mut state).await;
    settle(&restarted, &mut state).await;
    restarted.close().await.expect("close");
}

/// A version 1 position holds an SCN up to 2^47 - 1. The 19.33 client aborted the process for a larger SCN instead of
/// returning an error, so `open` refuses it before the conversion. The largest SCN that fits attaches and waits.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_an_outbound_server_with_version_1_positions_when_opening_beyond_its_largest_scn_should_refuse_it()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start_with_lcrid_version(env, &[ROW_TABLE], 1);
    let mut beyond = fixture.config(None, None);
    beyond.start_scn = Some(VERSION_1_MAX_SCN + 1);
    let mut refused = OracleSource::new(1, beyond, None);
    let error = refused
        .open()
        .await
        .expect_err("start_scn beyond a version 1 position");
    assert!(
        matches!(&error, Error::InitError(reason) if reason.contains(&VERSION_1_MAX_SCN.to_string()) && reason.contains("version 1")),
        "{error:?}"
    );

    let mut largest = fixture.config(None, None);
    largest.start_scn = Some(VERSION_1_MAX_SCN);
    let mut source = OracleSource::new(1, largest, None);
    source
        .open()
        .await
        .expect("open at the largest SCN of a version 1 position");
    fixture.close(source).await;
}
