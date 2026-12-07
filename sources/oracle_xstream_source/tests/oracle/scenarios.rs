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

//! Behavior of the source against a real XStream outbound server that the smoke test does not cover. The fixture
//! writes the SQL that the manual scenarios of the README asked a person to run.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Error, Source};
use serde_json::Value;
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{DEFAULT_DEADLINE, acknowledge, row_id, settle};

const NO_REPLAY_OBSERVATION: Duration = Duration::from_secs(20);
const SPLIT_BATCH_EVENTS: usize = 100;
const LARGE_TRANSACTION_ROWS: usize = 350;
const EXCLUDED_ROWS: usize = 20_000;
const UNSUPPORTED_COLUMN: &str = "C";
/// A poll that only skips rows must not last for the whole excluded transaction. The cap is loose on purpose, because
/// the longest poll also holds the idle receive of Oracle and the poll that delivers the kept row.
const LONGEST_SKIPPING_POLL: Duration = Duration::from_secs(8);

fn insert_rows(table: &str, rows: usize) -> String {
    format!(
        "BEGIN\n  FOR i IN 1..{rows} LOOP\n    INSERT INTO {table} VALUES (i);\n  END LOOP;\n  COMMIT;\nEND;\n/\n"
    )
}

/// One transaction of 350 rows arrives in order across several batches, each row once. After the last acknowledgement
/// a restarted source must not deliver any of it again.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_large_transaction_when_restarting_after_it_should_not_replay_any_row() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&insert_rows(&fixture.table("T"), LARGE_TRANSACTION_ROWS));

    let config = || fixture.config(Some(SPLIT_BATCH_EVENTS), None);
    let mut source = OracleSource::new(1, config(), None);
    source.open().await.expect("open");
    let (mut ids, mut rows, mut batches) = (HashSet::new(), Vec::new(), 0);
    let mut state = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while ids.len() < LARGE_TRANSACTION_ROWS && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        batches += usize::from(!batch.messages.is_empty());
        for message in &batch.messages {
            assert!(
                ids.insert(message.id.expect("message id")),
                "duplicate id in one run"
            );
            rows.push(row_id(&message.payload));
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert_eq!(ids.len(), LARGE_TRANSACTION_ROWS);
    settle(&source, &mut state).await;
    assert!(batches > 1, "the transaction was not split across batches");
    assert!(
        rows.windows(2).all(|pair| pair[0] < pair[1]),
        "rows out of order"
    );
    source.close().await.expect("close");

    let mut restarted = OracleSource::new(1, config(), state);
    restarted.open().await.expect("reopen");
    let until = Instant::now() + NO_REPLAY_OBSERVATION;
    while Instant::now() < until {
        let batch = restarted.poll().await.expect("poll");
        for message in &batch.messages {
            assert!(
                !ids.contains(&message.id.expect("message id")),
                "a row was replayed after the final acknowledgement"
            );
        }
        acknowledge(&restarted).await;
    }
    restarted.close().await.expect("close");
}

/// The same transaction. The test stops after its first batch and starts again with the last checkpoint it saw. The
/// first batch ends inside the transaction, so a checkpoint is unlikely, and the test does not check whether one
/// exists. Oracle replays the whole transaction. Every row must arrive, and a row delivered before the restart must
/// come back with the same message id.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_restart_in_the_middle_of_a_transaction_when_replaying_should_keep_the_message_ids() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&insert_rows(&fixture.table("T"), LARGE_TRANSACTION_ROWS));

    let config = || fixture.config(Some(SPLIT_BATCH_EVENTS), None);
    let mut source = OracleSource::new(1, config(), None);
    source.open().await.expect("open");
    let mut first = Vec::new();
    let mut state = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while first.is_empty() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        for message in &batch.messages {
            first.push((row_id(&message.payload), message.id.expect("message id")));
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert!(!first.is_empty(), "no batch arrived");
    source.close().await.expect("close");

    let mut restarted = OracleSource::new(1, config(), state);
    restarted.open().await.expect("reopen");
    let mut second: HashMap<i64, u128> = HashMap::new();
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while second.len() < LARGE_TRANSACTION_ROWS && Instant::now() < deadline {
        let batch = restarted.poll().await.expect("poll");
        for message in &batch.messages {
            second.insert(row_id(&message.payload), message.id.expect("message id"));
        }
        acknowledge(&restarted).await;
    }
    assert_eq!(
        second.len(),
        LARGE_TRANSACTION_ROWS,
        "rows missing after the restart"
    );
    for (row, id) in &first {
        assert_eq!(
            second.get(row),
            Some(id),
            "row {row} came back with another id"
        );
    }
    let distinct: HashSet<&u128> = second.values().collect();
    assert_eq!(
        distinct.len(),
        LARGE_TRANSACTION_ROWS,
        "two rows share an id"
    );
    restarted.close().await.expect("close");
}

/// Config: `tables = ["KEPT"]`. One transaction writes 20,000 rows into another table and one row into the kept one.
/// The kept row must arrive, and no poll may last much longer than its budget while the other rows are skipped.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_large_excluded_transaction_when_polling_should_stay_within_the_budget() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[
            ("KEPT", "(ID NUMBER PRIMARY KEY)"),
            ("OTHER", "(ID NUMBER PRIMARY KEY)"),
        ],
    );
    fixture.sql(&format!(
        "BEGIN\n  FOR i IN 1..{EXCLUDED_ROWS} LOOP\n    INSERT INTO {other} VALUES (i);\n  END LOOP;\n  INSERT INTO {kept} VALUES (1);\n  COMMIT;\nEND;\n/\n",
        other = fixture.table("OTHER"),
        kept = fixture.table("KEPT"),
    ));

    let kept_table = fixture.table("KEPT");
    let mut source = OracleSource::new(1, fixture.config(None, Some(&[kept_table.as_str()])), None);
    source.open().await.expect("open");
    let mut longest = Duration::ZERO;
    let mut delivered = Vec::new();
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while delivered.is_empty() && Instant::now() < deadline {
        let started = Instant::now();
        let batch = source.poll().await.expect("poll");
        longest = longest.max(started.elapsed());
        delivered = batch.messages;
        acknowledge(&source).await;
    }
    assert!(!delivered.is_empty(), "the forwarded row never arrived");
    assert_eq!(
        delivered.len(),
        1,
        "a row of the excluded table was delivered"
    );
    let event: Value = serde_json::from_slice(&delivered[0].payload).expect("json payload");
    assert_eq!(
        event["table"], kept_table,
        "the row is not from the kept table"
    );
    assert_eq!(row_id(&delivered[0].payload), 1);
    assert!(longest < LONGEST_SKIPPING_POLL, "a poll lasted {longest:?}");
    source.close().await.expect("close");
}

/// A row with a CLOB column is committed after a plain row. The commit before the CLOB row must be delivered, then the
/// source must stop with an error that names the column.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_unsupported_column_when_polling_should_deliver_earlier_commits_then_stop() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[
            ("PLAIN", "(ID NUMBER PRIMARY KEY)"),
            ("WITH_CLOB", "(ID NUMBER PRIMARY KEY, C CLOB)"),
        ],
    );
    fixture.sql(&format!(
        "INSERT INTO {plain} VALUES (1);\nCOMMIT;\nINSERT INTO {clob} VALUES (1, 'text');\nCOMMIT;\n",
        plain = fixture.table("PLAIN"),
        clob = fixture.table("WITH_CLOB"),
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (0, None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        delivered += batch.messages.len();
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    let clob_table = fixture.table("WITH_CLOB");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message)
            if message.contains("unsupported column") && message.contains(&clob_table) && message.contains(UNSUPPORTED_COLUMN)),
        "{stop:?}"
    );
    assert!(
        delivered > 0,
        "the commit before the unsupported row was not delivered"
    );
}

/// A saved state that belongs to another database must stop the source with an error, before it delivers the row. The
/// saved database name is made up. `multi_pdb.rs` uses a real second PDB, without a saved state.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_state_of_another_database_when_polling_should_stop_without_delivering() {
    #[derive(serde::Serialize)]
    struct SavedState {
        version: u16,
        server_name: String,
        last_acked_position: Option<Vec<u8>>,
        messages_produced: u64,
        source_database: Option<String>,
    }
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&format!(
        "INSERT INTO {} VALUES (1);\nCOMMIT;\n",
        fixture.table("T")
    ));

    let saved = SavedState {
        version: 1,
        server_name: fixture.server().to_owned(),
        last_acked_position: None,
        messages_produced: 0,
        source_database: Some("NOT_THIS_DATABASE".to_owned()),
    };
    let state = ConnectorState::serialize(&saved, "Oracle source", 1).expect("serialize");
    let mut source = OracleSource::new(1, fixture.config(None, None), Some(state));
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (0, None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        delivered += batch.messages.len();
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message) if message.contains("NOT_THIS_DATABASE")),
        "{stop:?}"
    );
    assert_eq!(delivered, 0, "a row of the wrong database was delivered");
}

/// With the state saved after the first row, a restart finds that position below the server's processed low position.
/// It must fail unless `allow_position_reset` is set, and then it must attach.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_saved_position_below_the_low_position_when_opening_should_need_allow_position_reset()
{
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!("INSERT INTO {table} VALUES (1);\nCOMMIT;\n"));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let (mut rows, mut first_state, mut second_inserted) = (0, None, false);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while rows < 2 && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        if !batch.messages.is_empty() {
            rows += batch.messages.len();
            first_state = first_state.or(batch.state);
        }
        acknowledge(&source).await;
        if rows == 1 && !second_inserted {
            fixture.sql(&format!("INSERT INTO {table} VALUES (2);\nCOMMIT;\n"));
            second_inserted = true;
        }
    }
    assert_eq!(rows, 2, "both rows must arrive");
    source.close().await.expect("close");
    let first_state = first_state.expect("state of the first batch");

    let saved = || Some(ConnectorState(first_state.0.clone()));
    let mut refused = OracleSource::new(1, fixture.config(None, None), saved());
    let error = refused.open().await.expect_err("the position is gone");
    assert!(
        error.to_string().contains("allow_position_reset"),
        "{error}"
    );

    let mut allowed_config = fixture.config(None, None);
    allowed_config.allow_position_reset = Some(true);
    let mut allowed = OracleSource::new(1, allowed_config, saved());
    allowed
        .open()
        .await
        .expect("open with allow_position_reset");
    allowed.close().await.expect("close");
}

/// A row with `NVARCHAR2`, `NCHAR` and `VARCHAR2` columns, on a database whose national character set is AL16UTF16.
/// The text of the national columns must arrive as readable UTF-8, with `NCHAR(6)` padded to six characters.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_national_character_columns_when_polling_should_deliver_readable_text() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[(
            "NAMES",
            "(ID NUMBER PRIMARY KEY, NV NVARCHAR2(20), NC NCHAR(6), V VARCHAR2(20))",
        )],
    );
    fixture.sql(&format!(
        "INSERT INTO {} VALUES (1, UNISTR('h\\00e9llo \\2603 \\65e5\\672c'), UNISTR('\\00e9\\00e8\\65e5'), UNISTR('na\\00efve'));\nCOMMIT;\n",
        fixture.table("NAMES")
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut after = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while after.is_none() && Instant::now() < deadline {
        let batch = source.poll().await.expect("poll");
        if let Some(message) = batch.messages.first() {
            let event: Value = serde_json::from_slice(&message.payload).expect("json payload");
            after = Some(event["after"].clone());
        }
        acknowledge(&source).await;
    }
    source.close().await.expect("close");
    let after = after.expect("the row never arrived");
    assert_eq!(after["NV"], "héllo ☃ 日本");
    assert_eq!(after["NC"], "éè日   ");
    assert_eq!(after["V"], "naïve");
}
