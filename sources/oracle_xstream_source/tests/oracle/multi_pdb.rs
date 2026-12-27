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

//! One connector reads one PDB. A CDB with several PDBs needs one outbound server and one connector for each of them,
//! and a connector that meets a change of a second PDB stops. These tests need `ORACLE_XSTREAM_PDB2`, a second PDB
//! that has a `USERS` tablespace.

use std::time::Instant;

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{Error, Source};
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{DEFAULT_DEADLINE, collect, event, poll_before, settle};

const TABLE: (&str, &str) = ("T", "(ID NUMBER PRIMARY KEY)");

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator and a second PDB, see the README"]
async fn given_two_pdbs_with_one_server_each_when_polling_should_report_the_own_pdb_of_each_connector()
 {
    let Some((first_env, second_env)) = OracleEnv::require_two_pdbs() else {
        return;
    };
    let (first_pdb, second_pdb) = (first_env.pdb.clone(), second_env.pdb.clone());
    let first = OracleFixture::start(first_env, &[TABLE]);
    let second = OracleFixture::start(second_env, &[TABLE]);
    let (first_database, second_database) = (
        first.global_name(&first_pdb),
        second.global_name(&second_pdb),
    );
    first.sql(&format!(
        "INSERT INTO {} VALUES (1);\nINSERT INTO {} VALUES (2);\nCOMMIT;\n",
        first.table("T"),
        first.table("T")
    ));
    second.sql(&format!(
        "INSERT INTO {} VALUES (3);\nCOMMIT;\n",
        second.table("T")
    ));

    let mut first_source = OracleSource::new(1, first.config(None, None), None);
    let mut second_source = OracleSource::new(2, second.config(None, None), None);
    first_source.open().await.expect("open the first PDB");
    second_source.open().await.expect("open the second PDB");
    let (mut first_state, mut second_state) = (None, None);
    let first_events = collect(&first_source, &mut first_state, 2).await;
    let second_events = collect(&second_source, &mut second_state, 1).await;
    assert_eq!(first_events.len(), 2);
    assert_eq!(second_events.len(), 1);
    for (_, event) in &first_events {
        assert_eq!(event["source_database"], first_database.as_str());
        assert_eq!(event["table"], first.table("T"));
    }
    assert_eq!(
        second_events[0].1["source_database"],
        second_database.as_str()
    );
    assert_eq!(second_events[0].1["table"], second.table("T"));
    settle(&first_source, &mut first_state).await;
    settle(&second_source, &mut second_state).await;
    first_source.close().await.expect("close");
    second_source.close().await.expect("close");
}

/// The connector learns the database of the outbound server at `open`, before any acknowledgement. When the session is
/// lost before the first acknowledgement, the attach again must keep that database, so the change of the other PDB
/// still stops the connector and is not delivered.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator and a second PDB, see the README"]
async fn given_a_killed_session_before_the_first_acknowledgement_when_the_other_pdb_changes_should_stop_without_delivering_it()
 {
    let Some((first_env, second_env)) = OracleEnv::require_two_pdbs() else {
        return;
    };
    let (first_pdb, second_pdb) = (first_env.pdb.clone(), second_env.pdb.clone());
    let mut fixture = OracleFixture::start(first_env, &[TABLE]);
    fixture.add_pdb(&second_pdb, &[TABLE]);
    let (first_database, second_database) = (
        fixture.global_name(&first_pdb),
        fixture.global_name(&second_pdb),
    );
    let mut config = fixture.config(None, None);
    config.reattach_backoff = Some("1s".to_owned());
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");

    fixture.kill_outbound_session();
    fixture.sql_in(
        &second_pdb,
        &format!("INSERT INTO {} VALUES (2);\nCOMMIT;\n", fixture.table("T")),
    );

    let (mut delivered, mut stop, mut failed_polls) = (Vec::new(), None, 0);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        match poll_before(&source, deadline).await {
            Ok(batch) => {
                delivered.extend(batch.messages);
                stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
            }
            Err(error @ Error::SchemaMismatch(_)) => stop = Some(error),
            Err(_) => failed_polls += 1,
        }
    }
    let stop = stop.expect("the source did not stop");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message) if message.contains(&first_database) && message.contains(&second_database)),
        "{stop:?}"
    );
    assert!(
        failed_polls > 0,
        "the connector did not notice the killed session"
    );
    assert!(
        delivered.is_empty(),
        "the change of the other PDB was delivered: {delivered:?}"
    );
    source.close().await.expect("close");
}

/// The known limit until the connector accepts a list of PDBs: the connector binds to the source database that the
/// outbound server reports at open, and the first change of the other PDB stops it with the names of both. The server
/// does not deliver the two PDBs in the order of the commits, so the insert of the first PDB may or may not arrive before
/// the stop. Nothing of the other PDB may arrive.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator and a second PDB, see the README"]
async fn given_one_server_over_two_pdbs_when_polling_should_stop_at_the_change_of_the_other_pdb() {
    let Some((first_env, second_env)) = OracleEnv::require_two_pdbs() else {
        return;
    };
    let (first_pdb, second_pdb) = (first_env.pdb.clone(), second_env.pdb.clone());
    let mut fixture = OracleFixture::start(first_env, &[TABLE]);
    fixture.add_pdb(&second_pdb, &[TABLE]);
    let (first_database, second_database) = (
        fixture.global_name(&first_pdb),
        fixture.global_name(&second_pdb),
    );
    let table = fixture.table("T");
    fixture.sql_in(
        &second_pdb,
        &format!("INSERT INTO {table} VALUES (2);\nCOMMIT;\n"),
    );
    fixture.sql(&format!("INSERT INTO {table} VALUES (1);\nCOMMIT;\n"));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (Vec::new(), None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        delivered.extend(batch.messages);
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message) if message.contains(&first_database) && message.contains(&second_database)),
        "{stop:?}"
    );
    let events: Vec<_> = delivered
        .iter()
        .map(|message| event(&message.payload))
        .collect();
    assert!(
        events.len() <= 1,
        "more than the one insert of the first PDB arrived: {events:?}"
    );
    assert!(
        events.iter().all(|event| event["op"] == "insert"
            && event["after"]["ID"].as_i64() == Some(1)
            && event["source_database"] == first_database.as_str()),
        "only the insert of the first PDB may arrive: {events:?}"
    );
    source.close().await.expect("close");
}
