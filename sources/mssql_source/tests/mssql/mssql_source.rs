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

use crate::fixtures::{
    DOCUMENTED_GRANTS, MSSQL_ORDERS_INSTANCE, MssqlAllTypesFixture, MssqlCdcDisabledFixture,
    MssqlComputedOnlyFixture, MssqlDuplicateTableFixture, MssqlInvalidCredentialsFixture,
    MssqlLatestStartFixture, MssqlMissingTableFixture, MssqlOlderInstanceHistoryFixture,
    MssqlRestrictedLoginFixture, MssqlRestrictedLoginWithoutOlderRoleFixture,
    MssqlRestrictedLoginWithoutRoleFixture, MssqlSlowPollFixture, MssqlSmallByteBudgetFixture,
    MssqlSourceFixture, MssqlSourceManualScanFixture, MssqlUncapturedTableFixture,
    MssqlUniqueSwapFixture, MssqlUnsupportedTypeFixture,
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use iggy::prelude::IggyClient;
use iggy_common::MessageClient;
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{
    CommitPolicy, Consumer, HeaderKey, Identifier, IggyError, PollOptions, PollingStrategy,
};
use iggy_connector_sdk::api::{ConnectorRuntimeStats, ConnectorStats, ConnectorStatus};
use integration::harness::{ConnectorsRuntimeHandle, TestHarness, seeds};
use integration::iggy_harness;
use reqwest::Client;
use serde::de::IgnoredAny;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::error::Elapsed;
use tokio::time::{Instant, sleep, timeout, timeout_at};

const API_KEY: &str = "test-api-key";
const SOURCE_KEY: &str = "mssql";
const POLL_INTERVAL: Duration = Duration::from_millis(200);
const STATUS_TIMEOUT: Duration = Duration::from_secs(60);
// One `/stats` request may take this long. A wait loop then asks again.
const STATS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(180);
// Time for a duplicate or a late row to show up after the expected count is reached.
const SETTLE_TIME: Duration = Duration::from_secs(2);
// A stuck change is read again once a minute.
const STUCK_RETRY_TIMEOUT: Duration = Duration::from_secs(150);
const HEADER_COMMIT_TIME: &str = "mssql.commit_time";
const STATE_FILE: &str = "source_mssql.state";
// Through "point it back there", which only the message for another fork has.
const DATABASE_CHANGED_MARKER: &str = "Check that connection_string reaches the database the checkpoint was saved for, and point it back there";
const RECONNECT_IDENTITY_MARKER: &str = "but the connection reaches";
const LSN_GAP_MARKER: &str = "were cleaned up";
const RESTART_AFTER_GAP_MARKER: &str = "Restart the connector without resetting its saved state";
// Through the access sentence: an earlier stop of the same test logs that sentence too, so it is
// matched only as part of the gap message.
const GAP_NAMES_UNREADABLE_MARKER: &str = "The login cannot read the change data of capture instance dbo_gated, which may still hold them. It needs SELECT on every captured column of the table and membership in the instance's gating role, if one was set";
const GATED_INSTANCE_SWITCH_MARKER: &str =
    "switches dbo.gated from capture instance dbo_gated_v2 to dbo_gated";
const RESET_AFTER_GAP_MARKER: &str = "Reset the connector's saved state to resume";
const INSTANCE_SWITCH_MARKER: &str =
    "switches dbo.orders from capture instance dbo_orders to dbo_orders_v2";
// The runtime logs this when the source stops itself through on_batch_result.
const RUNTIME_STOP_MARKER: &str = "batch result could not be applied";
const NO_USABLE_INSTANCE_MARKER: &str = "no capture instance of";
// The requirement the zero-minimum hint names, as the README quotes it.
const CHANGE_DATA_ACCESS_MARKER: &str = "membership in the instance's gating role, if one was set";
// The text of error 1222, which sp_cdc_enable_table reports inside its own error 22832.
const LOCK_TIMEOUT_MARKER: &str = "Lock request time out period exceeded";
const INSTANCE_MISSING_MARKER: &str = "no longer exists";
const INSTANCE_UNREADABLE_MARKER: &str =
    "can no longer read the change data of capture instance dbo_gated of dbo.gated";
const EARLIER_INSTANCE_UNREADABLE_MARKER: &str =
    "capture instance dbo_gated of dbo.gated, which can hold changes that dbo_gated_v2 does not";
const TABLE_REPLACED_MARKER: &str = "table dbo.orders is not the table its saved state belongs to. That table is now dbo.orders_old";
const RESPELLED_TABLE_REPLACED_MARKER: &str = "table dbo.Orders is not the table its saved state belongs to. That table is now dbo.orders_old";
const RESPELLED_STATE_MARKER: &str =
    "the state saved under dbo.orders is looked up under dbo.Orders";
const TABLE_NAME_HIDDEN_MARKER: &str = "CDC still lists that table (object_id";
const RESET_AFTER_CAPTURE_MARKER: &str = "so then reset the connector's saved state";
const SAVED_TABLE_GONE_MARKER: &str = "That table no longer has a capture instance";
const SAVED_CHECKPOINT_MARKER: &str = "Saved checkpoint: start_lsn ";
const COLUMN_CHANGED_MARKER: &str = "Restart the connector to read it as";
const LOGIN_FAILED_MARKER: &str = "Login failed";
const TABLE_NOT_FOUND_MARKER: &str = "table dbo.missing does not exist";
const NOT_CAPTURED_MARKER: &str = "has no CDC capture instance";
const DUPLICATE_TABLE_MARKER: &str = "all resolve to";
const COMPUTED_ONLY_MARKER: &str =
    "capture instance dbo_totals of dbo.totals captures only computed columns";
const UNSUPPORTED_TYPE_MARKER: &str = "columns of unsupported types";
const UNSUPPORTED_TYPE_AT_OPEN_MARKER: &str = "Failed to open MSSQL source connector with ID 1: table dbo.types has columns of unsupported types";
const CDC_NOT_ENABLED_MARKER: &str = "CDC is not enabled";
// An undecodable change is reported by the position its table needs next.
const STUCK_MARKER: &str = "is stuck on a change at or after start_lsn";
const STUCK_DEADLINE_MARKER: &str =
    "The source stops with a gap once CDC retention passes start_lsn 0x";
// The SDK logs this for every poll that returns an error.
const POLL_FAILURE_MARKER: &str = "Failed to poll messages";

/// The offset each consumer reads next. The tests keep it and the server stores none, so a poll
/// whose reply is lost is read again from the same place and cannot hide a duplicate. The consumer
/// name is only the key here. One map is enough because nextest runs each test in its own process.
static NEXT_OFFSETS: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

#[derive(Debug)]
struct Received {
    id: u128,
    event: Value,
    commit_time_header: Option<String>,
}

impl Received {
    fn table(&self) -> &str {
        self.event["source"]["table"].as_str().unwrap_or_default()
    }

    fn op(&self) -> &str {
        self.event["op"].as_str().unwrap_or_default()
    }

    /// Where the change is in commit order, in the shape of a saved checkpoint.
    fn position(&self) -> SavedPosition {
        let hex = |field: &str| {
            let text = self.event[field]
                .as_str()
                .unwrap_or_else(|| panic!("{field} is not text"));
            let digits = text
                .strip_prefix("0x")
                .unwrap_or_else(|| panic!("{field} has no 0x prefix: {text}"));
            (0..digits.len())
                .step_by(2)
                .map(|index| {
                    u8::from_str_radix(&digits[index..index + 2], 16)
                        .unwrap_or_else(|_| panic!("{field} is not hex: {text}"))
                })
                .collect::<Vec<u8>>()
        };
        let command_id = self.event["command_id"].as_i64().expect("command_id");
        (
            hex("lsn"),
            i32::try_from(command_id).expect("command_id as i32"),
            hex("seqval"),
        )
    }
}

/// Start LSN, command id and seqval. A tuple orders the way the connector's positions do.
type SavedPosition = (Vec<u8>, i32, Vec<u8>);

// The idle watermark must not skip rows the capture job has not written yet, under concurrent load.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn changes_committed_while_capture_job_runs_are_persisted_once(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    const ORDERS: usize = 200;
    const CUSTOMERS: usize = 300;
    const UPDATE_ROUNDS: usize = 5;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let http = Client::new();
    wait_for_status(&http, runtime, ConnectorStatus::Running).await;

    let orders = async {
        let mut client = fixture.client().await.expect("connect");
        for id in 0..i32::try_from(ORDERS).expect("order count fits in i32") {
            client
                .execute(
                    "INSERT INTO dbo.orders (id, amount) VALUES (@P1, 1.50)",
                    &[&id],
                )
                .await
                .expect("insert order");
        }
    };
    let customers = async {
        fixture
            .execute(&format!(
                "WITH numbers AS (SELECT TOP ({CUSTOMERS}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS id \
                 FROM sys.all_objects) INSERT INTO dbo.customers (id, visits) SELECT id, 0 FROM numbers"
            ))
            .await;
        for _ in 0..UPDATE_ROUNDS {
            fixture
                .execute("UPDATE dbo.customers SET visits = visits + 1")
                .await;
        }
    };
    tokio::join!(orders, customers);

    let expected = ORDERS + CUSTOMERS + CUSTOMERS * UPDATE_ROUNDS;
    let client = harness.root_client().await.expect("root client");
    let received = receive(&client, "mssql_visibility", expected).await;

    assert_unique_ids(&received);
    let counts = count_by_table_and_op(&received);
    assert_eq!(
        counts,
        BTreeMap::from([
            (("customers".to_string(), "insert".to_string()), CUSTOMERS),
            (
                ("customers".to_string(), "update".to_string()),
                CUSTOMERS * UPDATE_ROUNDS
            ),
            (("orders".to_string(), "insert".to_string()), ORDERS),
        ]),
        "every change must arrive exactly once"
    );
    wait_for_status(&http, runtime, ConnectorStatus::Running).await;
}

// Cleanup during an Iggy outage deletes undelivered changes, which must stop the source.
#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn cleanup_past_undelivered_changes_stops_running_source(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    const ORDERS: usize = 20;
    const CLEANED_THROUGH: usize = 15;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connectors runtime")
        .set_iggy_connection_options("reconnection_retries=0");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;

    harness.kill_node(0).expect("kill Iggy server");
    for id in 1..=ORDERS {
        fixture
            .execute(&format!(
                "INSERT INTO dbo.orders (id, amount) VALUES ({id}, 2.00)"
            ))
            .await;
    }
    fixture
        .wait_for_change_rows(MSSQL_ORDERS_INSTANCE, ORDERS)
        .await;
    let low_water_mark = fixture
        .change_lsn(MSSQL_ORDERS_INSTANCE, CLEANED_THROUGH)
        .await;
    fixture
        .cleanup_below(MSSQL_ORDERS_INSTANCE, &low_water_mark)
        .await;

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(runtime, LSN_GAP_MARKER).await;
    wait_for_log(runtime, RUNTIME_STOP_MARKER).await;
}

// Cleanup of only the instance being read stops the running source, but `dbo_orders_v2` still
// holds every change after the checkpoint. A restart with the saved state switches to it without
// loss, so no reset is needed.
#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn restart_after_cleanup_of_only_the_read_instance_switches_without_loss(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    const ORDERS: usize = 20;
    const CLEANED_THROUGH: usize = 15;
    const SECOND_INSTANCE: &str = "dbo_orders_v2";
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connectors runtime")
        .set_iggy_connection_options("reconnection_retries=0");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    fixture.add_orders_instance(SECOND_INSTANCE).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 2.00)")
        .await;
    let mut received = receive_from(harness, "mssql_active_instance_cleanup", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;

    harness.kill_node(0).expect("kill Iggy server");
    for id in 2..=ORDERS {
        fixture
            .execute(&format!(
                "INSERT INTO dbo.orders (id, amount) VALUES ({id}, 2.00)"
            ))
            .await;
    }
    fixture
        .wait_for_change_rows(MSSQL_ORDERS_INSTANCE, ORDERS)
        .await;
    fixture.wait_for_change_rows(SECOND_INSTANCE, ORDERS).await;
    let low_water_mark = fixture
        .change_lsn(MSSQL_ORDERS_INSTANCE, CLEANED_THROUGH)
        .await;
    fixture
        .cleanup_below(MSSQL_ORDERS_INSTANCE, &low_water_mark)
        .await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(runtime, RESTART_AFTER_GAP_MARKER).await;
    wait_for_log(runtime, RUNTIME_STOP_MARKER).await;

    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness.restart_node(0).expect("restart the Iggy server");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_active_instance_cleanup", ORDERS - 1).await);

    assert_eq!(
        received.len(),
        ORDERS,
        "every change must arrive exactly once"
    );
    assert_unique_ids(&received);
    let restarted = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(restarted, INSTANCE_SWITCH_MARKER);
}

// The retry fails on the second bad change before it reaches the minimum check of a normal poll.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn cleanup_past_stuck_change_stops_source_while_another_is_undecodable(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount, note) VALUES (1, 1.00, NCHAR(0xD800))")
        .await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount, note) VALUES (2, 2.00, NCHAR(0xD800))")
        .await;
    fixture.wait_for_change_rows(MSSQL_ORDERS_INSTANCE, 2).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(runtime, STUCK_MARKER).await;

    let second_change = fixture.change_lsn(MSSQL_ORDERS_INSTANCE, 2).await;
    fixture
        .cleanup_below(MSSQL_ORDERS_INSTANCE, &second_change)
        .await;

    wait_for_log_within(runtime, LSN_GAP_MARKER, STUCK_RETRY_TIMEOUT).await;
    wait_for_log(runtime, RUNTIME_STOP_MARKER).await;
}

// A change row without a command id cannot be ordered, so it is stuck with the connection alive
// and the log line carries both ages. The deadline it names is the saved checkpoint, not the
// stuck change. Cleanup to a commit between the two then stops the source, although no unread
// change was deleted.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn stuck_change_deadline_counts_from_the_checkpoint_and_cleanup_before_it_stops_the_source(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_stuck_deadline").await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    let checkpoint = saved_checkpoint_lsn(harness);
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00)")
        .await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (5, 5.00)")
        .await;
    fixture.wait_for_change_rows(MSSQL_ORDERS_INSTANCE, 5).await;
    let between = fixture.change_lsn(MSSQL_ORDERS_INSTANCE, 4).await;
    let stuck = fixture.change_lsn(MSSQL_ORDERS_INSTANCE, 5).await;
    assert!(checkpoint < between && between < stuck);
    fixture
        .execute(&format!(
            "UPDATE cdc.dbo_orders_CT SET __$command_id = NULL WHERE __$start_lsn = {stuck}"
        ))
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(
        runtime,
        &format!("is stuck at start_lsn {stuck} (committed "),
    )
    .await;
    assert_logs_contain(
        runtime,
        &format!(
            "The source stops with a gap once CDC retention passes start_lsn {checkpoint}, where reading resumes (committed "
        ),
    );

    fixture.cleanup_below(MSSQL_ORDERS_INSTANCE, &between).await;
    // The two unread changes are still there. Only the delivered ones were cleaned up.
    let unread = fixture
        .one_word("SELECT CAST(COUNT(*) AS VARCHAR(10)) FROM cdc.dbo_orders_CT")
        .await;
    assert_eq!(unread, "2");

    wait_for_log_within(runtime, LSN_GAP_MARKER, STUCK_RETRY_TIMEOUT).await;
    wait_for_log(runtime, RUNTIME_STOP_MARKER).await;
}

// The backup postdates the checkpoint, so only recovery_fork_guid reveals the restore.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn restored_database_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_restore").await;
    let fork_before = fixture.recovery_fork_guid().await;

    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.backup_and_restore().await;
    let fork_after = fixture.recovery_fork_guid().await;
    assert_ne!(
        fork_before, fork_after,
        "a restore must start a new recovery fork, or the identity check cannot see it"
    );
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Error).await;
    assert_logs_contain(runtime, DATABASE_CHANGED_MARKER);
}

// A restore under the running connector drops its session. The reconnect must notice the new recovery fork.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn database_restored_while_running_stops_source_after_reconnect(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_restore_running").await;

    fixture.backup_and_restore().await;

    // Only the reconnect's identity check writes this. A poll on the old session would report the checkpoint.
    assert_stops_with(harness, RECONNECT_IDENTITY_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(runtime, RUNTIME_STOP_MARKER).await;
}

// Re-create detection: same name, new database.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn recreated_database_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_recreate").await;
    let fork_before = fixture.recovery_fork_guid().await;

    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.recreate_database().await;
    let fork_after = fixture.recovery_fork_guid().await;
    assert_ne!(
        fork_before, fork_after,
        "a re-created database must have a new recovery fork"
    );
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Error).await;
    assert_logs_contain(runtime, DATABASE_CHANGED_MARKER);
}

// A connection string that reaches another database mostly reaches one without CDC. With saved
// state that has to stop as the wrong database. As "CDC is not enabled" it would send the
// operator to enable CDC there and reset.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn database_without_cdc_under_saved_state_fails_as_another_database(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_other_database").await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.replace_database_without_cdc().await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, DATABASE_CHANGED_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(CDC_NOT_ENABLED_MARKER) && !stderr.contains(CDC_NOT_ENABLED_MARKER),
        "another database should not be reported as CDC switched off\n{stdout}\n{stderr}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn every_supported_type_is_persisted_with_its_json_mapping(
    harness: &TestHarness,
    fixture: MssqlAllTypesFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute(
            "INSERT INTO dbo.types (id, c_tinyint, c_smallint, c_bigint, c_bit, c_decimal, c_numeric, c_money, \
             c_smallmoney, c_real, c_float, c_char, c_varchar, c_nchar, c_nvarchar, c_text, c_ntext, c_date, \
             c_time, c_datetime, c_datetime2, c_smalldatetime, c_datetimeoffset, c_uniqueidentifier, c_binary, \
             c_varbinary, c_image, c_xml, c_geography, c_geometry, c_hierarchyid, c_sysname, c_alias) VALUES ( \
             1, 255, -32768, 9223372036854775807, 1, 10.50, 1234567890123456789012345678.0123456789, 12.3456, \
             214748.3647, 1.5, 2.25, 'ab', 'café', N'ab', N'zoë', 'legacy text', N'legacy ntext', '2026-10-20', \
             '23:59:59.9999999', '2026-10-20T10:00:00.997', '2026-10-20T10:00:00.1234567', '2026-10-20T10:00:00', \
             '2026-10-20T10:00:00.123-07:00', '6F9619FF-8B86-D011-B42D-00C04FC964FF', 0x01020304, 0xABABAB, 0xFFFE, \
             N'<a b=\"1\">text</a>', geography::Point(47.65, -122.35, 4326), geometry::Point(1, 2, 0), \
             hierarchyid::Parse('/1/'), N'system name', 'code')",
        )
        .await;

    let received = receive_from(harness, "mssql_types", 1).await;

    assert_eq!(received.len(), 1);
    let after = &received[0].event["after"];
    let expected = json!({
        "id": 1,
        "c_tinyint": 255,
        "c_smallint": -32768,
        "c_bigint": 9_223_372_036_854_775_807_i64,
        "c_bit": true,
        "c_decimal": "10.50",
        "c_numeric": "1234567890123456789012345678.0123456789",
        "c_money": "12.3456",
        "c_smallmoney": "214748.3647",
        "c_real": 1.5,
        "c_float": 2.25,
        "c_char": "ab   ",
        "c_varchar": "café",
        "c_nchar": "ab  ",
        "c_nvarchar": "zoë",
        "c_text": "legacy text",
        "c_ntext": "legacy ntext",
        "c_date": "2026-10-20",
        "c_time": "23:59:59.9999999",
        "c_datetime": "2026-10-20T10:00:00.997",
        "c_datetime2": "2026-10-20T10:00:00.1234567",
        "c_smalldatetime": "2026-10-20T10:00:00",
        "c_datetimeoffset": "2026-10-20T10:00:00.123-07:00",
        "c_uniqueidentifier": "6f9619ff-8b86-d011-b42d-00c04fc964ff",
        "c_binary": "AQIDBA==",
        "c_varbinary": "q6ur",
        "c_image": "//4=",
        "c_xml": "<a b=\"1\">text</a>",
        // The change table holds the base types of these: nvarchar(128) and the alias's varchar(10).
        "c_sysname": "system name",
        "c_alias": "code",
    });
    assert!(
        after.get("c_computed").is_none(),
        "computed columns are always NULL in CDC, so they are left out"
    );
    for (column, value) in expected.as_object().expect("object") {
        assert_eq!(&after[column], value, "column {column}");
    }
    // The serialized forms of these vary with the value, so only their encoding is checked.
    for column in ["c_rowversion", "c_geography", "c_geometry", "c_hierarchyid"] {
        let encoded = after[column].as_str().unwrap_or_default();
        assert!(
            !encoded.is_empty() && BASE64.decode(encoded).is_ok(),
            "column {column} should be base64, got {}",
            after[column]
        );
    }
}

// SQL Server accepts an unpaired UTF-16 surrogate in nvarchar, and the driver refuses to decode it.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn undecodable_value_holds_progress_and_logs_once(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount, note) VALUES (1, 1.00, NCHAR(0xD800))")
        .await;
    // A source that skipped the bad change would deliver this one.
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (2, 2.00)")
        .await;

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(runtime, STUCK_MARKER).await;
    // Many polls run in this window, at a 100 ms interval.
    sleep(Duration::from_secs(3)).await;

    let (stdout, stderr) = runtime.collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    assert_eq!(logs.matches(STUCK_MARKER).count(), 1, "{logs}");
    // The deadline counts from where reading resumes, which is known without a connection.
    assert_eq!(logs.matches(STUCK_DEADLINE_MARKER).count(), 1, "{logs}");
    // A value that cannot be decoded leaves no connection to ask for an age.
    assert!(!logs.contains("where reading resumes (committed"), "{logs}");
    assert_eq!(logs.matches(POLL_FAILURE_MARKER).count(), 0, "{logs}");
    let delivered = drain(
        &harness.root_client().await.expect("root client"),
        "mssql_stuck",
    )
    .await;
    assert!(
        delivered.is_empty(),
        "the valid change after the stuck one must not be delivered"
    );
    wait_until_running(harness).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn insert_update_delete_are_persisted_to_iggy(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 10.50)")
        .await;
    fixture
        .execute("UPDATE dbo.orders SET amount = 11.00 WHERE id = 1")
        .await;
    fixture.execute("DELETE FROM dbo.orders WHERE id = 1").await;

    let received = receive_from(harness, "mssql_crud", 3).await;

    assert_eq!(received.len(), 3);
    assert_unique_ids(&received);
    let [insert, update, delete] = &received[..] else {
        unreachable!()
    };
    assert_eq!(insert.op(), "insert");
    // Indexing a missing key also reads as null, so the key itself is checked.
    assert_eq!(insert.event.get("before"), Some(&Value::Null));
    assert_eq!(
        insert.event["after"],
        json!({"id": 1, "amount": "10.50", "note": null})
    );
    assert_eq!(update.op(), "update");
    assert_eq!(update.event["before"]["amount"], json!("10.50"));
    assert_eq!(update.event["after"]["amount"], json!("11.00"));
    assert_eq!(delete.op(), "delete");
    assert_eq!(delete.event["before"]["amount"], json!("11.00"));
    // `unwrap_envelope` with `field = "after"` gives a null payload only when the key is there.
    assert_eq!(delete.event.get("after"), Some(&Value::Null));
    for message in &received {
        assert_eq!(message.event["source"]["schema"], json!("dbo"));
        assert_eq!(message.table(), "orders");
        assert!(message.event["commit_time"].is_string());
        // The runtime sends its own origin timestamp, so the header is how the commit time arrives.
        assert_eq!(
            message.commit_time_header.as_deref(),
            message.event["commit_time"].as_str()
        );
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn primary_key_update_is_persisted_as_delete_and_insert(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 5.00)")
        .await;
    fixture
        .execute("UPDATE dbo.orders SET id = 100 WHERE id = 1")
        .await;

    let received = receive_from(harness, "mssql_pk_update", 3).await;

    assert_eq!(received.len(), 3);
    assert_unique_ids(&received);
    assert_eq!(received[1].op(), "delete");
    assert_eq!(received[1].event["before"]["id"], json!(1));
    assert_eq!(received[2].op(), "insert");
    assert_eq!(received[2].event["after"]["id"], json!(100));
    assert_eq!(received[1].event["lsn"], received[2].event["lsn"]);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn cross_table_transaction_is_persisted_in_commit_order(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute(
            "BEGIN TRANSACTION; \
             INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00); \
             INSERT INTO dbo.customers (id, visits) VALUES (1, 1); \
             INSERT INTO dbo.orders (id, amount) VALUES (2, 2.00); \
             COMMIT",
        )
        .await;

    let received = receive_from(harness, "mssql_cross_table", 3).await;

    let order: Vec<(&str, &Value)> = received
        .iter()
        .map(|message| (message.table(), &message.event["after"]["id"]))
        .collect();
    assert_eq!(
        order,
        [
            ("orders", &json!(1)),
            ("customers", &json!(1)),
            ("orders", &json!(2))
        ]
    );
    assert!(
        received
            .iter()
            .all(|message| message.event["lsn"] == received[0].event["lsn"]),
        "one transaction shares one commit LSN"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn unchanged_lob_is_listed_as_unavailable_in_before_image(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute(
            "INSERT INTO dbo.orders (id, amount, note) VALUES (1, 1.00, REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 9000))",
        )
        .await;
    fixture
        .execute("UPDATE dbo.orders SET amount = 2.00 WHERE id = 1")
        .await;

    let received = receive_from(harness, "mssql_lob", 2).await;

    assert_eq!(received.len(), 2);
    let update = &received[1];
    assert_eq!(update.op(), "update");
    assert_eq!(update.event["unavailable_columns"], json!(["note"]));
    assert!(update.event["before"].get("note").is_none());
    assert_eq!(
        update.event["after"]["note"].as_str().map(str::len),
        Some(9000)
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn quoted_table_name_is_persisted_to_iggy(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO sales.[order items] (line_no, qty) VALUES (1, 3)")
        .await;

    let received = receive_from(harness, "mssql_quoted", 1).await;

    assert_eq!(received.len(), 1);
    assert_eq!(received[0].event["source"]["schema"], json!("sales"));
    assert_eq!(received[0].table(), "order items");
    assert_eq!(received[0].event["after"], json!({"line_no": 1, "qty": 3}));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn connector_restart_resumes_from_checkpoint_without_duplicates(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    let mut received = deliver_three_orders(harness, &fixture, "mssql_restart").await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00), (5, 5.00)")
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;

    received.extend(receive_from(harness, "mssql_restart", 2).await);

    assert_unique_ids(&received);
    let ids: Vec<&Value> = received
        .iter()
        .map(|message| &message.event["after"]["id"])
        .collect();
    assert_eq!(ids, [&json!(1), &json!(2), &json!(3), &json!(4), &json!(5)]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn iggy_restart_redelivers_changes_once_without_runtime_restart(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connectors runtime")
        .set_iggy_connection_options("reconnection_retries=0");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    let http = Client::new();
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let errors_before = timeout(STATUS_TIMEOUT, source_stats(&http, runtime))
        .await
        .expect("source stats within the status timeout")
        .expect("source stats")
        .errors;

    harness.kill_node(0).expect("kill Iggy server");
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00), (2, 2.00), (3, 3.00)")
        .await;
    let runtime_after_kill = harness.connectors_runtime().expect("connectors runtime");
    wait_for_errors(&http, runtime_after_kill, errors_before + 2).await;

    // Only the Iggy node restarts. The connectors runtime keeps running and redelivers on its own.
    harness
        .restart_node(0)
        .expect("restart only the Iggy server");

    let received = receive_from(harness, "mssql_iggy_failure", 3).await;

    assert_eq!(
        received.len(),
        3,
        "each NACKed change must arrive exactly once"
    );
    assert_unique_ids(&received);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn forced_disconnect_recovers_without_loss_or_duplicates(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    let mut received = deliver_three_orders(harness, &fixture, "mssql_disconnect").await;
    let killed = fixture.kill_other_sessions().await;
    assert!(killed > 0, "the connector's session should be killed");
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00), (5, 5.00)")
        .await;

    received.extend(receive_from(harness, "mssql_disconnect", 2).await);

    assert_eq!(received.len(), 5);
    assert_unique_ids(&received);
    wait_until_running(harness).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn transaction_larger_than_batch_size_is_split_without_loss(
    harness: &TestHarness,
    fixture: MssqlSourceManualScanFixture,
) {
    const ROWS: usize = 35;
    wait_until_running(harness).await;
    fixture
        .execute(&format!(
            "WITH numbers AS (SELECT TOP ({ROWS}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS id \
             FROM sys.all_objects) INSERT INTO dbo.orders (id, amount) SELECT id, 1.00 FROM numbers"
        ))
        .await;
    fixture.scan().await;

    let received = receive_from(harness, "mssql_split", ROWS).await;

    assert_eq!(received.len(), ROWS);
    assert_unique_ids(&received);
    // 35 changes at a batch size of 10 need at least four batches.
    let (stdout, _) = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .collect_logs();
    let batches = stdout
        .lines()
        .filter(|line| line.contains(" polled ") && line.contains(" changes"))
        .count();
    assert!(batches >= 4, "expected at least 4 batches, got {batches}");
}

// Every change is above the byte budget, so the budget cuts every batch.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn batch_above_byte_budget_is_split_without_loss(
    harness: &TestHarness,
    fixture: MssqlSmallByteBudgetFixture,
) {
    const ROWS: usize = 12;
    wait_until_running(harness).await;
    fixture
        .execute(&format!(
            "WITH numbers AS (SELECT TOP ({ROWS}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS id \
             FROM sys.all_objects) INSERT INTO dbo.orders (id, amount) SELECT id, 1.00 FROM numbers"
        ))
        .await;
    fixture
        .execute("UPDATE dbo.orders SET id = 100 WHERE id = 1")
        .await;
    fixture
        .execute("UPDATE dbo.orders SET amount = 2.00 WHERE id = 2")
        .await;
    fixture.scan().await;

    let received = receive_from(harness, "mssql_byte_budget", ROWS + 3).await;

    assert_eq!(received.len(), ROWS + 3);
    assert_unique_ids(&received);
    assert_eq!(received[ROWS].op(), "delete");
    assert_eq!(received[ROWS].event["before"]["id"], json!(1));
    assert_eq!(received[ROWS + 1].op(), "insert");
    assert_eq!(received[ROWS + 1].event["after"]["id"], json!(100));
    // Read at a limit of one row. The update's two rows share a position, so both are read.
    assert_eq!(received[ROWS + 2].op(), "update");
    assert_eq!(received[ROWS + 2].event["before"]["amount"], json!("1.00"));
    assert_eq!(received[ROWS + 2].event["after"]["amount"], json!("2.00"));
    // One batch per insert, and at least one more for the primary key update.
    let (stdout, _) = harness
        .connectors_runtime()
        .expect("connectors runtime")
        .collect_logs();
    let batches = stdout
        .lines()
        .filter(|line| line.contains(" polled ") && line.contains(" changes"))
        .count();
    assert!(
        batches > ROWS,
        "expected more than {ROWS} batches, got {batches}"
    );
    // The first batch shows that one change fills the budget. From then on a poll reads one
    // position, which is one row or two, not the whole backlog again.
    let wide_reads = stdout
        .lines()
        .filter(|line| line.contains(" polled ") && line.contains(" changes"))
        .filter_map(|line| line.rsplit_once("rows read: "))
        .filter(|(_, rows)| rows.trim().parse::<usize>().is_ok_and(|rows| rows > 2))
        .count();
    assert!(
        wide_reads <= 1,
        "expected at most one poll to read more than two rows, got {wide_reads}"
    );
}

// One transaction, larger than a batch, with update pairs and a multi-row primary key update, so
// batches resume inside it after inserts, updates and deletes.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn mixed_transaction_larger_than_batch_size_is_split_without_loss(
    harness: &TestHarness,
    fixture: MssqlSourceManualScanFixture,
) {
    const EVENTS: usize = 43;
    wait_until_running(harness).await;
    fixture
        .execute(
            "BEGIN TRANSACTION; \
             WITH numbers AS (SELECT TOP (15) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS id \
             FROM sys.all_objects) INSERT INTO dbo.orders (id, amount) SELECT id, 1.00 FROM numbers; \
             UPDATE dbo.orders SET amount = 2.00; \
             UPDATE dbo.orders SET id = id + 100 WHERE id <= 5; \
             DELETE FROM dbo.orders WHERE id BETWEEN 6 AND 8; \
             COMMIT TRANSACTION;",
        )
        .await;
    fixture.scan().await;

    let received = receive_from(harness, "mssql_mixed_split", EVENTS).await;

    assert_eq!(received.len(), EVENTS);
    assert_unique_ids(&received);
    assert_eq!(
        count_by_table_and_op(&received),
        BTreeMap::from([
            (("orders".to_string(), "delete".to_string()), 8),
            (("orders".to_string(), "insert".to_string()), 20),
            (("orders".to_string(), "update".to_string()), 15),
        ])
    );
}

// The documented rotation: create _v2, commit and ACK a change, then drop _v1.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn second_capture_instance_is_read_after_restart_without_loss(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    let mut received = deliver_three_orders(harness, &fixture, "mssql_rotation").await;
    fixture.add_orders_instance("dbo_orders_v2").await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00)")
        .await;
    received.extend(receive_from(harness, "mssql_rotation", 1).await);
    wait_for_checkpoint_covering(harness, &received).await;

    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.drop_orders_instance(MSSQL_ORDERS_INSTANCE).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (5, 5.00)")
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;

    received.extend(receive_from(harness, "mssql_rotation", 1).await);

    assert_eq!(received.len(), 5, "every change must arrive exactly once");
    assert_unique_ids(&received);
}

// The rotation as the README gives it, with a backlog. The connector acknowledges batches after
// _v2 exists and after a change was committed for it, but every change in them is from before
// _v2. Dropping _v1 then would destroy what only _v1 holds, so the README's check must say `wait`.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn rotation_check_says_wait_until_the_checkpoint_reaches_the_second_instance(
    harness: &mut TestHarness,
    fixture: MssqlSourceManualScanFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (100, 1.00)")
        .await;
    fixture.scan().await;
    let mut received = receive_from(harness, "mssql_rotation_backlog", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    let before_backlog = stop_and_read_checkpoint(harness);

    let backlog: Vec<String> = (1..=25).map(|id| format!("({id}, 1.00)")).collect();
    fixture
        .execute(&format!(
            "INSERT INTO dbo.orders (id, amount) VALUES {}",
            backlog.join(", ")
        ))
        .await;
    fixture.scan().await;
    fixture.add_orders_instance("dbo_orders_v2").await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (26, 1.00)")
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_rotation_backlog", 25).await);
    wait_for_checkpoint_covering(harness, &received).await;
    let behind = stop_and_read_checkpoint(harness);
    assert!(
        behind > before_backlog,
        "the backlog should have moved the checkpoint"
    );
    // The answer below must come from the comparison, not from a _v2 without a minimum.
    assert_eq!(
        fixture
            .one_word(
                "SELECT CASE WHEN COALESCE(sys.fn_cdc_get_min_lsn(capture_instance), start_lsn) \
                 > 0x00000000000000000000 THEN 'set' ELSE 'unset' END \
                 FROM cdc.change_tables WHERE capture_instance = N'dbo_orders_v2'"
            )
            .await,
        "set"
    );
    assert_eq!(
        fixture
            .one_word(&readme_rotation_check("dbo_orders_v2", &behind))
            .await,
        "wait"
    );

    fixture.scan().await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_rotation_backlog", 1).await);
    wait_for_checkpoint_covering(harness, &received).await;
    let caught_up = stop_and_read_checkpoint(harness);
    assert_eq!(
        fixture
            .one_word(&readme_rotation_check("dbo_orders_v2", &caught_up))
            .await,
        "drop"
    );

    fixture.drop_orders_instance(MSSQL_ORDERS_INSTANCE).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (27, 1.00)")
        .await;
    fixture.scan().await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_rotation_backlog", 1).await);

    assert_eq!(received.len(), 28, "every change must arrive exactly once");
    assert_unique_ids(&received);
}

// SQL Server creates _v2 only once no open transaction has written to the table, so a change from
// before _v2 is committed and read from _v1. A transaction opened before _v2 that writes afterwards
// is captured in _v2.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn transaction_open_across_rotation_is_read_from_second_instance(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    let mut received = deliver_three_orders(harness, &fixture, "mssql_rotation_open").await;
    fixture
        .execute("CREATE TABLE dbo.uncaptured (id INT)")
        .await;
    let writer = fixture
        .begin_transaction("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00)")
        .await;
    let blocked = fixture.try_add_orders_instance("dbo_orders_v2").await;
    let error = blocked.expect_err("_v2 must wait for the open write to dbo.orders");
    assert!(error.contains(LOCK_TIMEOUT_MARKER), "{error}");
    writer.commit().await;
    received.extend(receive_from(harness, "mssql_rotation_open", 1).await);
    wait_for_checkpoint_covering(harness, &received).await;

    // A transaction is in the log, and so older than _v2, only once it has written something.
    let mut older = fixture
        .begin_transaction("INSERT INTO dbo.uncaptured (id) VALUES (1)")
        .await;
    fixture.add_orders_instance("dbo_orders_v2").await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (5, 5.00)")
        .await;
    received.extend(receive_from(harness, "mssql_rotation_open", 1).await);
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    older
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (6, 6.00)")
        .await;
    older.commit().await;
    fixture.drop_orders_instance(MSSQL_ORDERS_INSTANCE).await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_rotation_open", 1).await);

    let ids: Vec<&Value> = received
        .iter()
        .map(|message| &message.event["after"]["id"])
        .collect();
    assert_eq!(
        ids,
        [1, 2, 3, 4, 5, 6]
            .map(|id| json!(id))
            .iter()
            .collect::<Vec<_>>()
    );
    assert_unique_ids(&received);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn earliest_start_reads_changes_retained_only_in_older_instance(
    harness: &TestHarness,
    _fixture: MssqlOlderInstanceHistoryFixture,
) {
    wait_until_running(harness).await;

    let received = receive_from(harness, "mssql_older_history", 4).await;

    assert_eq!(received.len(), 4, "every retained change must arrive once");
    assert_unique_ids(&received);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn second_capture_instance_above_checkpoint_keeps_recorded_instance(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    let mut received = deliver_three_orders(harness, &fixture, "mssql_keep_instance").await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.add_orders_instance("dbo_orders_v2").await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00)")
        .await;

    received.extend(receive_from(harness, "mssql_keep_instance", 1).await);

    assert_eq!(received.len(), 4);
    assert_unique_ids(&received);
    wait_until_running(harness).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn dropping_first_instance_before_ack_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_early_drop").await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.add_orders_instance("dbo_orders_v2").await;
    fixture.drop_orders_instance(MSSQL_ORDERS_INSTANCE).await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, NO_USABLE_INSTANCE_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn stale_checkpoint_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_stale").await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00), (5, 5.00), (6, 6.00)")
        .await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (7, 7.00)")
        .await;
    fixture.wait_for_change_rows(MSSQL_ORDERS_INSTANCE, 7).await;
    let low_water_mark = fixture.change_lsn(MSSQL_ORDERS_INSTANCE, 7).await;
    fixture
        .cleanup_below(MSSQL_ORDERS_INSTANCE, &low_water_mark)
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, LSN_GAP_MARKER).await;
    // Startup has tried every instance it can read, so it must say to reset, not to restart.
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(runtime, RESET_AFTER_GAP_MARKER);
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(RESTART_AFTER_GAP_MARKER) && !stderr.contains(RESTART_AFTER_GAP_MARKER),
        "a gap found at startup should not advise a restart\n{stdout}\n{stderr}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn dropped_capture_instance_stops_running_source(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_instance_dropped").await;
    fixture.drop_orders_instance(MSSQL_ORDERS_INSTANCE).await;

    assert_stops_with(harness, INSTANCE_MISSING_MARKER).await;
}

// The stop of a running source says to restart. With a second instance that holds every change
// after the checkpoint, that restart switches to it with the saved state, and no reset is needed.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn restart_after_instance_dropped_while_running_switches_without_loss(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture.add_orders_instance("dbo_orders_v2").await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let mut received = receive_from(harness, "mssql_dropped_while_running", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;

    fixture.drop_orders_instance(MSSQL_ORDERS_INSTANCE).await;
    assert_stops_with(harness, INSTANCE_MISSING_MARKER).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (2, 2.00)")
        .await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (3, 3.00)")
        .await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_dropped_while_running", 2).await);

    let ids: Vec<&Value> = received
        .iter()
        .map(|message| &message.event["after"]["id"])
        .collect();
    assert_eq!(ids, [&json!(1), &json!(2), &json!(3)]);
    assert_unique_ids(&received);
    let restarted = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(restarted, INSTANCE_SWITCH_MARKER);
}

// `cdc.dbo_orders_CT` then holds the rows of `dbo.takers`. Looked up by name alone, the instance
// reads as cleaned up past the checkpoint, and the stop blames cleanup. The swap is one
// transaction, so the source never sees the name unlisted, which would stop it as a plain drop.
// The stop comes from the minimum check, so the test does not reach the column check.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn capture_instance_name_taken_by_another_table_stops_running_source(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_instance_taken").await;
    fixture
        .execute(
            "CREATE TABLE dbo.takers (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL, \
             note NVARCHAR(MAX) NULL); \
             BEGIN TRAN; \
             EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'orders', \
             @capture_instance = N'dbo_orders'; \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'takers', \
             @role_name = NULL, @capture_instance = N'dbo_orders'; \
             COMMIT; \
             INSERT INTO dbo.takers (id, amount) VALUES (9, 9.00)",
        )
        .await;

    assert_stops_with(harness, INSTANCE_MISSING_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(LSN_GAP_MARKER) && !stderr.contains(LSN_GAP_MARKER),
        "the stop should not blame cleanup\n{stdout}\n{stderr}"
    );
    // Guards against any send of the other table's rows, with or without the name and table match.
    // The row of dbo.takers has the columns of dbo.orders, so only the stop keeps it from being sent.
    let extra = receive_from(harness, "mssql_instance_taken", 0).await;
    assert_eq!(extra.len(), 0, "no change of dbo.takers should be sent");

    // What the operator sees next. Startup lists instances by table, so this does not depend on
    // the name and table match.
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    assert_stops_with(harness, NOT_CAPTURED_MARKER).await;
    // The saved state is for this very table, so a new instance cannot resume from it.
    let restarted = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(restarted, RESET_AFTER_CAPTURE_MARKER);
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn cdc_disabled_while_running_stops_source(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_cdc_disabled").await;

    fixture.disable_cdc().await;

    assert_stops_with(harness, CDC_NOT_ENABLED_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_log(runtime, RUNTIME_STOP_MARKER).await;
}

// Disabled and enabled again between two polls, CDC has an empty mapping table, so the maximum
// LSN reads as NULL, like on a database without changes. The capture instances are gone all the
// same, and the source must stop instead of polling an idle database.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn cdc_disabled_and_enabled_between_polls_stops_source(
    harness: &TestHarness,
    fixture: MssqlSlowPollFixture,
) {
    // The poll that read the seeded orders is over once their checkpoint is saved, and the next
    // one waits for the poll interval.
    let received = receive_from(harness, "mssql_cdc_reenabled", 3).await;
    wait_for_checkpoint_covering(harness, &received).await;

    fixture.disable_and_enable_cdc().await;

    assert_stops_with(harness, INSTANCE_MISSING_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(CDC_NOT_ENABLED_MARKER) && !stderr.contains(CDC_NOT_ENABLED_MARKER),
        "no poll should have seen CDC disabled\n{stdout}\n{stderr}"
    );
}

// As above, but `dbo.orders` is enabled again under its old instance name before the next poll.
// The new instance starts above the checkpoint, so the stop names the cleaned-up changes.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn capture_instance_recreated_with_cdc_between_polls_stops_source_with_a_gap(
    harness: &TestHarness,
    fixture: MssqlSlowPollFixture,
) {
    let received = receive_from(harness, "mssql_cdc_recreated", 3).await;
    wait_for_checkpoint_covering(harness, &received).await;

    fixture.disable_and_enable_cdc_with_orders_instance().await;

    assert_stops_with(harness, LSN_GAP_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(CDC_NOT_ENABLED_MARKER) && !stderr.contains(CDC_NOT_ENABLED_MARKER),
        "no poll should have seen CDC disabled\n{stdout}\n{stderr}"
    );
}

// SQL Server gives the change table the new type, where the cast planned for money would round.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn money_column_widened_while_running_stops_source_until_restart(
    harness: &mut TestHarness,
    fixture: MssqlAllTypesFixture,
) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
    wait_for_first_state_save(harness).await;
    fixture
        .execute("INSERT INTO dbo.types (id, c_money) VALUES (1, 1.2345)")
        .await;
    let mut received = receive_from(harness, "mssql_type_change", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;

    fixture
        .execute("ALTER TABLE dbo.types ALTER COLUMN c_money DECIMAL(24, 5)")
        .await;
    fixture
        .execute("INSERT INTO dbo.types (id, c_money) VALUES (2, 1.23456)")
        .await;

    assert_stops_with(harness, COLUMN_CHANGED_MARKER).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_type_change", 1).await);

    let amounts: Vec<&Value> = received
        .iter()
        .map(|message| &message.event["after"]["c_money"])
        .collect();
    assert_eq!(amounts, [&json!("1.2345"), &json!("1.23456")]);
}

// The driver reads the sql_variant rows, and the column check after the read stops the source.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn column_altered_to_unsupported_type_stops_source_and_fails_restart(
    harness: &mut TestHarness,
    fixture: MssqlAllTypesFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.types (id, c_varchar) VALUES (1, 'one')")
        .await;
    receive_from(harness, "mssql_type_unsupported", 1).await;

    fixture
        .execute("ALTER TABLE dbo.types ALTER COLUMN c_varchar SQL_VARIANT")
        .await;
    fixture
        .execute("INSERT INTO dbo.types (id, c_varchar) VALUES (2, 'two')")
        .await;

    assert_stops_with(harness, UNSUPPORTED_TYPE_MARKER).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    // Only open() logs this, so the line of the first stop cannot satisfy it.
    assert_stops_with(harness, UNSUPPORTED_TYPE_AT_OPEN_MARKER).await;
}

// The value fits DECIMAL(24, 5) but not the DECIMAL(19, 4) cast planned for money, so the row query fails.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn value_too_wide_for_planned_money_cast_stops_source(
    harness: &TestHarness,
    fixture: MssqlAllTypesFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.types (id, c_money) VALUES (1, 1.2345)")
        .await;
    receive_from(harness, "mssql_type_overflow", 1).await;

    fixture
        .execute("ALTER TABLE dbo.types ALTER COLUMN c_money DECIMAL(24, 5)")
        .await;
    fixture
        .execute("INSERT INTO dbo.types (id, c_money) VALUES (2, 1234567890123456789.12345)")
        .await;

    assert_stops_with(harness, COLUMN_CHANGED_MARKER).await;
}

// The renamed table keeps its capture instance and may hold changes the connector has not sent.
// Starting on the new `dbo.orders` would move the checkpoint past them.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn new_table_under_renamed_tables_name_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let received = receive_from(harness, "mssql_name_reuse", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "EXEC sp_rename 'dbo.orders', 'orders_old'; \
             INSERT INTO dbo.orders_old (id, amount) VALUES (2, 2.00); \
             CREATE TABLE dbo.orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', \
             @role_name = NULL, @capture_instance = N'dbo_orders_new'",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, TABLE_REPLACED_MARKER).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    // Disabling CDC on the renamed table gives up row 2, the change that was not sent. The source
    // does not start past that loss either. It asks for a reset.
    fixture
        .execute(
            "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'orders_old', \
             @capture_instance = N'dbo_orders'",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, SAVED_TABLE_GONE_MARKER).await;
}

// Without a capture instance the new `dbo.orders` would fail as not captured. The renamed table
// is what the operator has to know about, so the failure names it.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn uncaptured_table_under_renamed_tables_name_fails_with_the_renamed_table(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let received = receive_from(harness, "mssql_uncaptured_name_reuse", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "EXEC sp_rename 'dbo.orders', 'orders_old'; \
             CREATE TABLE dbo.orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL)",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, TABLE_REPLACED_MARKER).await;
}

// Under the default case-insensitive collation the configured `dbo.orders` resolves to the new
// `dbo.Orders`. The state was saved under `dbo.orders`, and the two spellings are one name.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn respelled_table_under_renamed_tables_name_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let received = receive_from(harness, "mssql_respelled_name_reuse", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "EXEC sp_rename 'dbo.orders', 'orders_old'; \
             INSERT INTO dbo.orders_old (id, amount) VALUES (2, 2.00); \
             CREATE TABLE dbo.Orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'Orders', \
             @role_name = NULL, @capture_instance = N'dbo_orders_new'",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, RESPELLED_TABLE_REPLACED_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn uncaptured_respelled_table_under_renamed_tables_name_fails_with_the_renamed_table(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let received = receive_from(harness, "mssql_uncaptured_respelled_name_reuse", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "EXEC sp_rename 'dbo.orders', 'orders_old'; \
             CREATE TABLE dbo.Orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL)",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, RESPELLED_TABLE_REPLACED_MARKER).await;
}

// The configured `dbo.orders` still resolves to the table, now spelled `dbo.Orders`, so the state
// saved under the old spelling is its own and the source resumes at the checkpoint.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn table_renamed_only_in_case_resumes_from_checkpoint_under_its_new_spelling(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let received = receive_from(harness, "mssql_case_only_rename", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute("EXEC sp_rename 'dbo.orders', 'Orders'")
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.Orders (id, amount) VALUES (2, 2.00)")
        .await;
    let resumed = receive_from(harness, "mssql_case_only_rename", 1).await;

    assert_eq!(resumed.len(), 1, "{resumed:?}");
    assert_eq!(resumed[0].table(), "Orders");
    assert_eq!(resumed[0].event["after"]["id"], 2);
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(runtime, RESPELLED_STATE_MARKER);
}

// With the capture job stopped, the dropped table stays in cdc.change_tables, and the source
// cannot tell it from a table it may no longer see. Once a scan has read the drop, the start fails
// for the real reason: the dropped table's changes after the checkpoint are gone.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn table_recreated_before_capture_reads_the_drop_fails_first_on_the_listed_instance(
    harness: &mut TestHarness,
    fixture: MssqlSourceManualScanFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    fixture.scan().await;
    let received = receive_from(harness, "mssql_unread_drop", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "DROP TABLE dbo.orders; \
             CREATE TABLE dbo.orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', \
             @role_name = NULL, @capture_instance = N'dbo_orders_new'",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    assert_stops_with(harness, TABLE_NAME_HIDDEN_MARKER).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture.scan().await;
    fixture
        .wait_until_instance_is_gone(MSSQL_ORDERS_INSTANCE)
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, SAVED_TABLE_GONE_MARKER).await;
}

// The new table and its instance have the old names, but any change the dropped table made after
// the checkpoint went with its capture instance. Starting on the new instance would hide that.
// After a reset of the saved state the new table is read.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn table_dropped_and_recreated_under_its_name_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00)")
        .await;
    let received = receive_from(harness, "mssql_recreated_table", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    let checkpoint_lsn = saved_checkpoint_lsn(harness);

    fixture.execute("DROP TABLE dbo.orders").await;
    fixture
        .wait_until_instance_is_gone(MSSQL_ORDERS_INSTANCE)
        .await;
    fixture
        .execute(
            "CREATE TABLE dbo.orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', \
             @role_name = NULL",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, SAVED_TABLE_GONE_MARKER).await;
    let failed = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(
        failed,
        &format!("Any change it made after {checkpoint_lsn} is lost"),
    );
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    let runtime = harness.connectors_runtime().expect("connectors runtime");
    std::fs::remove_file(runtime.state_path().join(STATE_FILE)).expect("reset the saved state");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (2, 2.00)")
        .await;
    let after_reset = receive_from(harness, "mssql_recreated_table", 1).await;
    let ids: Vec<_> = after_reset
        .iter()
        .map(|message| &message.event["after"]["id"])
        .collect();
    assert_eq!(ids, [&json!(2)]);
}

// sp_rename keeps each table's object_id and capture instance, so the saved state follows the table.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn swapped_table_names_keep_their_state_after_restart(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
    wait_for_first_state_save(harness).await;
    fixture
        .execute(
            "INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00); \
             INSERT INTO dbo.customers (id, visits) VALUES (1, 1)",
        )
        .await;
    let mut received = receive_from(harness, "mssql_name_swap", 2).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "EXEC sp_rename 'dbo.orders', 'swap_holder'; \
             EXEC sp_rename 'dbo.customers', 'orders'; \
             EXEC sp_rename 'dbo.swap_holder', 'customers'",
        )
        .await;
    fixture
        .execute(
            "INSERT INTO dbo.orders (id, visits) VALUES (2, 2); \
             INSERT INTO dbo.customers (id, amount) VALUES (2, 2.00)",
        )
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_name_swap", 2).await);

    assert_unique_ids(&received);
    let changes: Vec<(&str, &Value, &Value)> = received
        .iter()
        .map(|message| {
            let after = &message.event["after"];
            (message.table(), &after["amount"], &after["visits"])
        })
        .collect();
    assert_eq!(
        changes,
        [
            ("orders", &json!("1.00"), &Value::Null),
            ("customers", &Value::Null, &json!(1)),
            ("orders", &Value::Null, &json!(2)),
            ("customers", &json!("2.00"), &Value::Null),
        ]
    );
    // Both tables resume at the checkpoint with or without their saved state, so only these lines
    // show that the state followed each table.
    let restarted = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(restarted, "dbo.orders is dbo.customers renamed");
    assert_logs_contain(restarted, "dbo.customers is dbo.orders renamed");
}

// A crash between the send and the state save replays the batch. The id must not follow the name.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn changes_replayed_after_table_rename_keep_their_message_ids(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
    let state_file = runtime.state_path().join(STATE_FILE);
    wait_for_first_state_save(harness).await;
    let state_before_changes = std::fs::read(&state_file).expect("read state file");
    fixture
        .execute(
            "INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00); \
             INSERT INTO dbo.customers (id, visits) VALUES (1, 1)",
        )
        .await;
    let first = receive_from(harness, "mssql_rename_replay", 2).await;
    wait_for_checkpoint_covering(harness, &first).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute(
            "EXEC sp_rename 'dbo.orders', 'swap_holder'; \
             EXEC sp_rename 'dbo.customers', 'orders'; \
             EXEC sp_rename 'dbo.swap_holder', 'customers'",
        )
        .await;
    std::fs::write(&state_file, state_before_changes).expect("restore state file");
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    let replayed = receive_from(harness, "mssql_rename_replay", 2).await;

    let tables = |received: &[Received]| -> Vec<String> {
        received
            .iter()
            .map(|message| message.table().to_owned())
            .collect()
    };
    assert_eq!(tables(&first), ["orders", "customers"]);
    assert_eq!(tables(&replayed), ["customers", "orders"]);
    let ids = |received: &[Received]| -> Vec<u128> {
        received.iter().map(|message| message.id).collect()
    };
    assert_eq!(ids(&first), ids(&replayed));
}

// The column types are read only at startup, so only a restart reads them again after the drop.
// They come from the change table, which keeps a dropped column as it was, so an update from
// before the drop still has its unchanged (max) value marked unavailable.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn update_from_before_lob_column_drop_is_read_after_restart_as_unavailable(
    harness: &mut TestHarness,
    fixture: MssqlSourceFixture,
) {
    wait_until_running(harness).await;
    wait_for_first_state_save(harness).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture
        .execute("INSERT INTO dbo.orders (id, amount, note) VALUES (1, 1.00, N'kept')")
        .await;
    fixture
        .execute("UPDATE dbo.orders SET amount = 2.00 WHERE id = 1")
        .await;
    fixture.wait_for_change_rows(MSSQL_ORDERS_INSTANCE, 3).await;
    fixture
        .execute("ALTER TABLE dbo.orders DROP COLUMN note")
        .await;

    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    let received = receive_from(harness, "mssql_dropped_column_restart", 2).await;

    assert_eq!(received.len(), 2);
    assert_eq!(received[0].op(), "insert");
    assert_eq!(received[0].event["after"]["note"], json!("kept"));
    let update = &received[1];
    assert_eq!(update.op(), "update");
    assert_eq!(update.event["unavailable_columns"], json!(["note"]));
    assert_eq!(update.event["before"]["amount"], json!("1.00"));
    assert_eq!(
        update.event["before"].get("note"),
        None,
        "the unchanged (max) value must not be reported as null"
    );
    assert_eq!(update.event["after"]["note"], json!("kept"));
}

// The change table keeps the column, and its rows read as NULL from then on.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn dropped_lob_column_keeps_running_and_reads_as_null(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    deliver_three_orders(harness, &fixture, "mssql_dropped_column").await;

    fixture
        .execute("ALTER TABLE dbo.orders DROP COLUMN note")
        .await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (4, 4.00)")
        .await;

    let received = receive_from(harness, "mssql_dropped_column", 1).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].event["after"]["id"], json!(4));
    assert_eq!(
        received[0].event["after"].get("note"),
        Some(&Value::Null),
        "the dropped column stays in the event"
    );

    fixture
        .execute("UPDATE dbo.orders SET amount = 5.00 WHERE id = 4")
        .await;

    let updated = receive_from(harness, "mssql_dropped_column", 1).await;
    assert_eq!(updated.len(), 1);
    assert_eq!(updated[0].op(), "update");
    assert_eq!(updated[0].event["unavailable_columns"], json!(["note"]));
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn database_without_cdc_fails_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlCdcDisabledFixture,
) {
    assert_stops_with(harness, CDC_NOT_ENABLED_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn invalid_credentials_fail_source_initialization(
    harness: &mut TestHarness,
    _fixture: MssqlInvalidCredentialsFixture,
) {
    assert_stops_with(harness, LOGIN_FAILED_MARKER).await;

    // Neither the runtime nor the SDK keeps an instance whose open failed, so stopping the runtime
    // closes nothing in the plugin and writes neither close line. That is why the README's rotation
    // steps treat a reader with saved state and no such line as a `wait`. This source has no saved
    // state.
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(runtime, "All connectors closed. Runtime shutdown complete.");
    let (stdout, stderr) = runtime.collect_logs();
    let runtime_close_line = "Closed source connector with ID: 1 for plugin:";
    assert!(
        !stdout.contains(runtime_close_line) && !stderr.contains(runtime_close_line),
        "a source whose open failed should not be closed by the runtime\n{stdout}\n{stderr}"
    );
    let close_line = "Closed MSSQL source connector";
    assert!(
        !stdout.contains(close_line) && !stderr.contains(close_line),
        "a source whose open failed should write no close line\n{stdout}\n{stderr}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn missing_table_fails_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlMissingTableFixture,
) {
    assert_stops_with(harness, TABLE_NOT_FOUND_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn table_without_cdc_fails_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlUncapturedTableFixture,
) {
    assert_stops_with(harness, NOT_CAPTURED_MARKER).await;
    // Without saved state there is nothing to reset.
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(RESET_AFTER_CAPTURE_MARKER)
            && !stderr.contains(RESET_AFTER_CAPTURE_MARKER),
        "a first start should not be told to reset\n{stdout}\n{stderr}"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn two_names_for_one_table_fail_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlDuplicateTableFixture,
) {
    assert_stops_with(harness, DUPLICATE_TABLE_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn instance_with_only_computed_columns_fails_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlComputedOnlyFixture,
) {
    assert_stops_with(harness, COMPUTED_ONLY_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn unsupported_column_type_fails_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlUnsupportedTypeFixture,
) {
    assert_stops_with(harness, UNSUPPORTED_TYPE_MARKER).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn latest_start_position_skips_changes_committed_before_first_start(
    harness: &TestHarness,
    fixture: MssqlLatestStartFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (100, 1.00)")
        .await;

    let received = receive_from(harness, "mssql_latest", 1).await;

    assert_eq!(received.len(), 1, "the seeded orders must be skipped");
    assert_eq!(received[0].event["after"]["id"], json!(100));
}

// The saved checkpoint must win over `latest` on the next start, or changes made while stopped are skipped.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn latest_start_position_is_not_applied_again_after_restart(
    harness: &mut TestHarness,
    fixture: MssqlLatestStartFixture,
) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
    wait_for_first_state_save(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (100, 1.00)")
        .await;
    let mut received = receive_from(harness, "mssql_latest_restart", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;

    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (101, 1.00)")
        .await;
    // Captured before the restart, so a `latest` applied again would be past order 101 and skip it.
    // Five rows: the fixture's three seeded orders, then orders 100 and 101.
    fixture.wait_for_change_rows(MSSQL_ORDERS_INSTANCE, 5).await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_latest_restart", 1).await);

    let ids: Vec<&Value> = received
        .iter()
        .map(|message| &message.event["after"]["id"])
        .collect();
    assert_eq!(ids, [&json!(100), &json!(101)]);
}

// Every row of a multi-row primary key update gets its own operation and command id, so ids stay distinct.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn multi_row_primary_key_update_is_persisted_with_distinct_ids(
    harness: &TestHarness,
    fixture: MssqlSourceFixture,
) {
    let mut received = deliver_three_orders(harness, &fixture, "mssql_multi_pk").await;
    fixture.execute("UPDATE dbo.orders SET id = id + 100").await;

    received.extend(receive_from(harness, "mssql_multi_pk", 6).await);

    assert_eq!(received.len(), 9);
    assert_unique_ids(&received);
    let counts = count_by_table_and_op(&received[3..]);
    assert_eq!(
        counts,
        BTreeMap::from([
            (("orders".to_string(), "delete".to_string()), 3),
            (("orders".to_string(), "insert".to_string()), 3),
        ])
    );
}

// SQL Server logs this swap as two deletes and two inserts, interleaved by seqval.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn unique_value_swap_is_delivered_with_deletes_before_inserts(
    harness: &TestHarness,
    fixture: MssqlUniqueSwapFixture,
) {
    wait_until_running(harness).await;
    let mut received = receive_from(harness, "mssql_unique_swap", 2).await;
    fixture
        .execute("UPDATE dbo.codes SET code = CASE code WHEN 10 THEN 20 ELSE 10 END")
        .await;

    received.extend(receive_from(harness, "mssql_unique_swap", 4).await);

    assert_eq!(received.len(), 6);
    assert_unique_ids(&received);
    let ops: Vec<_> = received[2..].iter().map(Received::op).collect();
    assert_eq!(ops, ["delete", "delete", "insert", "insert"]);
    assert_replays_without_unique_conflict(&received);
}

/// Applies the events in order to a map of `code` to `id`, as a sequential replay into a table would.
fn assert_replays_without_unique_conflict(received: &[Received]) {
    let mut holders: HashMap<i64, i64> = HashMap::with_capacity(received.len());
    for message in received {
        let image = |name: &str| {
            let row = &message.event[name];
            (row["code"].as_i64(), row["id"].as_i64())
        };
        if let (Some(code), Some(id)) = image("before") {
            assert_eq!(
                holders.remove(&code),
                Some(id),
                "delete of an unheld code {code}"
            );
        }
        if let (Some(code), Some(id)) = image("after") {
            let holder = holders.insert(code, id);
            assert!(
                holder.is_none(),
                "code {code} still held when id {id} took it"
            );
        }
    }
}

// The login is also denied VIEW ANY DATABASE, so this covers a server whose public role lacks it.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn restricted_login_with_documented_grants_streams_changes(
    harness: &TestHarness,
    fixture: MssqlRestrictedLoginFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (1, 1, N'long text')")
        .await;
    let mut received = receive_from(harness, "mssql_restricted", 1).await;
    fixture
        .execute("UPDATE dbo.gated SET qty = 2 WHERE id = 1")
        .await;

    received.extend(receive_from(harness, "mssql_restricted", 1).await);

    let ops: Vec<_> = received.iter().map(Received::op).collect();
    assert_eq!(ops, ["insert", "update"]);
    // Listing the unchanged LOB needs its max_length from sys.columns, which this login must see.
    assert_eq!(received[1].event["unavailable_columns"], json!(["body"]));
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn restricted_login_without_gating_role_fails_source_initialization(
    harness: &TestHarness,
    _fixture: MssqlRestrictedLoginWithoutRoleFixture,
) {
    assert_stops_with(harness, NO_USABLE_INSTANCE_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(runtime, CHANGE_DATA_ACCESS_MARKER);
}

// Starting on the readable `dbo_gated_v2` would skip what only `dbo_gated` holds. Once cleanup has
// moved the start of `dbo_gated` up to the minimum of `dbo_gated_v2`, it holds nothing more. The
// cleanup of `dbo_gated_v2` moves that minimum to the same low water mark, so the two are equal.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn restricted_login_starts_on_newer_instance_once_cleanup_levels_the_older(
    harness: &mut TestHarness,
    fixture: MssqlRestrictedLoginWithoutOlderRoleFixture,
) {
    assert_stops_with(harness, EARLIER_INSTANCE_UNREADABLE_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(runtime, CHANGE_DATA_ACCESS_MARKER);
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (1, 1, NULL)")
        .await;
    fixture.wait_for_change_rows("dbo_gated", 1).await;
    fixture.wait_for_change_rows("dbo_gated_v2", 1).await;
    let low_water_mark = fixture.change_lsn("dbo_gated_v2", 1).await;
    fixture.cleanup_below("dbo_gated", &low_water_mark).await;
    fixture.cleanup_below("dbo_gated_v2", &low_water_mark).await;

    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    wait_until_running(harness).await;
    let received = receive_from(harness, "mssql_levelled_instances", 1).await;
    let ops: Vec<_> = received.iter().map(Received::op).collect();
    assert_eq!(ops, ["insert"]);
}

// Cleanup passes the checkpoint on the instance being read, and the older instance, which the
// login cannot read, still holds the changes. Startup names that instance and does not say to
// reset. Once the login is in the gating role, a restart switches to it without loss.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn startup_gap_names_unreadable_instance_and_switches_once_access_is_granted(
    harness: &mut TestHarness,
    fixture: MssqlRestrictedLoginWithoutOlderRoleFixture,
) {
    assert_stops_with(harness, EARLIER_INSTANCE_UNREADABLE_MARKER).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (1, 1, NULL)")
        .await;
    fixture.wait_for_change_rows("dbo_gated", 1).await;
    fixture.wait_for_change_rows("dbo_gated_v2", 1).await;
    let levelled = fixture.change_lsn("dbo_gated_v2", 1).await;
    fixture.cleanup_below("dbo_gated", &levelled).await;
    fixture.cleanup_below("dbo_gated_v2", &levelled).await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    let mut received = receive_from(harness, "mssql_unreadable_gap", 1).await;
    wait_for_checkpoint_covering(harness, &received).await;
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (2, 2, NULL)")
        .await;
    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (3, 3, NULL)")
        .await;
    fixture.wait_for_change_rows("dbo_gated", 3).await;
    fixture.wait_for_change_rows("dbo_gated_v2", 3).await;
    let past_checkpoint = fixture.change_lsn("dbo_gated_v2", 3).await;
    fixture
        .cleanup_below("dbo_gated_v2", &past_checkpoint)
        .await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, GAP_NAMES_UNREADABLE_MARKER).await;
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        !stdout.contains(RESET_AFTER_GAP_MARKER) && !stderr.contains(RESET_AFTER_GAP_MARKER),
        "the gap should not advise a reset while dbo_gated may hold the changes\n{stdout}\n{stderr}"
    );
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");

    fixture.join_gating_role().await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");
    wait_until_running(harness).await;
    received.extend(receive_from(harness, "mssql_unreadable_gap", 2).await);

    let ids: Vec<&Value> = received
        .iter()
        .map(|message| &message.event["after"]["id"])
        .collect();
    assert_eq!(ids, [&json!(1), &json!(2), &json!(3)]);
    let restarted = harness.connectors_runtime().expect("connectors runtime");
    assert_logs_contain(restarted, GATED_INSTANCE_SWITCH_MARKER);
}

// The saved instance is still there, so a second instance that covers the checkpoint must not
// replace it when the login loses the gating role. A dropped instance is a different case, in
// `second_capture_instance_is_read_after_restart_without_loss`.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/mssql/source.toml")),
    seed = seeds::connector_stream
)]
async fn losing_access_to_saved_instance_fails_source_initialization(
    harness: &mut TestHarness,
    fixture: MssqlRestrictedLoginFixture,
) {
    wait_until_running(harness).await;
    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (1, 1, NULL)")
        .await;
    let first = receive_from(harness, "mssql_lost_access", 1).await;
    assert_eq!(first.len(), 1);
    fixture.add_gated_instance("dbo_gated_v2").await;
    fixture
        .execute("INSERT INTO dbo.gated (id, qty, body) VALUES (2, 2, NULL)")
        .await;
    let second = receive_from(harness, "mssql_lost_access", 1).await;
    assert_eq!(second.len(), 1);
    wait_for_checkpoint_covering(harness, &second).await;

    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    fixture.leave_gating_role().await;
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("start connectors runtime");

    assert_stops_with(harness, INSTANCE_UNREADABLE_MARKER).await;
}

#[test]
fn readme_documents_every_grant_of_the_restricted_login_tests() {
    let readme = include_str!("../../README.md");

    for grant in DOCUMENTED_GRANTS {
        assert!(readme.contains(grant), "README is missing {grant}");
    }
    assert!(readme.contains(CHANGE_DATA_ACCESS_MARKER));
}

/// Inserts three orders and waits until they are in Iggy and the checkpoint is saved.
async fn deliver_three_orders(
    harness: &TestHarness,
    fixture: &MssqlSourceFixture,
    consumer: &str,
) -> Vec<Received> {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
    // A fresh start saves its open() changes on the first poll, before it reads any change.
    wait_for_first_state_save(harness).await;
    fixture
        .execute("INSERT INTO dbo.orders (id, amount) VALUES (1, 1.00), (2, 2.00), (3, 3.00)")
        .await;
    let client = harness.root_client().await.expect("root client");
    let received = receive(&client, consumer, 3).await;
    assert_eq!(received.len(), 3, "three inserts should arrive");
    wait_for_checkpoint_covering(harness, &received).await;
    received
}

/// Waits for the state file of a fresh start to exist.
async fn wait_for_first_state_save(harness: &TestHarness) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let state_file = runtime.state_path().join(STATE_FILE);
    let deadline = Instant::now() + STATUS_TIMEOUT;
    while !state_file.exists() {
        assert!(Instant::now() < deadline, "the first state was not saved");
        sleep(POLL_INTERVAL).await;
    }
}

/// The runtime saves state after the send, so a test that stops the runtime waits until the saved
/// checkpoint is at or past the last received change. Any other save, such as an idle watermark,
/// could come first, so a changed file is not enough.
async fn wait_for_checkpoint_covering(harness: &TestHarness, received: &[Received]) {
    let last = received
        .iter()
        .map(Received::position)
        .max()
        .expect("a received change");
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let state_file = runtime.state_path().join(STATE_FILE);
    let deadline = Instant::now() + STATUS_TIMEOUT;
    while saved_checkpoint(&state_file).is_none_or(|checkpoint| checkpoint < last) {
        assert!(
            Instant::now() < deadline,
            "the saved checkpoint did not reach {last:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The checkpoint in the state file, or `None` while the file does not exist. The state is
/// `MessagePack` with the fields in order: database, checkpoint, tables.
fn saved_checkpoint(state_file: &Path) -> Option<SavedPosition> {
    let bytes = std::fs::read(state_file).ok()?;
    let (_database, checkpoint, _tables): (IgnoredAny, Option<SavedPosition>, IgnoredAny) =
        rmp_serde::from_slice(&bytes)
            .expect("the state file no longer has the layout this test decodes");
    checkpoint
}

async fn receive_from(harness: &TestHarness, consumer: &str, want: usize) -> Vec<Received> {
    let client = harness.root_client().await.expect("root client");
    receive(&client, consumer, want).await
}

async fn wait_until_running(harness: &TestHarness) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Running).await;
}

/// Stops the runtime and returns the start LSN of the saved checkpoint from its "Closed" line, as
/// the README tells an operator to read it. The line must not be ahead of the state file.
fn stop_and_read_checkpoint(harness: &mut TestHarness) -> String {
    harness
        .server_mut()
        .stop_dependents()
        .expect("stop connectors runtime");
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (stdout, stderr) = runtime.collect_logs();
    let logs = format!("{stdout}\n{stderr}");
    let (before, after) = logs
        .rsplit_once(SAVED_CHECKPOINT_MARKER)
        .expect("a Closed line with a saved checkpoint");
    let line = before.rsplit('\n').next().unwrap_or_default();
    assert!(
        line.contains("on database iggy_test_")
            && line.contains("for tables [")
            && line.contains("dbo.orders"),
        "the Closed line should name the database and list the tables: {line}"
    );
    // The README pairs this line with the runtime's own close line by the connector ID.
    let id: String = line
        .rsplit_once("connector with ID ")
        .map_or_else(String::new, |(_, rest)| {
            rest.chars().take_while(char::is_ascii_digit).collect()
        });
    assert!(!id.is_empty(), "the Closed line should carry an ID: {line}");
    let runtime_line = format!("Closed source connector with ID: {id} for plugin: {SOURCE_KEY}");
    assert!(
        logs.contains(&runtime_line),
        "the runtime should log '{runtime_line}' for the same source"
    );
    let logged: String = after
        .chars()
        .take_while(char::is_ascii_alphanumeric)
        .collect();
    // A stop that cuts off the last ACK leaves the logged checkpoint one save behind.
    let saved = saved_checkpoint_lsn(harness);
    assert!(
        logged <= saved,
        "the Closed line shows {logged}, ahead of the saved {saved}"
    );
    logged
}

/// The start LSN of the checkpoint in the state file, as the connector prints an LSN.
fn saved_checkpoint_lsn(harness: &TestHarness) -> String {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let (start_lsn, _, _) =
        saved_checkpoint(&runtime.state_path().join(STATE_FILE)).expect("a saved checkpoint");
    let digits = start_lsn
        .iter()
        .map(|byte| format!("{byte:02X}"))
        .collect::<Vec<_>>()
        .concat();
    format!("0x{digits}")
}

/// The rotation check from the README, for this capture instance and checkpoint. The test runs
/// the text an operator runs.
fn readme_rotation_check(capture_instance: &str, start_lsn: &str) -> String {
    let readme = include_str!("../../README.md");
    let sql = readme
        .split("```sql")
        .skip(1)
        .filter_map(|block| block.split("```").next())
        .find(|block| block.contains("THEN 'drop' ELSE 'wait' END"))
        .expect("the README's rotation check");
    sql.replace("<start_lsn>", start_lsn)
        .replace("dbo_users_v2", capture_instance)
}

/// Waits for the source to reach `Error` and checks the runtime logs for the reason.
async fn assert_stops_with(harness: &TestHarness, marker: &str) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    wait_for_status(&Client::new(), runtime, ConnectorStatus::Error).await;
    assert_logs_contain(runtime, marker);
}

async fn wait_for_errors(http: &Client, runtime: &ConnectorsRuntimeHandle, minimum: u64) {
    let deadline = Instant::now() + STATUS_TIMEOUT;
    let mut timed_out = 0;
    while Instant::now() < deadline {
        match source_stats_by(deadline, http, runtime).await {
            Ok(Some(stats)) if stats.errors >= minimum => return,
            Ok(_) => {}
            Err(_) => timed_out += 1,
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!(
        "MSSQL source did not record {minimum} errors within {STATUS_TIMEOUT:?}, {timed_out} /stats requests timed out"
    );
}

/// Polls until `want` changes arrived, then waits [`SETTLE_TIME`] for anything extra.
async fn receive(client: &IggyClient, consumer: &str, want: usize) -> Vec<Received> {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    let mut received = Vec::with_capacity(want);
    while received.len() < want && Instant::now() < deadline {
        match poll_once(client, consumer).await {
            Ok(polled) if !polled.is_empty() => received.extend(polled),
            _ => sleep(POLL_INTERVAL).await,
        }
    }
    assert!(
        received.len() >= want,
        "expected {want} changes, got {} after {DELIVERY_TIMEOUT:?}",
        received.len()
    );
    sleep(SETTLE_TIME).await;
    received.extend(drain(client, consumer).await);
    received
}

/// Reads until an empty poll, for at most `DELIVERY_TIMEOUT`. A failed poll is retried, so an error
/// cannot end the drain early and hide a duplicate.
async fn drain(client: &IggyClient, consumer: &str) -> Vec<Received> {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    let mut received = Vec::new();
    loop {
        match poll_once(client, consumer).await {
            Ok(polled) if polled.is_empty() => return received,
            Ok(polled) => {
                received.extend(polled);
                // A source that sends the same rows again and again never drains.
                assert!(
                    Instant::now() < deadline,
                    "the stream did not drain after {DELIVERY_TIMEOUT:?}, {} changes received so far: {:?}",
                    received.len(),
                    count_by_table_and_op(&received)
                );
            }
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "polling Iggy kept failing: {error}"
                );
                sleep(POLL_INTERVAL).await;
            }
        }
    }
}

async fn poll_once(client: &IggyClient, consumer: &str) -> Result<Vec<Received>, IggyError> {
    let stream: Identifier = seeds::names::STREAM.try_into().expect("stream id");
    let topic: Identifier = seeds::names::TOPIC.try_into().expect("topic id");
    let consumer_id: Identifier = consumer.try_into().expect("consumer id");
    let commit_time_key = HeaderKey::try_from(HEADER_COMMIT_TIME).expect("header key");
    let polled = client
        .poll_messages(
            &stream,
            &topic,
            DEFAULT_PARTITION_ID,
            &Consumer::new(consumer_id),
            &PollingStrategy::offset(next_offset(consumer)),
            PollOptions {
                count: 500,
                commit: CommitPolicy::Manual,
                ..PollOptions::default()
            },
        )
        .await?;
    if let Some(last) = polled.messages.last() {
        advance_offset(consumer, last.header.offset + 1);
    }
    Ok(polled
        .messages
        .into_iter()
        .map(|message| Received {
            id: message.header.id,
            event: serde_json::from_slice(&message.payload).expect("change event JSON"),
            commit_time_header: message
                .get_user_header(&commit_time_key)
                .expect("user headers")
                .and_then(|value| value.as_str().ok().map(str::to_string)),
        })
        .collect())
}

fn next_offset(consumer: &str) -> u64 {
    NEXT_OFFSETS
        .lock()
        .expect("offsets lock")
        .get(consumer)
        .copied()
        .unwrap_or(0)
}

fn advance_offset(consumer: &str, next: u64) {
    let _: Option<u64> = NEXT_OFFSETS
        .lock()
        .expect("offsets lock")
        .insert(consumer.to_owned(), next);
}

/// The stats as `source_stats` gives them. `Err` when the request was still running after
/// [`STATS_REQUEST_TIMEOUT`] or at `deadline`, whichever comes first. The client has no timeout of
/// its own, so a `/stats` that stalls would keep a wait loop from reaching its deadline.
async fn source_stats_by(
    deadline: Instant,
    http: &Client,
    runtime: &ConnectorsRuntimeHandle,
) -> Result<Option<ConnectorStats>, Elapsed> {
    let attempt_deadline = deadline.min(Instant::now() + STATS_REQUEST_TIMEOUT);
    timeout_at(attempt_deadline, source_stats(http, runtime)).await
}

async fn source_stats(http: &Client, runtime: &ConnectorsRuntimeHandle) -> Option<ConnectorStats> {
    let stats = http
        .get(format!("{}/stats", runtime.http_url()))
        .header("api-key", API_KEY)
        .send()
        .await
        .ok()?
        .json::<ConnectorRuntimeStats>()
        .await
        .ok()?;
    stats
        .connectors
        .into_iter()
        .find(|connector| connector.key == SOURCE_KEY)
}

async fn wait_for_status(
    http: &Client,
    runtime: &ConnectorsRuntimeHandle,
    expected: ConnectorStatus,
) {
    let deadline = Instant::now() + STATUS_TIMEOUT;
    let mut last = None;
    let mut timed_out = 0;
    while Instant::now() < deadline {
        // A request that timed out says nothing about the status, so the last one seen stays.
        match source_stats_by(deadline, http, runtime).await {
            Ok(stats) => last = stats.map(|stats| stats.status),
            Err(_) => timed_out += 1,
        }
        if last == Some(expected) {
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
    let (stdout, stderr) = runtime.collect_logs();
    panic!(
        "MSSQL source did not reach {expected:?} within {STATUS_TIMEOUT:?}, last status {last:?}, {timed_out} /stats requests timed out\n{stdout}\n{stderr}"
    );
}

async fn wait_for_log(runtime: &ConnectorsRuntimeHandle, marker: &str) {
    wait_for_log_within(runtime, marker, STATUS_TIMEOUT).await;
}

async fn wait_for_log_within(runtime: &ConnectorsRuntimeHandle, marker: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let (stdout, stderr) = runtime.collect_logs();
        if stdout.contains(marker) || stderr.contains(marker) {
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
    assert_logs_contain(runtime, marker);
}

fn assert_logs_contain(runtime: &ConnectorsRuntimeHandle, marker: &str) {
    let (stdout, stderr) = runtime.collect_logs();
    assert!(
        stdout.contains(marker) || stderr.contains(marker),
        "runtime logs should contain '{marker}'\n{stdout}\n{stderr}"
    );
}

fn assert_unique_ids(received: &[Received]) {
    let mut seen = HashSet::with_capacity(received.len());
    for message in received {
        assert!(
            seen.insert(message.id),
            "duplicate message id {}",
            message.id
        );
    }
}

fn count_by_table_and_op(received: &[Received]) -> BTreeMap<(String, String), usize> {
    let mut counts = BTreeMap::new();
    for message in received {
        *counts
            .entry((message.table().to_string(), message.op().to_string()))
            .or_default() += 1;
    }
    counts
}
