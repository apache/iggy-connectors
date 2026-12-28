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

use super::container::{
    DEFAULT_TEST_STREAM, DEFAULT_TEST_TOPIC, ENV_SOURCE_BATCH_SIZE, ENV_SOURCE_CONNECTION_STRING,
    ENV_SOURCE_MAX_BATCH_BYTES, ENV_SOURCE_PATH, ENV_SOURCE_POLL_INTERVAL,
    ENV_SOURCE_START_POSITION, ENV_SOURCE_STREAMS_0_SCHEMA, ENV_SOURCE_STREAMS_0_STREAM,
    ENV_SOURCE_STREAMS_0_TOPIC, ENV_SOURCE_TABLES, ENV_SOURCE_VERBOSE_LOGGING,
    MSSQL_CONTAINER_NAME, MssqlContainer, SA_PASSWORD, SqlClient, connect_to, execute, setup_error,
};
use async_trait::async_trait;
use integration::harness::{TestBinaryError, TestFixture};
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use uuid::Uuid;

pub const MSSQL_ORDERS_INSTANCE: &str = "dbo_orders";
/// The grants of the README's permissions script, word for word. A test checks that the README holds each.
pub const DOCUMENTED_GRANTS: [&str; 3] = [
    "GRANT SELECT ON SCHEMA::cdc TO [<user>];",
    "GRANT SELECT ON [<schema>].[<table>] TO [<user>];",
    "ALTER ROLE [<gating_role>] ADD MEMBER [<user>];",
];
const GATED_ROLE: &str = "cdc_gated";
const GATED_TABLE: &str = "CREATE TABLE dbo.gated (id INT PRIMARY KEY, qty INT NOT NULL, body NVARCHAR(MAX) NULL); \
    EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'gated', @role_name = N'cdc_gated'";
const RESTRICTED_PASSWORD: &str = "Iggy_Restricted_Passw0rd!";
// The table is created in its own batch, because a batch that uses a type must find it when it is compiled.
const ALL_TYPES_TABLE: &str = "EXEC('CREATE TYPE dbo.short_code FROM VARCHAR(10)'); \
    EXEC('CREATE TABLE dbo.types ( \
    id INT PRIMARY KEY, c_tinyint TINYINT, c_smallint SMALLINT, c_bigint BIGINT, c_bit BIT, \
    c_decimal DECIMAL(10, 2), c_numeric NUMERIC(38, 10), c_money MONEY, c_smallmoney SMALLMONEY, \
    c_real REAL, c_float FLOAT, c_char CHAR(5), c_varchar VARCHAR(20), c_nchar NCHAR(4), \
    c_nvarchar NVARCHAR(20), c_text TEXT, c_ntext NTEXT, c_date DATE, c_time TIME(7), \
    c_datetime DATETIME, c_datetime2 DATETIME2(7), c_smalldatetime SMALLDATETIME, \
    c_datetimeoffset DATETIMEOFFSET(3), c_uniqueidentifier UNIQUEIDENTIFIER, c_binary BINARY(4), \
    c_varbinary VARBINARY(MAX), c_image IMAGE, c_rowversion ROWVERSION, c_xml XML, \
    c_geography GEOGRAPHY, c_geometry GEOMETRY, c_hierarchyid HIERARCHYID, \
    c_sysname SYSNAME NULL, c_alias dbo.short_code NULL, \
    c_computed AS (c_tinyint + 1))'); \
    EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'types', @role_name = NULL";
const DEFAULT_TABLES: &str = "[dbo.orders,dbo.customers,sales.order items]";
const DATABASE_PREFIX: &str = "iggy_test_";
// `DATABASE_PREFIX` as a LIKE pattern, since a bare `_` matches any character.
const DATABASE_PREFIX_PATTERN: &str = "iggy[_]test[_]%";
// Databases left by earlier runs are dropped once they are this old, so a live test is never touched.
const STALE_DATABASE_MINUTES: u32 = 30;
const JOB_CONTROL_ATTEMPTS: u32 = 60;
const JOB_CONTROL_INTERVAL: Duration = Duration::from_millis(500);
// How long a wait for the capture job may take, connection and queries included.
const CAPTURE_WAIT_TIMEOUT: Duration = Duration::from_secs(120);
const BACKUP_DIRECTORY: &str = "/var/opt/mssql/data";
// A server that stops answering during teardown must not hang the test.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(60);

/// One database with CDC on three tables, read by the real capture job.
pub struct MssqlSourceFixture {
    container: MssqlContainer,
    database: String,
    settings: Settings,
}

struct Settings {
    poll_interval: &'static str,
    batch_size: usize,
    /// `None` leaves the connector's default.
    max_batch_bytes: Option<usize>,
    capture_job: CaptureJob,
    tables: &'static str,
    password: Option<&'static str>,
    extra_sql: Option<&'static str>,
    start_position: &'static str,
    /// Orders inserted and captured before the connector starts.
    seeded_orders: usize,
    /// A second instance on `dbo.orders` created after the seeded orders, then one more order.
    second_orders_instance: Option<&'static str>,
    /// Logs every batch at info, so a test can count batches.
    verbose_logging: bool,
    /// Runs the connector as its own login instead of sa.
    restricted_login: Option<RestrictedLogin>,
    /// A second instance on `dbo.gated`, without a gating role.
    second_gated_instance: Option<&'static str>,
}

/// A login named after the test database, with the documented grants on `dbo.gated`. It is denied
/// `VIEW ANY DATABASE`, which is stricter than a `public` role without that permission.
#[derive(Clone, Copy)]
struct RestrictedLogin {
    gating_role_member: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            poll_interval: "100ms",
            batch_size: 1000,
            max_batch_bytes: None,
            capture_job: CaptureJob::Running,
            tables: DEFAULT_TABLES,
            password: None,
            extra_sql: None,
            start_position: "earliest",
            seeded_orders: 0,
            second_orders_instance: None,
            verbose_logging: false,
            restricted_login: None,
            second_gated_instance: None,
        }
    }
}

/// Declares a fixture that derefs to [`MssqlSourceFixture`] and changes only its settings.
macro_rules! fixture_variant {
    ($(#[$meta:meta])* $name:ident, $settings:expr) => {
        $(#[$meta])*
        pub struct $name {
            inner: MssqlSourceFixture,
        }

        impl std::ops::Deref for $name {
            type Target = MssqlSourceFixture;

            fn deref(&self) -> &Self::Target {
                &self.inner
            }
        }

        #[async_trait]
        impl TestFixture for $name {
            async fn setup() -> Result<Self, TestBinaryError> {
                Ok(Self {
                    inner: MssqlSourceFixture::setup_with($settings).await?,
                })
            }

            fn connectors_runtime_envs(&self) -> HashMap<String, String> {
                self.inner.envs()
            }
        }
    };
}

fixture_variant!(
    /// Capture job stopped: tests call [`MssqlSourceFixture::scan`], and batches hold at most 10 changes.
    MssqlSourceManualScanFixture,
    Settings {
        poll_interval: "2s",
        batch_size: 10,
        capture_job: CaptureJob::Stopped,
        verbose_logging: true,
        ..Settings::default()
    }
);

fixture_variant!(
    /// Capture job stopped, and a byte budget below any one change, so every batch is cut.
    MssqlSmallByteBudgetFixture,
    Settings {
        poll_interval: "200ms",
        max_batch_bytes: Some(1),
        capture_job: CaptureJob::Stopped,
        verbose_logging: true,
        ..Settings::default()
    }
);

fixture_variant!(
    /// Polls every 30 s, so a test can change the database between two polls. Three orders are
    /// captured before the connector starts. Once their checkpoint is saved, the poll that read
    /// them is over.
    MssqlSlowPollFixture,
    Settings {
        poll_interval: "30s",
        seeded_orders: 3,
        ..Settings::default()
    }
);

fixture_variant!(
    /// The connection string carries a wrong password.
    MssqlInvalidCredentialsFixture,
    Settings {
        password: Some("Wrong_Passw0rd!"),
        ..Settings::default()
    }
);

fixture_variant!(
    /// `dbo.plain` exists but has no capture instance.
    MssqlUncapturedTableFixture,
    Settings {
        tables: "[dbo.orders,dbo.plain]",
        extra_sql: Some("CREATE TABLE dbo.plain (id INT PRIMARY KEY)"),
        ..Settings::default()
    }
);

fixture_variant!(
    /// `start_position = "latest"`, with three orders captured before the connector starts.
    MssqlLatestStartFixture,
    Settings {
        start_position: "latest",
        seeded_orders: 3,
        ..Settings::default()
    }
);

fixture_variant!(
    /// Three orders held only by `dbo_orders`, then `dbo_orders_v2` and a fourth order held by both.
    MssqlOlderInstanceHistoryFixture,
    Settings {
        seeded_orders: 3,
        second_orders_instance: Some("dbo_orders_v2"),
        ..Settings::default()
    }
);

fixture_variant!(
    /// `dbo.codes` has a unique `code` column, seeded with (1, 10) and (2, 20).
    MssqlUniqueSwapFixture,
    Settings {
        tables: "[dbo.codes]",
        extra_sql: Some(
            "CREATE TABLE dbo.codes (id INT PRIMARY KEY, code INT NOT NULL UNIQUE); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'codes', \
             @role_name = NULL; \
             INSERT INTO dbo.codes (id, code) VALUES (1, 10), (2, 20)"
        ),
        ..Settings::default()
    }
);

fixture_variant!(
    /// The connector runs as a restricted login with every documented grant on the gated `dbo.gated`.
    MssqlRestrictedLoginFixture,
    Settings {
        tables: "[dbo.gated]",
        extra_sql: Some(GATED_TABLE),
        restricted_login: Some(RestrictedLogin {
            gating_role_member: true,
        }),
        ..Settings::default()
    }
);

fixture_variant!(
    /// As [`MssqlRestrictedLoginFixture`], but the login is not in the gating role of `dbo_gated`.
    MssqlRestrictedLoginWithoutRoleFixture,
    Settings {
        tables: "[dbo.gated]",
        extra_sql: Some(GATED_TABLE),
        restricted_login: Some(RestrictedLogin {
            gating_role_member: false,
        }),
        ..Settings::default()
    }
);

fixture_variant!(
    /// As [`MssqlRestrictedLoginWithoutRoleFixture`], with a newer instance `dbo_gated_v2` that
    /// has no gating role, so the login reads it.
    MssqlRestrictedLoginWithoutOlderRoleFixture,
    Settings {
        tables: "[dbo.gated]",
        extra_sql: Some(GATED_TABLE),
        restricted_login: Some(RestrictedLogin {
            gating_role_member: false,
        }),
        second_gated_instance: Some("dbo_gated_v2"),
        ..Settings::default()
    }
);

fixture_variant!(
    /// `dbo.variants` captures a `sql_variant` column, which the connector does not support.
    MssqlUnsupportedTypeFixture,
    Settings {
        tables: "[dbo.variants]",
        extra_sql: Some(
            "CREATE TABLE dbo.variants (id INT PRIMARY KEY, value SQL_VARIANT NULL); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'variants', \
             @role_name = NULL"
        ),
        ..Settings::default()
    }
);

fixture_variant!(
    /// The capture instance of `dbo.totals` lists only a computed column. SQL Server allows that
    /// only when the primary key, if any, is among the captured columns.
    MssqlComputedOnlyFixture,
    Settings {
        tables: "[dbo.totals]",
        extra_sql: Some(
            "CREATE TABLE dbo.totals (qty INT NOT NULL, doubled AS (qty * 2)); \
             EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'totals', \
             @role_name = NULL, @captured_column_list = N'doubled', @supports_net_changes = 0"
        ),
        ..Settings::default()
    }
);

fixture_variant!(
    /// `dbo.types` captures one column of every supported type.
    MssqlAllTypesFixture,
    Settings {
        tables: "[dbo.types]",
        extra_sql: Some(ALL_TYPES_TABLE),
        ..Settings::default()
    }
);

fixture_variant!(
    /// The database was enabled for CDC and then disabled again, so it has the tables but no CDC.
    MssqlCdcDisabledFixture,
    Settings {
        extra_sql: Some("EXEC sys.sp_cdc_disable_db"),
        capture_job: CaptureJob::None,
        ..Settings::default()
    }
);

fixture_variant!(
    /// `dbo.missing` does not exist.
    MssqlMissingTableFixture,
    Settings {
        tables: "[dbo.orders,dbo.missing]",
        ..Settings::default()
    }
);

fixture_variant!(
    /// Two configured names that resolve to one table under the default case-insensitive collation.
    MssqlDuplicateTableFixture,
    Settings {
        tables: "[dbo.orders,dbo.ORDERS]",
        ..Settings::default()
    }
);

/// A session that holds a transaction open until `commit`.
pub struct OpenTransaction {
    client: SqlClient,
}

impl OpenTransaction {
    pub async fn execute(&mut self, sql: &str) {
        execute(&mut self.client, sql)
            .await
            .unwrap_or_else(|error| panic!("SQL failed: {error}\n{sql}"));
    }

    pub async fn commit(mut self) {
        self.execute("COMMIT TRANSACTION").await;
    }
}

impl MssqlSourceFixture {
    pub async fn client(&self) -> Result<SqlClient, TestBinaryError> {
        self.container.connect(&self.database).await
    }

    pub async fn execute(&self, sql: &str) {
        let mut client = self.client().await.expect("connect to test database");
        execute(&mut client, sql)
            .await
            .unwrap_or_else(|error| panic!("SQL failed: {error}\n{sql}"));
    }

    /// Runs one capture scan. Retries while a stopping capture job still holds the log reader.
    pub async fn scan(&self) {
        let mut client = self.client().await.expect("connect to test database");
        let mut last_error = String::new();
        for _ in 0..JOB_CONTROL_ATTEMPTS {
            match execute(&mut client, "EXEC sys.sp_cdc_scan").await {
                Ok(_) => return,
                Err(error) => last_error = error.to_string(),
            }
            sleep(JOB_CONTROL_INTERVAL).await;
        }
        panic!("sp_cdc_scan kept failing: {last_error}");
    }

    /// The commit LSN of the `position`-th change row (1-based) of a capture instance, as hex.
    pub async fn change_lsn(&self, capture_instance: &str, position: usize) -> String {
        let mut client = self.client().await.expect("connect to test database");
        let sql = format!(
            "SELECT CONVERT(VARCHAR(22), __$start_lsn, 1) FROM cdc.[{capture_instance}_CT] \
             ORDER BY __$start_lsn, __$seqval, __$operation \
             OFFSET {} ROWS FETCH NEXT 1 ROWS ONLY",
            position - 1
        );
        let rows = execute(&mut client, &sql).await.expect("read change LSN");
        rows.first()
            .and_then(|row| row.get::<&str, _>(0))
            .map_or_else(
                || panic!("no change row {position} in {capture_instance}"),
                str::to_string,
            )
    }

    /// Deletes every change row of the instance below `low_water_mark`, as the cleanup job would.
    pub async fn cleanup_below(&self, capture_instance: &str, low_water_mark: &str) {
        self.execute(&format!(
            "EXEC sys.sp_cdc_cleanup_change_table @capture_instance = N'{capture_instance}', \
             @low_water_mark = {low_water_mark}, @threshold = 100000"
        ))
        .await;
    }

    pub async fn recovery_fork_guid(&self) -> String {
        let mut client = self.client().await.expect("connect to test database");
        let rows = execute(
            &mut client,
            "SELECT CONVERT(VARCHAR(36), recovery_fork_guid) FROM sys.database_recovery_status WHERE database_id = DB_ID()",
        )
        .await
        .expect("read recovery_fork_guid");
        rows.first()
            .and_then(|row| row.get::<&str, _>(0))
            .map(str::to_string)
            .expect("recovery_fork_guid row")
    }

    /// Disables CDC on the database and enables it again, with no table enabled. That leaves an
    /// empty `cdc.lsn_time_mapping` and no capture instance.
    pub async fn disable_and_enable_cdc(&self) {
        self.execute("EXEC sys.sp_cdc_disable_db; EXEC sys.sp_cdc_enable_db")
            .await;
    }

    /// As [`Self::disable_and_enable_cdc`], and then enables `dbo.orders` again under its old
    /// instance name. The capture job is created first and left unstarted. Enabling the table
    /// then does not start it, so the mapping table stays empty.
    pub async fn disable_and_enable_cdc_with_orders_instance(&self) {
        self.execute(&format!(
            "EXEC sys.sp_cdc_disable_db; EXEC sys.sp_cdc_enable_db; \
             EXEC sys.sp_cdc_add_job @job_type = N'capture', @start_job = 0; {}",
            enable_orders_instance(MSSQL_ORDERS_INSTANCE)
        ))
        .await;
        let maximum = self
            .one_word(
                "SELECT CASE WHEN sys.fn_cdc_get_max_lsn() IS NULL THEN 'absent' ELSE 'set' END",
            )
            .await;
        assert_eq!(maximum, "absent", "the capture job must not have run");
    }

    /// Disables CDC on the database, which drops every capture instance and the capture job.
    pub async fn disable_cdc(&self) {
        self.execute("EXEC sys.sp_cdc_disable_db").await;
    }

    /// Adds a second capture instance on `dbo.orders`.
    pub async fn add_orders_instance(&self, capture_instance: &str) {
        self.execute(&enable_orders_instance(capture_instance))
            .await;
    }

    /// Tries to add a second capture instance on `dbo.orders` and gives up on a lock after a second.
    pub async fn try_add_orders_instance(&self, capture_instance: &str) -> Result<(), String> {
        let mut client = self.client().await.expect("connect to test database");
        let sql = format!(
            "SET LOCK_TIMEOUT 1000; {}",
            enable_orders_instance(capture_instance)
        );
        execute(&mut client, &sql)
            .await
            .map(|_rows| ())
            .map_err(|error| error.to_string())
    }

    /// Opens a transaction on its own session, runs `sql` in it and leaves it open.
    pub async fn begin_transaction(&self, sql: &str) -> OpenTransaction {
        let mut transaction = OpenTransaction {
            client: self.client().await.expect("connect to test database"),
        };
        transaction
            .execute(&format!("BEGIN TRANSACTION; {sql}"))
            .await;
        transaction
    }

    /// Adds a second capture instance on `dbo.gated`, without a gating role.
    pub async fn add_gated_instance(&self, capture_instance: &str) {
        self.execute(&format!(
            "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'gated', \
             @role_name = NULL, @capture_instance = N'{capture_instance}'"
        ))
        .await;
    }

    /// Adds the restricted user, which is named after the database, to the gating role.
    pub async fn join_gating_role(&self) {
        self.execute(&format!(
            "ALTER ROLE [{GATED_ROLE}] ADD MEMBER [{}]",
            self.database
        ))
        .await;
    }

    /// Removes the restricted user, which is named after the database, from the gating role.
    pub async fn leave_gating_role(&self) {
        self.execute(&format!(
            "ALTER ROLE [{GATED_ROLE}] DROP MEMBER [{}]",
            self.database
        ))
        .await;
    }

    /// Drops a capture instance of `dbo.orders` with all of its change rows.
    pub async fn drop_orders_instance(&self, capture_instance: &str) {
        self.execute(&format!(
            "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'orders', \
             @capture_instance = N'{capture_instance}'"
        ))
        .await;
    }

    /// Waits until the capture job has written `count` change rows for the instance.
    pub async fn wait_for_change_rows(&self, capture_instance: &str, count: usize) {
        let sql = format!("SELECT COUNT(*) FROM cdc.[{capture_instance}_CT]");
        // `None` until a count returns, so a wait that never got an answer does not read as zero rows.
        let mut seen = None;
        // One deadline over the connection and every query. A count that waits on a lock would
        // otherwise never end, and the last count would never be reported.
        let counting = async {
            let mut client = self.client().await.expect("connect to test database");
            loop {
                let rows = execute(&mut client, &sql).await.expect("count change rows");
                let counted = rows
                    .first()
                    .and_then(|row| row.get::<i32, _>(0))
                    .and_then(|rows| usize::try_from(rows).ok())
                    .unwrap_or_default();
                seen = Some(counted);
                if counted >= count {
                    return;
                }
                sleep(JOB_CONTROL_INTERVAL).await;
            }
        };
        let finished = timeout_at(Instant::now() + CAPTURE_WAIT_TIMEOUT, counting).await;
        let last = seen.map_or_else(
            || "no count returned".to_string(),
            |counted| format!("the last count that returned was {counted}"),
        );
        assert!(
            finished.is_ok(),
            "waited for {count} change rows of {capture_instance} until the {CAPTURE_WAIT_TIMEOUT:?} deadline: {last}"
        );
    }

    /// Runs a query that answers with one word, such as the README's rotation check.
    pub async fn one_word(&self, sql: &str) -> String {
        let mut client = self.client().await.expect("connect to test database");
        let rows = execute(&mut client, sql).await.expect("run the query");
        rows.first()
            .and_then(|row| row.get::<&str, _>(0))
            .map_or_else(|| "no row".to_string(), str::to_string)
    }

    /// Waits until the capture job has processed the drop of the instance's table, which removes
    /// the instance from `cdc.change_tables`.
    pub async fn wait_until_instance_is_gone(&self, capture_instance: &str) {
        let sql = format!(
            "SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance = N'{capture_instance}'"
        );
        // Whether any count returned. A count that waits on a lock says nothing about the instance.
        let mut answered = false;
        // One deadline over the connection and every query, as in `wait_for_change_rows`.
        let counting = async {
            let mut client = self.client().await.expect("connect to test database");
            loop {
                let rows = execute(&mut client, &sql)
                    .await
                    .expect("count capture instances");
                answered = true;
                if rows.first().and_then(|row| row.get::<i32, _>(0)) == Some(0) {
                    return;
                }
                sleep(JOB_CONTROL_INTERVAL).await;
            }
        };
        let finished = timeout_at(Instant::now() + CAPTURE_WAIT_TIMEOUT, counting).await;
        let last = if answered {
            "it was still listed at the last count that returned"
        } else {
            "no count returned"
        };
        assert!(
            finished.is_ok(),
            "waited for capture instance {capture_instance} to leave cdc.change_tables until the {CAPTURE_WAIT_TIMEOUT:?} deadline: {last}"
        );
    }

    /// Kills every other session on the test database, which drops the connector's connection.
    pub async fn kill_other_sessions(&self) -> usize {
        let mut client = self.client().await.expect("connect to test database");
        let rows = execute(
            &mut client,
            "SELECT session_id FROM sys.dm_exec_sessions \
             WHERE database_id = DB_ID() AND session_id <> @@SPID AND is_user_process = 1 \
             AND program_name NOT LIKE N'SQLAgent%'",
        )
        .await
        .expect("list sessions");
        let sessions: Vec<i16> = rows.iter().filter_map(|row| row.get::<i16, _>(0)).collect();
        for session in &sessions {
            execute(&mut client, &format!("KILL {session}"))
                .await
                .expect("kill session");
        }
        sessions.len()
    }

    /// Backs the database up and restores the backup over itself, keeping CDC.
    pub async fn backup_and_restore(&self) {
        let database = &self.database;
        let backup = format!("{BACKUP_DIRECTORY}/{database}.bak");
        let mut master = self.container.connect("master").await.expect("connect");
        execute(
            &mut master,
            &format!("BACKUP DATABASE [{database}] TO DISK = N'{backup}' WITH INIT"),
        )
        .await
        .expect("backup");
        // OFFLINE, not SINGLE_USER: a running connector could take the single slot before RESTORE.
        execute(
            &mut master,
            &format!(
                "ALTER DATABASE [{database}] SET OFFLINE WITH ROLLBACK IMMEDIATE; \
                 RESTORE DATABASE [{database}] FROM DISK = N'{backup}' WITH REPLACE, KEEP_CDC"
            ),
        )
        .await
        .expect("restore");
        // The backup lives in the shared container, so it is removed rather than left to pile up.
        let removed = std::process::Command::new("docker")
            .args(["exec", MSSQL_CONTAINER_NAME, "rm", "-f", &backup])
            .status();
        if !removed.is_ok_and(|status| status.success()) {
            tracing::warn!("Could not remove backup {backup} from {MSSQL_CONTAINER_NAME}");
        }
    }

    /// Drops the database and creates an empty one with the same name and no CDC, which is what
    /// a connection string pointed at another database mostly reaches.
    pub async fn replace_database_without_cdc(&self) {
        let mut master = self.container.connect("master").await.expect("connect");
        drop_database(&mut master, &self.database)
            .await
            .expect("drop database");
        execute(&mut master, &format!("CREATE DATABASE [{}]", self.database))
            .await
            .expect("create empty database");
    }

    /// Drops the database and creates a new one with the same name, tables and CDC setup.
    pub async fn recreate_database(&self) {
        let mut master = self.container.connect("master").await.expect("connect");
        drop_database(&mut master, &self.database)
            .await
            .expect("drop database");
        create_database(&self.container, &self.database)
            .await
            .expect("re-create database");
    }

    async fn setup_with(settings: Settings) -> Result<Self, TestBinaryError> {
        let container = MssqlContainer::start().await?;
        let mut master = container.connect("master").await?;
        drop_stale_databases(&mut master).await?;
        let database = format!("{DATABASE_PREFIX}{}", Uuid::new_v4().simple());
        create_database(&container, &database).await?;
        let mut client = container.connect(&database).await?;
        if let Some(sql) = settings.extra_sql {
            execute(&mut client, sql)
                .await
                .map_err(|error| setup_error(format!("Fixture SQL failed: {error}")))?;
        }
        if let Some(login) = settings.restricted_login {
            create_restricted_login(&mut master, &mut client, &database, login).await?;
        }
        match settings.capture_job {
            CaptureJob::Running => restart_capture_job(&mut client).await?,
            CaptureJob::Stopped => stop_capture_job(&mut client).await?,
            CaptureJob::None => {}
        }
        let fixture = Self {
            container,
            database,
            settings,
        };
        if let Some(capture_instance) = fixture.settings.second_gated_instance {
            fixture.add_gated_instance(capture_instance).await;
        }
        if fixture.settings.seeded_orders > 0 {
            let values: Vec<String> = (1..=fixture.settings.seeded_orders)
                .map(|id| format!("({id}, 1.00)"))
                .collect();
            fixture
                .execute(&format!(
                    "INSERT INTO dbo.orders (id, amount) VALUES {}",
                    values.join(", ")
                ))
                .await;
            fixture
                .wait_for_change_rows(MSSQL_ORDERS_INSTANCE, fixture.settings.seeded_orders)
                .await;
        }
        if let Some(capture_instance) = fixture.settings.second_orders_instance {
            fixture.add_orders_instance(capture_instance).await;
            let id = fixture.settings.seeded_orders + 1;
            fixture
                .execute(&format!(
                    "INSERT INTO dbo.orders (id, amount) VALUES ({id}, 1.00)"
                ))
                .await;
            fixture.wait_for_change_rows(capture_instance, 1).await;
            fixture
                .wait_for_change_rows(MSSQL_ORDERS_INSTANCE, id)
                .await;
        }
        Ok(fixture)
    }

    fn envs(&self) -> HashMap<String, String> {
        let mut envs = HashMap::from([
            (
                ENV_SOURCE_CONNECTION_STRING.to_string(),
                match self.settings.restricted_login {
                    Some(_) => self.container.connection_string(
                        &self.database,
                        &self.database,
                        RESTRICTED_PASSWORD,
                    ),
                    None => self.container.connection_string(
                        &self.database,
                        "sa",
                        self.settings.password.unwrap_or(SA_PASSWORD),
                    ),
                },
            ),
            (
                ENV_SOURCE_TABLES.to_string(),
                self.settings.tables.to_string(),
            ),
            (
                ENV_SOURCE_POLL_INTERVAL.to_string(),
                self.settings.poll_interval.to_string(),
            ),
            (
                ENV_SOURCE_START_POSITION.to_string(),
                self.settings.start_position.to_string(),
            ),
            (
                ENV_SOURCE_VERBOSE_LOGGING.to_string(),
                self.settings.verbose_logging.to_string(),
            ),
            (
                ENV_SOURCE_BATCH_SIZE.to_string(),
                self.settings.batch_size.to_string(),
            ),
            (
                ENV_SOURCE_STREAMS_0_STREAM.to_string(),
                DEFAULT_TEST_STREAM.to_string(),
            ),
            (
                ENV_SOURCE_STREAMS_0_TOPIC.to_string(),
                DEFAULT_TEST_TOPIC.to_string(),
            ),
            (ENV_SOURCE_STREAMS_0_SCHEMA.to_string(), "json".to_string()),
            (
                ENV_SOURCE_PATH.to_string(),
                "libiggy_connector_mssql_source".to_string(),
            ),
        ]);
        if let Some(max_batch_bytes) = self.settings.max_batch_bytes {
            let _: Option<String> = envs.insert(
                ENV_SOURCE_MAX_BATCH_BYTES.to_string(),
                max_batch_bytes.to_string(),
            );
        }
        envs
    }
}

#[async_trait]
impl TestFixture for MssqlSourceFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Self::setup_with(Settings::default()).await
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.envs()
    }
}

/// Drops the test database so its capture job stops polling in the shared container.
impl Drop for MssqlSourceFixture {
    fn drop(&mut self) {
        let port = self.container.port;
        let database = self.database.clone();
        let restricted = self.settings.restricted_login.is_some();
        // Drop cannot await, and the test's runtime may be shutting down, so a short-lived runtime does the work.
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| format!("no runtime: {error}"))?;
            let cleanup = async {
                let mut master = connect_to(port, "master")
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                drop_database(&mut master, &database)
                    .await
                    .map_err(|error| error.to_string())?;
                if restricted {
                    drop_login(&mut master, &database)
                        .await
                        .map_err(|error| error.to_string())?;
                }
                Ok(())
            };
            // The timer needs the runtime, so the timeout is built inside it.
            runtime
                .block_on(async { timeout(CLEANUP_TIMEOUT, cleanup).await })
                .unwrap_or_else(|_| Err(format!("timed out after {CLEANUP_TIMEOUT:?}")))
        })
        .join()
        .unwrap_or_else(|_| Err("panicked".to_string()));
        if let Err(reason) = dropped {
            tracing::warn!(
                "Could not drop test database or login {} ({reason}), the stale sweep will",
                self.database
            );
        }
    }
}

enum CaptureJob {
    Running,
    Stopped,
    /// CDC is disabled on the database, so there is no job.
    None,
}

async fn create_database(
    container: &MssqlContainer,
    database: &str,
) -> Result<(), TestBinaryError> {
    let mut master = container.connect("master").await?;
    execute(&mut master, &format!("CREATE DATABASE [{database}]"))
        .await
        .map_err(|error| setup_error(format!("CREATE DATABASE failed: {error}")))?;
    let mut client = container.connect(database).await?;
    execute(
        &mut client,
        "EXEC sys.sp_cdc_enable_db; \
         CREATE TABLE dbo.orders (id INT PRIMARY KEY, amount DECIMAL(10, 2) NOT NULL, note NVARCHAR(MAX) NULL); \
         CREATE TABLE dbo.customers (id INT PRIMARY KEY, visits INT NOT NULL); \
         EXEC('CREATE SCHEMA sales'); \
         CREATE TABLE sales.[order items] (line_no INT PRIMARY KEY, qty INT NOT NULL); \
         EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL; \
         EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'customers', @role_name = NULL; \
         EXEC sys.sp_cdc_enable_table @source_schema = N'sales', @source_name = N'order items', @role_name = NULL; \
         EXEC sys.sp_cdc_change_job @job_type = N'capture', @maxtrans = 10, @pollinginterval = 1",
    )
    .await
    .map_err(|error| setup_error(format!("CDC setup failed: {error}")))?;
    Ok(())
}

/// Restarts the capture job so the short polling interval set at creation takes effect.
async fn restart_capture_job(client: &mut SqlClient) -> Result<(), TestBinaryError> {
    stop_capture_job(client).await?;
    retry_job_control(client, "EXEC sys.sp_cdc_start_job @job_type = N'capture'").await
}

async fn stop_capture_job(client: &mut SqlClient) -> Result<(), TestBinaryError> {
    retry_job_control(client, "EXEC sys.sp_cdc_stop_job @job_type = N'capture'").await
}

async fn retry_job_control(client: &mut SqlClient, sql: &str) -> Result<(), TestBinaryError> {
    let mut last_error = String::new();
    for _ in 0..JOB_CONTROL_ATTEMPTS {
        match execute(client, sql).await {
            Ok(_) => return Ok(()),
            // 22268: the job is already in the requested state.
            Err(error) if error.code() == Some(22268) => return Ok(()),
            Err(error) => last_error = error.to_string(),
        }
        sleep(JOB_CONTROL_INTERVAL).await;
    }
    Err(setup_error(format!("{sql} kept failing: {last_error}")))
}

async fn drop_database(
    master: &mut SqlClient,
    database: &str,
) -> Result<(), tiberius::error::Error> {
    execute(
        master,
        &format!(
            "IF DB_ID(N'{database}') IS NOT NULL BEGIN \
             ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; \
             DROP DATABASE [{database}]; END"
        ),
    )
    .await
    .map(|_| ())
}

/// Creates the login named `name` with the documented grants, and denies it `VIEW ANY DATABASE`.
async fn create_restricted_login(
    master: &mut SqlClient,
    client: &mut SqlClient,
    name: &str,
    login: RestrictedLogin,
) -> Result<(), TestBinaryError> {
    execute(
        master,
        &format!(
            "CREATE LOGIN [{name}] WITH PASSWORD = N'{RESTRICTED_PASSWORD}', CHECK_POLICY = OFF; \
             DENY VIEW ANY DATABASE TO [{name}]"
        ),
    )
    .await
    .map_err(|error| setup_error(format!("CREATE LOGIN failed: {error}")))?;
    let mut sql = format!("CREATE USER [{name}] FOR LOGIN [{name}]; ");
    for grant in DOCUMENTED_GRANTS {
        if grant.starts_with("ALTER ROLE") && !login.gating_role_member {
            continue;
        }
        sql.push_str(
            &grant
                .replace("<user>", name)
                .replace("<schema>", "dbo")
                .replace("<table>", "gated")
                .replace("<gating_role>", GATED_ROLE),
        );
        sql.push(' ');
    }
    execute(client, &sql)
        .await
        .map_err(|error| setup_error(format!("Restricted login grants failed: {error}")))?;
    Ok(())
}

/// Ends the login's sessions first, because a login with a session cannot be dropped.
async fn drop_login(master: &mut SqlClient, login: &str) -> Result<(), tiberius::error::Error> {
    execute(
        master,
        &format!(
            "DECLARE @kill NVARCHAR(MAX) = N''; \
             SELECT @kill += N'KILL ' + CAST(session_id AS NVARCHAR(10)) + N'; ' \
             FROM sys.dm_exec_sessions WHERE login_name = N'{login}'; \
             EXEC (@kill); \
             IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}]"
        ),
    )
    .await
    .map(|_| ())
}

fn enable_orders_instance(capture_instance: &str) -> String {
    format!(
        "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', \
         @role_name = NULL, @capture_instance = N'{capture_instance}'"
    )
}

async fn drop_stale_databases(master: &mut SqlClient) -> Result<(), TestBinaryError> {
    let rows = execute(
        master,
        &format!(
            "SELECT name FROM sys.databases WHERE name LIKE N'{DATABASE_PREFIX_PATTERN}' \
             AND create_date < DATEADD(MINUTE, -{STALE_DATABASE_MINUTES}, GETDATE())"
        ),
    )
    .await
    .map_err(|error| setup_error(format!("Failed to list stale databases: {error}")))?;
    let names: Vec<String> = rows
        .iter()
        .filter_map(|row| row.get::<&str, _>(0).map(str::to_string))
        .collect();
    for name in names {
        // A failed drop only leaves a stale database behind, so it does not fail the test.
        let _dropped = drop_database(master, &name).await;
    }
    let login_rows = execute(
        master,
        &format!(
            "SELECT name FROM sys.server_principals WHERE type = 'S' AND name LIKE N'{DATABASE_PREFIX_PATTERN}' \
             AND create_date < DATEADD(MINUTE, -{STALE_DATABASE_MINUTES}, GETDATE())"
        ),
    )
    .await
    .map_err(|error| setup_error(format!("Failed to list stale logins: {error}")))?;
    let logins: Vec<String> = login_rows
        .iter()
        .filter_map(|row| row.get::<&str, _>(0).map(str::to_string))
        .collect();
    for login in logins {
        let _dropped = drop_login(master, &login).await;
    }
    Ok(())
}
