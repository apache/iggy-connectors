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

//! One schema and one outbound server per test, created before the test and removed after it, also when it fails.
//! The tables exist before the outbound server, so their `CREATE TABLE` never reaches the stream. All SQL runs in a DBA
//! session of the PDB, which captures the same changes as a session of the table owner.
//!
//! A fixture removes only what it created itself. It never removes the objects of a run that died. The suite refuses to
//! start while they exist, names them, and prints the `xstream_teardown.sql` command that removes each one.

use std::fmt::Write;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::{OracleSource, OracleSourceConfig};
use iggy_connector_sdk::Source;
use serde_json::{Value, json};

use crate::env::OracleEnv;

const COLUMNS_VIEW: &str = "SYS.CDB_TAB_COLUMNS";

/// Every schema and outbound server of the tests is named `IGGYT_<number>`. Names are unique because only one suite
/// runs on a database at a time and `OracleFixture::start` refuses to run while an object of that form exists. The
/// name is the only mark of a test object. `xstream_teardown.sql` repeats `NAME_PATTERN`,
/// so change them together.
const NAME_PREFIX: &str = "IGGYT";
const NAME_PATTERN: &str = "^IGGYT_[0-9]+$";
/// The connect user of `start_as_connect_user` is a common user, so Oracle requires the `C##` prefix.
const COMMON_USER_PREFIX: &str = "C##";
const COMMON_USER_PATTERN: &str = "^C##IGGYT_[0-9]+$";
/// The grants that the README lists for a login user other than the administrator.
const CONNECT_USER_VIEWS: [&str; 4] = [
    "dba_xstream_outbound",
    "cdb_xstream_out_support_mode",
    "cdb_tab_columns",
    "cdb_pdbs",
];
const NO_OWN_OBJECT: &str = "-";
const TEARDOWN_COMMAND: &str = "sqlplus / as sysdba @scripts/oracle/xstream_teardown.sql";
const POLL_INTERVAL: &str = "50ms";
const POLL_BUDGET: &str = "1s";
const SCHEMA_PASSWORD: &str = "Iggy_test_1";
const SCRIPT_PREVIEW_CHARS: usize = 300;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
/// The restart of the coordinator takes 1 to 4 seconds on 19.3.
const COORDINATOR_INTERVAL: Duration = Duration::from_millis(500);
const COORDINATOR_IDLE: &str = "IDLE";
const PROGRESS_DEADLINE: Duration = Duration::from_secs(120);

static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);
static LEFTOVERS: OnceLock<Result<(), String>> = OnceLock::new();

/// Its calls run `sqlplus` and sleep on the calling thread, so each blocks the one runtime thread of an async test.
pub struct OracleFixture {
    env: OracleEnv,
    name: String,
    /// The PDBs in which this fixture created the schema, and whether it created the outbound server. `Drop` removes
    /// only these, so a failed `CREATE USER` on a name that exists never drops the existing user.
    schema_pdbs: Vec<String>,
    server_created: bool,
    /// The common user that `start_as_connect_user` created, which `config` then logs in as.
    connect_user: Option<String>,
}

impl OracleFixture {
    /// Creates the schema, the tables and the outbound server. `tables` holds the table name and its column list,
    /// for example `("ORDERS", "(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(20))")`. Every table gets full supplemental
    /// logging, so updates carry their before image.
    pub fn start(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let mut fixture = Self::new(env, tables);
        fixture.create_outbound_server(None);
        fixture
    }

    /// Like `start`, with an outbound server that uses the given LCR ID version. Oracle picks version 2 when
    /// `COMPATIBLE` is 12.2 or higher, so only version 1 is worth asking for.
    pub fn start_with_lcrid_version(env: OracleEnv, tables: &[(&str, &str)], version: u8) -> Self {
        let mut fixture = Self::new(env, tables);
        fixture.create_outbound_server(Some(version));
        fixture
    }

    /// Like `start`, with a new common user as the connect user of the outbound server, which holds only the grants
    /// that the README lists for a login user other than the administrator. `config` logs in as that user.
    pub fn start_as_connect_user(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let mut fixture = Self::new(env, tables);
        fixture.create_outbound_server(None);
        let user = fixture.create_connect_user();
        fixture.set_connect_user(&user);
        fixture
    }

    fn new(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let name = format!(
            "{NAME_PREFIX}_{}",
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        );
        let mut fixture = Self {
            env,
            name,
            schema_pdbs: Vec::new(),
            server_created: false,
            connect_user: None,
        };
        if let Err(error) = LEFTOVERS.get_or_init(|| fixture.find_leftovers(None)) {
            panic!("{error}");
        }
        let pdb = fixture.env.pdb.clone();
        fixture.create_schema(&pdb, tables);
        fixture
    }

    /// `SCHEMA.TABLE` of a table made by `start`, for SQL and for the `tables` setting of the connector.
    pub fn table(&self, table: &str) -> String {
        format!("{}.{table}", self.name)
    }

    pub fn server(&self) -> &str {
        &self.name
    }

    /// Runs the script in a DBA session of the PDB and fails the test on the first Oracle error. Each statement ends
    /// with a semicolon, and a PL/SQL block ends with a line holding a slash. Commit explicitly.
    pub fn sql(&self, script: &str) {
        self.sql_in(&self.env.pdb, script);
    }

    /// The commit SCNs of the rows of `table`, in `ID` order, from `COMMIT_SCN` of `FLASHBACK_TRANSACTION_QUERY`.
    /// `ORA_ROWSCN` is only an upper bound of the commit SCN, also with `ROWDEPENDENCIES`. The view needs minimal
    /// supplemental logging, which the setup script enables, and the `SELECT ANY TRANSACTION` privilege of the DBA login.
    pub fn commit_scns(&self, table: &str) -> Vec<u64> {
        let (owner, name) = table.split_once('.').expect("OWNER.TABLE");
        self.query(&format!(
            "SELECT f.commit_scn FROM {table} t JOIN flashback_transaction_query f ON f.row_id = ROWIDTOCHAR(t.ROWID) \
             WHERE f.table_owner = '{owner}' AND f.table_name = '{name}' AND f.operation = 'INSERT' ORDER BY t.ID;\n"
        ))
        .split_whitespace()
            .map(|scn| scn.parse().expect("numeric SCN"))
            .collect()
    }

    /// The current SCN of the database.
    pub fn current_scn(&self) -> u64 {
        self.query("SELECT CURRENT_SCN FROM V$DATABASE;\n")
            .trim()
            .parse()
            .expect("numeric SCN")
    }

    /// `START_SCN` of this server, from which its capture process captures. It equals `FIRST_SCN` of a new capture
    /// process on 19.3 (measured).
    pub fn capture_start_scn(&self) -> u64 {
        self.query_root(&format!(
            "SELECT start_scn FROM dba_xstream_outbound WHERE server_name = '{}';\n",
            self.name
        ))
        .trim()
        .parse()
        .expect("numeric SCN")
    }

    /// Like `sql`, and returns what the script printed.
    pub fn query(&self, script: &str) -> String {
        self.query_root(&format!(
            "ALTER SESSION SET CONTAINER = {};\n{script}",
            self.env.pdb
        ))
    }

    /// Runs the script in a DBA session of the CDB root, for statements that act on sessions of every container, and
    /// returns what the script printed.
    pub fn query_root(&self, script: &str) -> String {
        self.run_checked(&self.env.dba_login, script)
    }

    fn run_checked(&self, connect: &str, script: &str) -> String {
        match self.env.sqlplus.run(connect, script) {
            Ok(output) => output,
            Err(error) => panic!(
                "SQL failed for {}: {error}\n--- script ---\n{}",
                self.name,
                script
                    .chars()
                    .take(SCRIPT_PREVIEW_CHARS)
                    .collect::<String>()
            ),
        }
    }

    /// Like `query_root`, and fails when the query is still running at `deadline`.
    pub fn query_root_until(&self, script: &str, deadline: Instant) -> String {
        match self
            .env
            .sqlplus
            .run_until(&self.env.dba_login, script, deadline)
        {
            Ok(output) => output,
            Err(error) => panic!("SQL failed for {}: {error}", self.name),
        }
    }

    /// Kills the session of the outbound server client on the database side.
    pub fn kill_outbound_session(&self) {
        self.query_root(&format!(
            "BEGIN\n  FOR s IN (SELECT sid, serial# FROM v$xstream_outbound_server WHERE server_name = '{}') LOOP\n    EXECUTE IMMEDIATE 'ALTER SYSTEM KILL SESSION ''' || s.sid || ',' || s.serial# || ''' IMMEDIATE';\n  END LOOP;\nEND;\n/\n",
            self.name
        ));
    }

    /// Hides the PDBs from the login user in `CDB_TAB_COLUMNS` only, so that the support view still shows them. The
    /// attribute is removed when the guard drops, which resets it to the default. A setting that the user already has
    /// for that view would be lost with it, so the fixture stops when it finds one.
    pub fn hide_pdbs_in_columns_view(&self) -> ColumnsViewGuard<'_> {
        let existing = self.query_root(&format!(
            "SELECT all_containers || ' ' || NVL(container_name, '-') FROM dba_container_data \
             WHERE username = UPPER('{}') AND owner = 'SYS' AND object_name = 'CDB_TAB_COLUMNS' AND default_attr = 'N';\n",
            self.env.user
        ));
        assert!(
            existing.trim().is_empty(),
            "CONTAINER_DATA of {} already has an entry for {COLUMNS_VIEW}, and the test would reset it: {}",
            self.env.user,
            existing.trim()
        );
        self.query_root(&format!(
            "ALTER USER {} SET CONTAINER_DATA = (CDB$ROOT) FOR {COLUMNS_VIEW} CONTAINER = CURRENT;\n",
            self.env.user
        ));
        ColumnsViewGuard { fixture: self }
    }

    /// Closes `source` and waits until Oracle has restarted the apply coordinator of this server. Oracle 19.3 restarts
    /// the coordinator after every detach. An attach that arrives during that restart makes the new coordinator time
    /// out on an exclusive lock, and Oracle leaves the server ABORTED (measured: 10 of 92 reopens within milliseconds
    /// of a detach). A restart of the connectors runtime attaches about a second after the detach, inside that window.
    pub async fn close(&self, mut source: OracleSource) {
        let before = self.coordinator_identity();
        source.close().await.expect("close");
        self.wait_for_coordinator_restart(&before).await;
    }

    /// The session identity of the apply coordinator, to read before a detach for `wait_for_coordinator_restart`.
    pub fn coordinator_identity(&self) -> String {
        self.coordinator(Instant::now() + PROGRESS_DEADLINE).0
    }

    /// Waits until the apply coordinator of this server is a session other than `before` and idle, so that the next
    /// attach does not meet the restart that follows a detach.
    pub async fn wait_for_coordinator_restart(&self, before: &str) {
        let deadline = Instant::now() + PROGRESS_DEADLINE;
        loop {
            let (identity, state) = self.coordinator(deadline);
            if !identity.is_empty() && identity != before && state == COORDINATOR_IDLE {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "Oracle did not restart the apply coordinator of {} within {PROGRESS_DEADLINE:?}, last seen {identity} {state}",
                self.name
            );
            tokio::time::sleep(COORDINATOR_INTERVAL).await;
        }
    }

    /// The session identity and the state of the apply coordinator of this server, both empty while it has none.
    fn coordinator(&self, deadline: Instant) -> (String, String) {
        let row = self.query_root_until(
            &format!(
                "SELECT sid || ',' || serial# || ' ' || state FROM v$xstream_apply_coordinator WHERE apply_name = '{}';\n",
                self.name
            ),
            deadline,
        );
        let (identity, state) = row.trim().split_once(' ').unwrap_or_default();
        (identity.to_owned(), state.to_owned())
    }

    /// Waits until Oracle's processed low position for this server covers `position`, the commit position that a saved
    /// state holds. The acknowledgement reaches Oracle after the checkpoint is saved, so a test that depends on the low
    /// position must wait for it.
    pub fn wait_until_processed(&self, position: &[u8]) {
        let position = hex::encode_upper(position);
        let query = format!(
            "SELECT COUNT(*) FROM dba_xstream_outbound_progress WHERE server_name = '{}' AND processed_low_position >= HEXTORAW('{position}');\n",
            self.name
        );
        let deadline = Instant::now() + PROGRESS_DEADLINE;
        while self.query_root_until(&query, deadline).trim() != "1" {
            assert!(
                Instant::now() < deadline,
                "Oracle did not reach the saved commit position {position} within {PROGRESS_DEADLINE:?}"
            );
            std::thread::sleep(PROGRESS_INTERVAL);
        }
    }

    /// The name that Oracle puts into the changes of `pdb` as their source database. It carries the database domain
    /// when one is set, so it can differ from the PDB name.
    pub fn global_name(&self, pdb: &str) -> String {
        self.query_root(&format!(
            "ALTER SESSION SET CONTAINER = {pdb};\nSELECT global_name FROM global_name;\n"
        ))
        .trim()
        .to_owned()
    }

    /// Like `sql`, in another PDB. Use it for a PDB that `add_pdb` added.
    pub fn sql_in(&self, pdb: &str, script: &str) {
        self.query_root(&format!("ALTER SESSION SET CONTAINER = {pdb};\n{script}"));
    }

    /// The connector configuration for this fixture's outbound server. `tables` limits the captured tables.
    pub fn config(
        &self,
        max_batch_events: Option<usize>,
        tables: Option<&[&str]>,
    ) -> OracleSourceConfig {
        let (username, password) = self.login_user();
        let mut value = json!({
            "connect_string": self.env.connect_string,
            "username": username,
            "password": password,
            "outbound_server": self.name,
            "oci_library_path": self.env.library,
            "poll_interval": POLL_INTERVAL,
            "poll_budget": POLL_BUDGET,
        });
        if let Some(max_batch_events) = max_batch_events {
            value["max_batch_events"] = Value::from(max_batch_events);
        }
        if let Some(tables) = tables {
            value["tables"] = json!(tables);
        }
        serde_json::from_value(value).expect("valid source configuration")
    }

    /// The connection settings of the plugin as `(field, value)` pairs, for a runtime that reads them from the
    /// environment. `tables` limits the captured tables.
    pub fn plugin_settings(&self, tables: &[&str]) -> Vec<(&'static str, String)> {
        let (username, password) = self.login_user();
        vec![
            ("CONNECT_STRING", self.env.connect_string.clone()),
            ("USERNAME", username.to_owned()),
            ("PASSWORD", password.to_owned()),
            ("OUTBOUND_SERVER", self.name.clone()),
            ("OCI_LIBRARY_PATH", self.env.library.clone()),
            ("TABLES", format!("[{}]", tables.join(","))),
        ]
    }

    /// Makes the outbound server read the same schema in a second PDB, with the same tables. This is the DBA step that
    /// the README gives for one connector over several PDBs.
    pub fn add_pdb(&mut self, pdb: &str, tables: &[(&str, &str)]) {
        self.create_schema(pdb, tables);
        let rules = format!(
            "DECLARE\n  capture VARCHAR2(128);\n  queue VARCHAR2(128);\nBEGIN\n  SELECT capture_name, queue_name INTO capture, queue FROM dba_xstream_outbound WHERE server_name = '{name}';\n  DBMS_XSTREAM_ADM.ADD_SCHEMA_RULES(schema_name => '{name}', streams_type => 'capture', streams_name => capture, queue_name => queue, include_dml => TRUE, include_ddl => TRUE, source_database => '{pdb}', source_container_name => '{pdb}');\n  DBMS_XSTREAM_ADM.ADD_SCHEMA_RULES(schema_name => '{name}', streams_type => 'apply', streams_name => '{name}', queue_name => queue, include_dml => TRUE, include_ddl => TRUE, source_database => '{pdb}');\nEND;\n/\n",
            name = self.name
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &rules) {
            panic!(
                "cannot add {pdb} to the outbound server {}: {error}",
                self.name
            );
        }
    }

    /// Creates the schema and its tables. `CREATE USER` fails on a name that exists, and the fixture remembers the PDB
    /// only after it succeeded, so `Drop` never removes a user that this fixture did not create.
    fn create_schema(&mut self, pdb: &str, tables: &[(&str, &str)]) {
        self.sql_in(pdb, &format!("{};\n", self.create_user_statement()));
        self.schema_pdbs.push(pdb.to_owned());
        self.sql_in(pdb, &self.create_tables_sql(tables));
    }

    fn create_user_statement(&self) -> String {
        format!(
            "CREATE USER {schema} IDENTIFIED BY \"{SCHEMA_PASSWORD}\" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users",
            schema = self.name
        )
    }

    fn create_tables_sql(&self, tables: &[(&str, &str)]) -> String {
        tables
            .iter()
            .map(|(table, columns)| {
                format!(
                    "CREATE TABLE {schema}.{table} {columns};\nALTER TABLE {schema}.{table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;\n",
                    schema = self.name
                )
            })
            .collect::<Vec<_>>()
            .concat()
    }

    /// The login of the `XStream` administrator in the `sqlplus` session. The password is quoted, because SQL*Plus reads
    /// an unquoted `@` in it as the start of the connect string.
    fn login(&self) -> String {
        format!(
            "{}/\"{}\"@{}",
            self.env.user, self.env.password, self.env.sqlplus_connect_string
        )
    }

    /// Creates the server. Server names are shared by all PDBs, so a run in another PDB can hold the same name, and
    /// `CREATE_OUTBOUND` then fails. The flag is set only after the call succeeded, so `Drop` never removes the server
    /// of another run. A call that fails after it made the server leaves it for the teardown script.
    fn create_outbound_server(&mut self, lcrid_version: Option<u8>) {
        let version = lcrid_version.map_or(String::new(), |version| {
            format!(", lcrid_version => {version}")
        });
        let script = format!(
            "BEGIN\n  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => '{name}', source_database => '{pdb}', schema_names => '{name}', include_ddl => TRUE{version});\nEND;\n/\n",
            name = self.name,
            pdb = self.env.pdb
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &script) {
            panic!("cannot create the outbound server {}: {error}", self.name);
        }
        self.server_created = true;
    }

    /// The login of the connector: the connect user when `start_as_connect_user` made one, otherwise the administrator.
    fn login_user(&self) -> (&str, &str) {
        self.connect_user.as_deref().map_or(
            (self.env.user.as_str(), self.env.password.as_str()),
            |user| (user, SCHEMA_PASSWORD),
        )
    }

    /// Creates the common user with the grants of the README section on a login user other than the administrator,
    /// in the CDB root. The fixture remembers the user only after `CREATE USER` succeeded, like the schema.
    fn create_connect_user(&mut self) -> String {
        let user = format!("{COMMON_USER_PREFIX}{}", self.name);
        self.query_root(&format!(
            "CREATE USER {user} IDENTIFIED BY \"{SCHEMA_PASSWORD}\" CONTAINER = ALL;\n"
        ));
        self.connect_user = Some(user.clone());
        let mut script = format!("GRANT CREATE SESSION TO {user} CONTAINER = ALL;\n");
        for view in CONNECT_USER_VIEWS {
            writeln!(
                script,
                "GRANT SELECT ON sys.{view} TO {user} CONTAINER = ALL;"
            )
            .expect("writing to a String cannot fail");
        }
        writeln!(
            script,
            "ALTER USER {user} SET CONTAINER_DATA = ALL CONTAINER = CURRENT;"
        )
        .expect("writing to a String cannot fail");
        self.query_root(&script);
        user
    }

    /// Makes `user` the connect user of the outbound server, as the administrator, and grants it `EXECUTE` on the rule
    /// sets, which Oracle requires of a connect user. `CREATE_OUTBOUND` with `connect_user` fails with `ORA-01722` on
    /// 19.3 (measured), and `ALTER_OUTBOUND` sets the same attribute.
    fn set_connect_user(&self, user: &str) {
        let script = format!(
            "BEGIN\n  DBMS_XSTREAM_ADM.ALTER_OUTBOUND(server_name => '{name}', connect_user => '{user}');\n  FOR r IN (SELECT rule_set_owner AS owner, rule_set_name AS name FROM dba_apply WHERE apply_name = '{name}' AND rule_set_name IS NOT NULL UNION SELECT negative_rule_set_owner, negative_rule_set_name FROM dba_apply WHERE apply_name = '{name}' AND negative_rule_set_name IS NOT NULL) LOOP\n    DBMS_RULE_ADM.GRANT_OBJECT_PRIVILEGE(privilege => DBMS_RULE_ADM.EXECUTE_ON_RULE_SET, object_name => r.owner || '.' || r.name, grantee => '{user}');\n  END LOOP;\nEND;\n/\n",
            name = self.name
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &script) {
            panic!("cannot set the connect user of {}: {error}", self.name);
        }
    }

    /// Lists the test objects of an earlier run, and deletes nothing. A run that died leaves its schema and its outbound
    /// server, which hold capture and apply processes. Deleting them by name could hit the objects of someone else, so
    /// the suite stops and prints one teardown command for each object, which a person runs on an idle database,
    /// servers first because a server holds its schema. `own` names objects
    /// that exist because of this fixture and are not counted. `start` passes `None`, because the fixture has created
    /// nothing yet, so even an object with the name it is about to take is a leftover.
    pub fn find_leftovers(&self, own: Option<&str>) -> Result<(), String> {
        let own = own.unwrap_or(NO_OWN_OBJECT);
        let script = format!(
            "SELECT line FROM (SELECT 1 AS kind, 'server ' || server_name AS line FROM dba_xstream_outbound WHERE REGEXP_LIKE(server_name, '{NAME_PATTERN}') AND server_name <> '{own}' UNION ALL SELECT 2 AS kind, 'user ' || username AS line FROM cdb_users WHERE con_id = 1 AND REGEXP_LIKE(username, '{COMMON_USER_PATTERN}') AND username <> '{COMMON_USER_PREFIX}{own}' UNION ALL SELECT 3 AS kind, 'schema ' || u.username || ' ' || p.pdb_name AS line FROM cdb_users u JOIN cdb_pdbs p ON p.con_id = u.con_id WHERE REGEXP_LIKE(u.username, '{NAME_PATTERN}') AND u.username <> '{own}') ORDER BY kind, line;\n"
        );
        let output = self
            .env
            .sqlplus
            .run(&self.env.dba_login, &script)
            .map_err(|error| format!("cannot look for the objects of an earlier run: {error}"))?;
        let commands: Vec<String> = output
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|object| format!("{TEARDOWN_COMMAND} {object}"))
            .collect();
        if commands.is_empty() {
            return Ok(());
        }
        Err(format!(
            "Test objects of an earlier run exist ({}). On an idle database, run these commands in the directory of the crate, then run the suite again:\n{}",
            commands.len(),
            commands.join("\n")
        ))
    }

    fn teardown_commands(&self) -> String {
        let server = self
            .server_created
            .then(|| format!("{TEARDOWN_COMMAND} server {}", self.name));
        let user = self
            .connect_user
            .as_ref()
            .map(|user| format!("{TEARDOWN_COMMAND} user {user}"));
        let schemas = self
            .schema_pdbs
            .iter()
            .map(|pdb| format!("{TEARDOWN_COMMAND} schema {} {pdb}", self.name));
        server
            .into_iter()
            .chain(user)
            .chain(schemas)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Restores the `CONTAINER_DATA` attribute of the login user for `CDB_TAB_COLUMNS`.
pub struct ColumnsViewGuard<'fixture> {
    fixture: &'fixture OracleFixture,
}

impl Drop for ColumnsViewGuard<'_> {
    fn drop(&mut self) {
        let env = &self.fixture.env;
        let script = format!(
            "ALTER USER {} SET CONTAINER_DATA = DEFAULT FOR {COLUMNS_VIEW} CONTAINER = CURRENT;\n",
            env.user
        );
        if let Err(error) = env.sqlplus.run(&env.dba_login, &script) {
            let message = format!(
                "restoring CONTAINER_DATA failed, run as SYSDBA in the CDB root:\n{script}{error}"
            );
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}

impl Drop for OracleFixture {
    fn drop(&mut self) {
        if self.schema_pdbs.is_empty() && !self.server_created && self.connect_user.is_none() {
            return;
        }
        let mut script = String::new();
        if self.server_created {
            script.push_str(&drop_server_script(&self.name));
        }
        if let Some(user) = &self.connect_user {
            writeln!(script, "DROP USER {user} CASCADE;").expect("writing to a String cannot fail");
        }
        for pdb in &self.schema_pdbs {
            write!(
                script,
                "ALTER SESSION SET CONTAINER = {pdb};\nDROP USER {name} CASCADE;\n",
                name = self.name
            )
            .expect("writing to a String cannot fail");
        }
        let result = self.env.sqlplus.run(&self.env.dba_login, &script);
        if let Err(error) = result {
            let message = format!(
                "cleanup of {} failed, remove it with:\n{}\n{error}",
                self.name,
                self.teardown_commands()
            );
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}

fn drop_server_script(name: &str) -> String {
    format!(
        "DECLARE\n  found NUMBER;\nBEGIN\n  SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = '{name}';\n  IF found > 0 THEN\n    DBMS_XSTREAM_ADM.DROP_OUTBOUND(server_name => '{name}');\n  END IF;\nEND;\n/\n"
    )
}
