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
//! A fixture removes only what it created itself. Each creation is recorded in the table `IGGYT_OWNED` of the `XStream`
//! administrator, and the removal of leftovers from a dead run reads only that table, so an object that the harness did
//! not create is never dropped.

use std::fmt::Write;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use iggy_connector_oracle_xstream_source::OracleSourceConfig;
use serde_json::{Value, json};

use crate::env::OracleEnv;

/// Prefix of every schema and outbound server of the tests.
const NAME_PREFIX: &str = "IGGYT";
/// The table of the `XStream` administrator that lists every schema and outbound server that a fixture created.
const REGISTRY: &str = "IGGYT_OWNED";
const SCHEMA_KIND: &str = "SCHEMA";
const SERVER_KIND: &str = "SERVER";
/// A recorded object older than this belongs to a dead run. The workflow limits the suite to 150 minutes, so a run that
/// is still active is younger. The registry holds the creation time in seconds since the epoch, in UTC, from the clock
/// of the database, and the cutoff comes from the same clock.
const STALE_AFTER_SECONDS: u64 = 6 * 60 * 60;
const DATABASE_EPOCH_SECONDS: &str =
    "ROUND((CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE) - DATE '1970-01-01') * 86400)";
const RUN_ID_MASK: u128 = 0x00FF_FFFF;
const POLL_INTERVAL: &str = "50ms";
const POLL_BUDGET: &str = "1s";
const SCHEMA_PASSWORD: &str = "Iggy_test_1";
const SCRIPT_PREVIEW_CHARS: usize = 300;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
const PROGRESS_DEADLINE: Duration = Duration::from_secs(120);

static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);
static RUN_ID: OnceLock<String> = OnceLock::new();
static LEFTOVERS: OnceLock<Result<(), String>> = OnceLock::new();

pub struct OracleFixture {
    env: OracleEnv,
    name: String,
    /// The PDBs in which this fixture created the schema, and whether it created the outbound server. `Drop` removes
    /// only these, so a failed `CREATE USER` on a name that exists never drops the existing user.
    schema_pdbs: Vec<String>,
    server_created: bool,
}

impl OracleFixture {
    /// Creates the schema, the tables and the outbound server. `tables` holds the table name and its column list,
    /// for example `("ORDERS", "(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(20))")`. Every table gets full supplemental
    /// logging, so updates carry their before image.
    pub fn start(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let run = RUN_ID.get_or_init(run_id);
        let name = format!(
            "{NAME_PREFIX}_{run}_{}",
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        );
        let mut fixture = Self {
            env,
            name,
            schema_pdbs: Vec::new(),
            server_created: false,
        };
        if let Err(error) = LEFTOVERS.get_or_init(|| fixture.drop_leftovers()) {
            panic!("{error}");
        }
        let pdb = fixture.env.pdb.clone();
        fixture.create_schema(&pdb, tables);
        fixture.create_outbound_server();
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

    /// Runs the script in a DBA session of the CDB root, for statements that act on sessions of every container.
    pub fn sql_root(&self, script: &str) {
        self.query_root(script);
    }

    /// Like `sql_root`, and returns what the script printed.
    pub fn query_root(&self, script: &str) -> String {
        match self.env.sqlplus.run(&self.env.admin_connect, script) {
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
            .run_until(&self.env.admin_connect, script, deadline)
        {
            Ok(output) => output,
            Err(error) => panic!("SQL failed for {}: {error}", self.name),
        }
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
        self.sql_root(&format!("ALTER SESSION SET CONTAINER = {pdb};\n{script}"));
    }

    /// The connector configuration for this fixture's outbound server. `tables` limits the captured tables.
    pub fn config(
        &self,
        max_batch_events: Option<usize>,
        tables: Option<&[&str]>,
    ) -> OracleSourceConfig {
        let mut value = json!({
            "connect_string": self.env.connect_string,
            "username": self.env.user,
            "password": self.env.password,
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
        vec![
            ("CONNECT_STRING", self.env.connect_string.clone()),
            ("USERNAME", self.env.user.clone()),
            ("PASSWORD", self.env.password.clone()),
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

    /// Records the schema as owned and creates it in one PL/SQL block, then creates the tables. The block checks that the
    /// name is free before it records anything, so a name that exists fails first and `Drop` never removes a user that
    /// this fixture did not create. The record comes before `CREATE USER`, so a session that dies in between leaves a
    /// row with no user, which cleanup skips because it looks for the user first, and never a user without a row. A
    /// block can switch into a PDB once and not back, so the root registry is written before the switch.
    fn create_schema(&mut self, pdb: &str, tables: &[(&str, &str)]) {
        let script = format!(
            "DECLARE\n  found NUMBER;\nBEGIN\n  SELECT COUNT(*) INTO found FROM cdb_users u JOIN cdb_pdbs p ON p.con_id = u.con_id WHERE u.username = '{name}' AND p.pdb_name = '{pdb}';\n  IF found > 0 THEN\n    RAISE_APPLICATION_ERROR(-20010, 'user {name} already exists in {pdb}');\n  END IF;\n{record}  EXECUTE IMMEDIATE 'ALTER SESSION SET CONTAINER = {pdb}';\n  EXECUTE IMMEDIATE '{create_user}';\nEND;\n/\n",
            name = self.name,
            record = self.record_sql(SCHEMA_KIND, pdb),
            create_user = self.create_user_statement()
        );
        if let Err(error) = self.env.sqlplus.run(&self.env.admin_connect, &script) {
            self.forget_failed(SCHEMA_KIND, pdb);
            panic!("cannot create the schema {} in {pdb}: {error}", self.name);
        }
        self.schema_pdbs.push(pdb.to_owned());
        self.sql_in(pdb, &self.create_tables_sql(tables));
    }

    fn record_sql(&self, kind: &str, pdb: &str) -> String {
        format!(
            "INSERT INTO {}.{REGISTRY} (kind, name, pdb) VALUES ('{kind}', '{}', '{pdb}');\nCOMMIT;\n",
            self.env.user, self.name
        )
    }

    /// Removes the record of an object whose creation failed. Without this, the record of a name that another session
    /// won would let a later cleanup drop that session's object. Only a record of this fixture can match, because its
    /// name is unique.
    fn forget_failed(&self, kind: &str, pdb: &str) {
        let script = format!("{}COMMIT;\n", self.forget_sql(kind, pdb));
        if let Err(error) = self.env.sqlplus.run(&self.login(), &script) {
            eprintln!(
                "cannot remove the record of {} after its creation failed, a later cleanup may drop an object of \
                 another session with this name:\n{error}",
                self.name
            );
        }
    }

    fn forget_sql(&self, kind: &str, pdb: &str) -> String {
        format!(
            "DELETE FROM {REGISTRY} WHERE kind = '{kind}' AND name = '{}' AND pdb = '{pdb}';\n",
            self.name
        )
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

    /// Records the server as owned and creates it in one PL/SQL block, with the name checked first, for the same reasons
    /// as `create_schema`.
    fn create_outbound_server(&mut self) {
        let script = format!(
            "DECLARE\n  found NUMBER;\nBEGIN\n  SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = '{name}';\n  IF found > 0 THEN\n    RAISE_APPLICATION_ERROR(-20011, 'outbound server {name} already exists');\n  END IF;\n{record}  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => '{name}', source_database => '{pdb}', schema_names => '{name}', include_ddl => TRUE);\nEND;\n/\n",
            name = self.name,
            pdb = self.env.pdb,
            record = self.record_sql(SERVER_KIND, &self.env.pdb)
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &script) {
            self.forget_failed(SERVER_KIND, &self.env.pdb);
            panic!("cannot create the outbound server {}: {error}", self.name);
        }
        self.server_created = true;
    }

    /// Removes the servers and schemas that a dead run recorded and did not remove, for example because its process was
    /// killed. Only recorded objects older than `STALE_AFTER_SECONDS` are touched, so another run that is active stays.
    /// It stops at the first error, so a server that cannot be dropped keeps its schema, and the next run tries again.
    /// A PL/SQL block can switch the session into one PDB, and a second switch fails with ORA-01031. So each PDB gets a
    /// block, and a plain statement returns to the root before the registry is read again.
    fn drop_leftovers(&self) -> Result<(), String> {
        let registry = format!("{}.{REGISTRY}", self.env.user);
        let cutoff = self
            .env
            .sqlplus
            .run(
                &self.env.admin_connect,
                &format!("SELECT {DATABASE_EPOCH_SECONDS} - {STALE_AFTER_SECONDS} FROM dual;\n"),
            )?
            .trim()
            .parse::<u64>()
            .map_err(|error| format!("cannot read the cutoff from the database clock: {error}"))?;
        let stale = format!("created_at < {cutoff}");
        let create_registry = format!(
            "BEGIN\n  EXECUTE IMMEDIATE 'CREATE TABLE {REGISTRY} (kind VARCHAR2(6) NOT NULL, name VARCHAR2(128) NOT NULL, pdb VARCHAR2(128) NOT NULL, created_at NUMBER DEFAULT ROUND((CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE) - DATE ''1970-01-01'') * 86400) NOT NULL, PRIMARY KEY (kind, name, pdb))';\nEXCEPTION\n  WHEN OTHERS THEN\n    IF SQLCODE != -955 THEN\n      RAISE;\n    END IF;\nEND;\n/\n"
        );
        let mut drop_stale = format!(
            "DECLARE\n  names SYS.ODCIVARCHAR2LIST;\n  found NUMBER;\nBEGIN\n  SELECT name BULK COLLECT INTO names FROM {registry} WHERE kind = '{SERVER_KIND}' AND {stale};\n  FOR i IN 1 .. names.COUNT LOOP\n    SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = names(i);\n    IF found > 0 THEN\n      DBMS_XSTREAM_ADM.DROP_OUTBOUND(names(i));\n    END IF;\n    DELETE FROM {registry} WHERE kind = '{SERVER_KIND}' AND name = names(i);\n  END LOOP;\n  COMMIT;\nEND;\n/\n"
        );
        for pdb in std::iter::once(&self.env.pdb).chain(&self.env.second_pdb) {
            write!(
                drop_stale,
                "DECLARE\n  names SYS.ODCIVARCHAR2LIST;\n  found NUMBER;\nBEGIN\n  SELECT name BULK COLLECT INTO names FROM {registry} WHERE kind = '{SCHEMA_KIND}' AND pdb = '{pdb}' AND {stale};\n  IF names.COUNT > 0 THEN\n    EXECUTE IMMEDIATE 'ALTER SESSION SET CONTAINER = {pdb}';\n    FOR i IN 1 .. names.COUNT LOOP\n      SELECT COUNT(*) INTO found FROM dba_users WHERE username = names(i);\n      IF found > 0 THEN\n        EXECUTE IMMEDIATE 'DROP USER ' || names(i) || ' CASCADE';\n      END IF;\n    END LOOP;\n  END IF;\nEND;\n/\nALTER SESSION SET CONTAINER = CDB$ROOT;\nDELETE FROM {registry} WHERE kind = '{SCHEMA_KIND}' AND pdb = '{pdb}' AND {stale};\nCOMMIT;\n"
            )
            .expect("writing to a String cannot fail");
        }
        self.env
            .sqlplus
            .run(&self.login(), &create_registry)
            .and_then(|_| self.env.sqlplus.run(&self.env.admin_connect, &drop_stale))
            .map(drop)
            .map_err(|error| {
                format!("cannot remove what an earlier run left, the next run retries it:\n{error}")
            })
    }
}

impl Drop for OracleFixture {
    fn drop(&mut self) {
        if self.schema_pdbs.is_empty() && !self.server_created {
            return;
        }
        let mut script = String::new();
        if self.server_created {
            write!(
                script,
                "DECLARE\n  found NUMBER;\nBEGIN\n  SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = '{name}';\n  IF found > 0 THEN\n    DBMS_XSTREAM_ADM.DROP_OUTBOUND(server_name => '{name}');\n  END IF;\nEND;\n/\n",
                name = self.name
            )
            .expect("writing to a String cannot fail");
        }
        for pdb in &self.schema_pdbs {
            write!(
                script,
                "ALTER SESSION SET CONTAINER = {pdb};\nDROP USER {name} CASCADE;\n",
                name = self.name
            )
            .expect("writing to a String cannot fail");
        }
        let mut forget: String = self
            .schema_pdbs
            .iter()
            .map(|pdb| self.forget_sql(SCHEMA_KIND, pdb))
            .collect();
        if self.server_created {
            forget.push_str(&self.forget_sql(SERVER_KIND, &self.env.pdb));
        }
        forget.push_str("COMMIT;\n");
        let result = self
            .env
            .sqlplus
            .run(&self.env.admin_connect, &script)
            .and_then(|_| self.env.sqlplus.run(&self.login(), &forget));
        if let Err(error) = result {
            let message = format!(
                "cleanup of {} failed, the next run retries it:\n{error}",
                self.name
            );
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}

fn run_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    format!(
        "{:06X}",
        (nanos ^ u128::from(std::process::id())) & RUN_ID_MASK
    )
}
