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

use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use iggy_connector_oracle_xstream_source::OracleSourceConfig;
use iggy_connector_sdk::ConnectorState;
use serde_json::{Value, json};

use crate::env::OracleEnv;

/// Prefix of every schema and outbound server of the tests.
const NAME_PREFIX: &str = "IGGYT";
/// The names that this harness makes: the prefix, the run id in six hex digits and a number. A run drops only names of
/// this shape from an earlier run, so a schema that has the prefix and belongs to someone else stays.
const OWN_NAME_PATTERN: &str = "^IGGYT_[0-9A-F]{6}_[0-9]+$";
const RUN_ID_MASK: u128 = 0x00FF_FFFF;
const POLL_INTERVAL: &str = "50ms";
const POLL_BUDGET: &str = "1s";
const SCHEMA_PASSWORD: &str = "Iggy_test_1";
const SCRIPT_PREVIEW_CHARS: usize = 300;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
const PROGRESS_DEADLINE: Duration = Duration::from_secs(120);
pub const STATE_CONNECTOR_NAME: &str = "Oracle source";
const STATE_ACKED_POSITION_FIELD: usize = 2;

static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);
static RUN_ID: OnceLock<String> = OnceLock::new();
static LEFTOVERS: OnceLock<Result<(), String>> = OnceLock::new();

pub struct OracleFixture {
    env: OracleEnv,
    run: String,
    name: String,
    extra_pdbs: Vec<String>,
}

impl OracleFixture {
    /// Creates the schema, the tables and the outbound server. `tables` holds the table name and its column list,
    /// for example `("ORDERS", "(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(20))")`. Every table gets full supplemental
    /// logging, so updates carry their before image.
    pub fn start(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let run = RUN_ID.get_or_init(run_id).clone();
        let name = format!(
            "{NAME_PREFIX}_{run}_{}",
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        );
        let fixture = Self {
            env,
            run,
            name,
            extra_pdbs: Vec::new(),
        };
        if let Err(error) = LEFTOVERS.get_or_init(|| fixture.drop_leftovers()) {
            panic!("{error}");
        }
        fixture.sql(&format!(
            "{}{}",
            fixture.create_user_sql(),
            fixture.create_tables_sql(tables)
        ));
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

    /// Waits until Oracle's processed low position for this server covers the position that `state` saved. The
    /// acknowledgement reaches Oracle after the checkpoint is saved, so a test that depends on the low position must
    /// wait for it.
    pub fn wait_until_processed(&self, state: &ConnectorState) {
        let saved: serde_json::Value = ConnectorState(state.0.clone())
            .deserialize(STATE_CONNECTOR_NAME, 0)
            .expect("a saved state of the Oracle source");
        let position: String = saved[STATE_ACKED_POSITION_FIELD]
            .as_array()
            .expect("an acknowledged batch must save the commit position")
            .iter()
            .map(|byte| format!("{:02X}", byte.as_u64().expect("position byte")))
            .collect();
        let query = format!(
            "SELECT COUNT(*) FROM dba_xstream_outbound_progress WHERE server_name = '{}' AND processed_low_position >= HEXTORAW('{position}');\n",
            self.name
        );
        let deadline = Instant::now() + PROGRESS_DEADLINE;
        while self.query_root(&query).trim() != "1" {
            assert!(
                Instant::now() < deadline,
                "Oracle did not reach the saved commit position {position} within {PROGRESS_DEADLINE:?}"
            );
            std::thread::sleep(PROGRESS_INTERVAL);
        }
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
        self.sql_in(pdb, &self.create_user_sql());
        self.extra_pdbs.push(pdb.to_owned());
        self.sql_in(pdb, &self.create_tables_sql(tables));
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

    fn create_user_sql(&self) -> String {
        format!(
            "CREATE USER {schema} IDENTIFIED BY \"{SCHEMA_PASSWORD}\" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;\n",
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
            .collect()
    }

    /// The login of the XStream administrator in the `sqlplus` session. The password is quoted, because SQL*Plus reads
    /// an unquoted `@` in it as the start of the connect string.
    fn login(&self) -> String {
        format!(
            "{}/\"{}\"@{}",
            self.env.user, self.env.password, self.env.sqlplus_connect_string
        )
    }

    fn create_outbound_server(&self) {
        let script = format!(
            "BEGIN\n  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => '{name}', source_database => '{pdb}', schema_names => '{name}', include_ddl => TRUE);\nEND;\n/\n",
            name = self.name,
            pdb = self.env.pdb
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &script) {
            panic!("cannot create the outbound server {}: {error}", self.name);
        }
    }

    /// Removes the servers and schemas that an earlier run made and did not clean up, for example because its process
    /// was killed. Only names of the shape that this harness makes are touched. It stops at the first error, so a
    /// server that cannot be dropped keeps its schema, and the next run tries again. One suite runs per database at a
    /// time.
    fn drop_leftovers(&self) -> Result<(), String> {
        let keep = format!("{NAME_PREFIX}\\_{}\\_%", self.run);
        let mut script = format!(
            "BEGIN\n  FOR old IN (SELECT server_name FROM dba_xstream_outbound WHERE REGEXP_LIKE(server_name, '{OWN_NAME_PATTERN}') AND server_name NOT LIKE '{keep}' ESCAPE '\\') LOOP\n    DBMS_XSTREAM_ADM.DROP_OUTBOUND(old.server_name);\n  END LOOP;\nEND;\n/\n",
        );
        for pdb in std::iter::once(&self.env.pdb).chain(&self.env.second_pdb) {
            script.push_str(&format!(
                "ALTER SESSION SET CONTAINER = {pdb};\nBEGIN\n  FOR old IN (SELECT username FROM dba_users WHERE REGEXP_LIKE(username, '{OWN_NAME_PATTERN}') AND username NOT LIKE '{keep}' ESCAPE '\\') LOOP\n    EXECUTE IMMEDIATE 'DROP USER ' || old.username || ' CASCADE';\n  END LOOP;\nEND;\n/\n"
            ));
        }
        self.env
            .sqlplus
            .run(&self.env.admin_connect, &script)
            .map(drop)
            .map_err(|error| {
                format!("cannot remove what an earlier run left, the next run retries it:\n{error}")
            })
    }
}

impl Drop for OracleFixture {
    fn drop(&mut self) {
        let mut script = format!(
            "DECLARE\n  found NUMBER;\nBEGIN\n  SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = '{name}';\n  IF found > 0 THEN\n    DBMS_XSTREAM_ADM.DROP_OUTBOUND(server_name => '{name}');\n  END IF;\nEND;\n/\n",
            name = self.name
        );
        for pdb in std::iter::once(&self.env.pdb).chain(&self.extra_pdbs) {
            script.push_str(&format!(
                "ALTER SESSION SET CONTAINER = {pdb};\nDROP USER {name} CASCADE;\n",
                name = self.name
            ));
        }
        if let Err(error) = self.env.sqlplus.run(&self.env.admin_connect, &script) {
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
