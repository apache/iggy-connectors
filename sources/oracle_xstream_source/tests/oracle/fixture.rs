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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use iggy_connector_oracle_xstream_source::OracleSourceConfig;
use serde_json::{Value, json};

use crate::env::OracleEnv;

/// Prefix of every schema and outbound server of the tests. A run drops those of a run that did not clean up.
const NAME_PREFIX: &str = "IGGYT";
const RUN_ID_MASK: u128 = 0x00FF_FFFF;
const POLL_INTERVAL: &str = "50ms";
const POLL_BUDGET: &str = "1s";

static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);

pub struct OracleFixture {
    env: OracleEnv,
    run: String,
    name: String,
}

impl OracleFixture {
    /// Creates the schema, the tables and the outbound server. `tables` holds the table name and its column list,
    /// for example `("ORDERS", "(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(20))")`. Every table gets full supplemental
    /// logging, so updates carry their before image.
    pub fn start(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let run = run_id();
        let name = format!(
            "{NAME_PREFIX}_{run}_{}",
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        );
        let fixture = Self { env, run, name };
        fixture.drop_leftovers();
        let mut script = format!(
            "CREATE USER {schema} IDENTIFIED BY \"Iggy_test_1\" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;\n",
            schema = fixture.name
        );
        for (table, columns) in tables {
            script.push_str(&format!(
                "CREATE TABLE {schema}.{table} {columns};\nALTER TABLE {schema}.{table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;\n",
                schema = fixture.name
            ));
        }
        fixture.sql(&script);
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
        let script = format!("ALTER SESSION SET CONTAINER = {};\n{script}", self.env.pdb);
        if let Err(error) = self.env.sqlplus.run(&self.env.admin_connect, &script) {
            panic!("SQL failed: {error}");
        }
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

    fn create_outbound_server(&self) {
        let script = format!(
            "BEGIN\n  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => '{name}', source_database => '{pdb}', schema_names => '{name}', include_ddl => TRUE);\nEND;\n/\n",
            name = self.name,
            pdb = self.env.pdb
        );
        let login = format!(
            "{}/{}@{}",
            self.env.user, self.env.password, self.env.connect_string
        );
        if let Err(error) = self.env.sqlplus.run(&login, &script) {
            panic!("cannot create the outbound server {}: {error}", self.name);
        }
    }

    /// Removes what an earlier run left behind because its process was killed. One suite runs per database at a time.
    fn drop_leftovers(&self) {
        let keep = format!("{NAME_PREFIX}\\_{}\\_%", self.run);
        let script = format!(
            "BEGIN\n  FOR old IN (SELECT server_name FROM dba_xstream_outbound WHERE server_name LIKE '{NAME_PREFIX}\\_%' ESCAPE '\\' AND server_name NOT LIKE '{keep}' ESCAPE '\\') LOOP\n    DBMS_XSTREAM_ADM.DROP_OUTBOUND(old.server_name);\n  END LOOP;\nEND;\n/\nALTER SESSION SET CONTAINER = {pdb};\nBEGIN\n  FOR old IN (SELECT username FROM dba_users WHERE username LIKE '{NAME_PREFIX}\\_%' ESCAPE '\\' AND username NOT LIKE '{keep}' ESCAPE '\\') LOOP\n    EXECUTE IMMEDIATE 'DROP USER ' || old.username || ' CASCADE';\n  END LOOP;\nEND;\n/\n",
            pdb = self.env.pdb
        );
        let output = self
            .env
            .sqlplus
            .run_lenient(&self.env.admin_connect, &script);
        if output.contains("ORA-") {
            eprintln!("cleanup of an earlier run reported:\n{output}");
        }
    }
}

impl Drop for OracleFixture {
    fn drop(&mut self) {
        let script = format!(
            "BEGIN DBMS_XSTREAM_ADM.DROP_OUTBOUND(server_name => '{name}'); END;\n/\nALTER SESSION SET CONTAINER = {pdb};\nDROP USER {name} CASCADE;\n",
            name = self.name,
            pdb = self.env.pdb
        );
        let output = self
            .env
            .sqlplus
            .run_lenient(&self.env.admin_connect, &script);
        if output.contains("ORA-") {
            eprintln!("cleanup of {} reported:\n{output}", self.name);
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
