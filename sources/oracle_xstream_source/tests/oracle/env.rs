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

use crate::sqlplus::Sqlplus;

const CONNECT: &str = "ORACLE_XSTREAM_CONNECT";
const USER: &str = "ORACLE_XSTREAM_USER";
const PASSWORD: &str = "ORACLE_XSTREAM_PASSWORD";
const LIBRARY: &str = "ORACLE_XSTREAM_LIBRARY";
const PDB: &str = "ORACLE_XSTREAM_PDB";
const SECOND_PDB: &str = "ORACLE_XSTREAM_PDB2";
const SQLPLUS: &str = "ORACLE_XSTREAM_SQLPLUS";
const ADMIN_CONNECT: &str = "ORACLE_XSTREAM_ADMIN_CONNECT";
const DEFAULT_ADMIN_CONNECT: &str = "/ as sysdba";
const SQLPLUS_CONNECT: &str = "ORACLE_XSTREAM_SQLPLUS_CONNECT";

/// The settings of the tests. `CONNECT`, `USER` and `PASSWORD` name the XStream administrator and the Easy Connect
/// string of the CDB root, as in the connector configuration. `SQLPLUS` starts `sqlplus` for the DBA session that
/// creates schemas and runs the SQL of the tests, and `ADMIN_CONNECT` is that session's login. `SQLPLUS_CONNECT` is the
/// connect string that `sqlplus` itself uses for the XStream administrator. It differs from `CONNECT` when `sqlplus`
/// runs inside the database container, where the listener port is not the published one.
#[derive(Clone)]
pub struct OracleEnv {
    pub sqlplus: Sqlplus,
    pub admin_connect: String,
    pub pdb: String,
    pub connect_string: String,
    pub sqlplus_connect_string: String,
    pub user: String,
    pub password: String,
    pub library: String,
    pub second_pdb: Option<String>,
}

impl OracleEnv {
    /// Returns `None` and prints the missing setting, so a run without Oracle skips and does not fail.
    pub fn require() -> Option<Self> {
        match Self::read() {
            Ok(env) => Some(env),
            Err(name) => {
                eprintln!("skipped: set {name} to run the Oracle tests, see the README");
                None
            }
        }
    }

    /// The settings for a test of two PDBs: one for the PDB of `ORACLE_XSTREAM_PDB` and one for `ORACLE_XSTREAM_PDB2`.
    pub fn require_two_pdbs() -> Option<(Self, Self)> {
        let first = Self::require()?;
        let Some(second_pdb) = first.second_pdb.clone() else {
            eprintln!("skipped: set {SECOND_PDB} to run the tests of two PDBs, see the README");
            return None;
        };
        let mut second = first.clone();
        second.pdb = second_pdb;
        Some((first, second))
    }

    fn read() -> Result<Self, &'static str> {
        let setting = |name: &'static str| std::env::var(name).map_err(|_| name);
        let connect_string = setting(CONNECT)?;
        Ok(Self {
            sqlplus: Sqlplus::new(&setting(SQLPLUS)?).ok_or(SQLPLUS)?,
            admin_connect: std::env::var(ADMIN_CONNECT)
                .unwrap_or_else(|_| DEFAULT_ADMIN_CONNECT.to_owned()),
            pdb: setting(PDB)?,
            sqlplus_connect_string: std::env::var(SQLPLUS_CONNECT)
                .unwrap_or_else(|_| connect_string.clone()),
            connect_string,
            user: setting(USER)?,
            password: setting(PASSWORD)?,
            library: setting(LIBRARY)?,
            second_pdb: std::env::var(SECOND_PDB).ok(),
        })
    }
}
