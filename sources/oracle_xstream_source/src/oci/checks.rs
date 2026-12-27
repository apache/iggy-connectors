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

//! Checks that run at `open`, on the login that the `XStream` attach uses, before the attach. A retry of the attach
//! runs them again.

use std::collections::HashSet;

use super::connection::Connection;
use tracing::warn;

use super::statement::{Select, Statement};
use crate::config::SCHEMA_WILDCARD;
use crate::stream::{SetupError, StreamError, oracle_upper};

/// Bounds the log line of a schema with many undecoded columns or unsupported tables.
const MAX_LISTED_ITEMS: usize = 20;
const OUTBOUND_VIEW: &str = "DBA_XSTREAM_OUTBOUND";
const STATUS_ABORTED: &str = "ABORTED";
const OUTBOUND_SERVER: Select = Select::new(
    c"SELECT status, source_database, connect_user, SYS_CONTEXT('USERENV', 'SESSION_USER') \
     FROM dba_xstream_outbound WHERE UPPER(server_name) = UPPER(:1)",
    4,
);

const SUPPORT_VIEW: &str = "CDB_XSTREAM_OUT_SUPPORT_MODE and CDB_PDBS";
const COLUMNS_VIEW: &str = "CDB_TAB_COLUMNS, CDB_XSTREAM_OUT_SUPPORT_MODE and CDB_PDBS";
const SUPPORT_MODE_FULL: &str = "FULL";
const TIMESTAMP_PREFIX: &str = "TIMESTAMP(";
const LOCAL_TIME_ZONE_SUFFIX: &str = "WITH LOCAL TIME ZONE";
/// Column types that `value::decode_scalar` and the datetime descriptors decode. `DATA_TYPE` carries the precision
/// of a timestamp, so timestamps are matched by prefix.
const DECODED_TYPES: [&str; 10] = [
    "NUMBER",
    "VARCHAR2",
    "NVARCHAR2",
    "CHAR",
    "NCHAR",
    "DATE",
    "RAW",
    "BINARY_FLOAT",
    "BINARY_DOUBLE",
    "FLOAT",
];
// The views are read from the CDB root, so they are filtered to the container of the captured database. A
// database without PDBs has no such container, and no rows then means that nothing is refused. Owner and name are
// compared in upper case, as `TableFilter` does, so that an entry also covers a quoted mixed-case name.
const SUPPORT_MODE: Select = Select::new(
    c"SELECT owner, object_name, support_mode FROM cdb_xstream_out_support_mode \
     WHERE con_id = (SELECT con_id FROM cdb_pdbs WHERE pdb_name = UPPER(:1)) \
     AND UPPER(owner) = :2 AND (:3 = '*' OR UPPER(object_name) = :4)",
    3,
);
// `CDB_TAB_COLUMNS` also lists the columns of views, so it is joined to the support view, which lists tables only, on
// the exact container, owner and name. A view that has the name of a table in other letters must not count as it.
const TABLE_COLUMNS: Select = Select::new(
    c"SELECT c.owner, c.table_name, c.column_name, c.data_type FROM cdb_tab_columns c \
     JOIN cdb_xstream_out_support_mode s \
     ON s.con_id = c.con_id AND s.owner = c.owner AND s.object_name = c.table_name \
     WHERE c.con_id = (SELECT con_id FROM cdb_pdbs WHERE pdb_name = UPPER(:1)) \
     AND UPPER(c.owner) = :2 AND (:3 = '*' OR UPPER(c.table_name) = :4) \
     ORDER BY c.owner, c.table_name, c.column_id",
    4,
);

/// What the check read about the outbound server.
struct OutboundRow {
    status: String,
    source_database: Option<String>,
    connect_user: Option<String>,
    login_user: String,
}

/// Refuses an outbound server that does not exist, is aborted, or belongs to another connect user. Returns the
/// database that the server captures from, which the connector expects in every LCR.
///
/// An `ATTACHED` server is not refused: after a killed runtime Oracle still shows the old client as attached until it
/// notices the dead connection, and the attach retry handles that.
pub(super) fn outbound_server(
    connection: &Connection,
    name: &str,
) -> Result<Option<String>, StreamError> {
    let mut rows = connection
        .query(OUTBOUND_SERVER, &[name])
        .map_err(|error| error.or_missing_privilege(OUTBOUND_VIEW))?;
    let row = rows
        .fetch()
        .map_err(|error| error.or_missing_privilege(OUTBOUND_VIEW))?
        .map(|columns| {
            let mut columns = columns.into_iter();
            let mut next = || columns.next().flatten();
            OutboundRow {
                status: next().unwrap_or_default(),
                source_database: next(),
                connect_user: next(),
                login_user: next().unwrap_or_default(),
            }
        });
    judge_outbound(name, row).map_err(StreamError::Setup)
}

/// Refuses a table that a `tables` entry names when its support mode is not `FULL` or when it has a column that the
/// connector cannot decode, so that the connector stops at `open` and not at the first row that carries such a column.
/// A table that only a wildcard entry matches is named in a warning instead, because the entry also covers tables
/// created later, which no check can see, and one unrelated table of a schema must not block the others. With
/// `refuse_named` false every table is named in a warning, because the saved position can lie before the change that
/// made the table unsupported, and the commits before that change must still be delivered. An entry that matches no
/// table passes, because the table may be created later. An empty database name skips the check, because Oracle reads
/// an empty bind as NULL and the filter would match nothing.
pub(super) fn tables(
    connection: &Connection,
    entries: &[String],
    source_database: &str,
    refuse_named: bool,
    connector: &str,
) -> Result<(), StreamError> {
    if source_database.is_empty() {
        if !entries.is_empty() {
            warn!(
                "the outbound server reports no source database and no state is saved, so the `tables` entries are not checked at open ({connector})"
            );
        }
        return Ok(());
    }
    let pdb = pdb_name(source_database);
    let mut undecoded = Findings::default();
    let mut unsupported = Findings::default();
    let mut seen = HashSet::new();
    for entry in entries
        .iter()
        .map(|entry| oracle_upper(entry))
        .filter(|entry| seen.insert(entry.clone()))
    {
        let Some((owner, table)) = entry.split_once('.') else {
            continue;
        };
        let binds = [pdb, owner, table, table];
        let warn_only = !refuse_named || table == SCHEMA_WILDCARD;
        let mut first_refused = None;
        let found = read_rows(
            connection
                .query(SUPPORT_MODE, &binds)
                .map_err(|error| error.or_missing_privilege(SUPPORT_VIEW))?,
            SUPPORT_VIEW,
            |row| {
                if let Some((listed, mode)) = unsupported_table(row) {
                    if warn_only {
                        unsupported.add(format!("{listed} ({mode})"));
                    } else if first_refused.is_none() {
                        first_refused = Some((listed, mode));
                    }
                }
            },
        )?;
        if found == 0 {
            warn!(
                "tables entry {entry} matches no table of PDB {pdb} at open, or {pdb} is no PDB of this CDB, so its columns are not checked ({connector})"
            );
        }
        if let Some((refused, mode)) = first_refused {
            return Err(StreamError::Setup(SetupError::UnsupportedTable {
                table: refused,
                mode,
            }));
        }
        let mut entry_undecoded = Findings::default();
        let columns = if warn_only {
            &mut undecoded
        } else {
            &mut entry_undecoded
        };
        let columns_read = read_rows(
            connection
                .query(TABLE_COLUMNS, &binds)
                .map_err(|error| error.or_missing_privilege(COLUMNS_VIEW))?,
            COLUMNS_VIEW,
            |row| {
                if let Some(column) = undecoded_column(row) {
                    columns.add(column);
                }
            },
        )?;
        if found > 0 && columns_read == 0 {
            if warn_only {
                warn!(
                    "tables entry {entry} matches {found} table(s) in CDB_XSTREAM_OUT_SUPPORT_MODE, but CDB_TAB_COLUMNS shows no column of them, so their column types are not checked ({connector})"
                );
            } else {
                return Err(StreamError::Setup(SetupError::HiddenColumns {
                    entry: entry.to_string(),
                }));
            }
        }
        if entry_undecoded.total > 0 {
            return Err(StreamError::Setup(SetupError::UnsupportedColumns {
                columns: entry_undecoded.list(),
            }));
        }
    }
    if unsupported.total > 0 {
        warn!("{} ({connector})", unsupported_warning(&unsupported));
    }
    if undecoded.total > 0 {
        warn!("{} ({connector})", undecoded_warning(&undecoded));
    }
    Ok(())
}

/// The outbound server can report a global name such as `ORCLPDB1.EXAMPLE.COM`, while `CDB_PDBS.PDB_NAME` holds the name
/// alone.
fn pdb_name(source_database: &str) -> &str {
    source_database
        .split_once('.')
        .map_or(source_database, |(name, _)| name)
}

/// Hands each row to `on_row` as it arrives and returns how many there were. A schema with many columns must not be
/// held in memory to name the first few of them.
fn read_rows(
    mut statement: Statement<'_>,
    view: &'static str,
    mut on_row: impl FnMut(&[Option<String>]),
) -> Result<usize, StreamError> {
    let mut count = 0;
    while let Some(row) = statement
        .fetch()
        .map_err(|error| error.or_missing_privilege(view))?
    {
        on_row(&row);
        count += 1;
    }
    Ok(count)
}

/// What a check found: the number of items and the first `MAX_LISTED_ITEMS` of them for the log.
#[derive(Default)]
struct Findings {
    total: usize,
    listed: Vec<String>,
}

impl Findings {
    fn add(&mut self, item: String) {
        self.total += 1;
        if self.listed.len() < MAX_LISTED_ITEMS {
            self.listed.push(item);
        }
    }

    fn list(&self) -> String {
        let listed = self.listed.join(", ");
        match self.total - self.listed.len() {
            0 => listed,
            more => format!("{listed} and {more} more"),
        }
    }
}

fn unsupported_table(row: &[Option<String>]) -> Option<(String, String)> {
    match row {
        [Some(owner), Some(name), Some(mode)] if mode != SUPPORT_MODE_FULL => {
            Some((format!("{owner}.{name}"), mode.clone()))
        }
        _ => None,
    }
}

fn unsupported_warning(tables: &Findings) -> String {
    format!(
        "UNSUPPORTED TABLES: {} table(s) of `tables` have a support mode other than FULL: {}. The connector starts \
         anyway, because a wildcard entry also covers tables created later, and a saved position can lie before the \
         change that made a table unsupported. Changes of a table with support mode NONE are not retrieved, and what \
         XStream sends for an ID KEY table was not tested. To stop this warning for a wildcard entry, list the other \
         tables by name.",
        tables.total,
        tables.list()
    )
}

fn undecoded_column(row: &[Option<String>]) -> Option<String> {
    match row {
        [Some(owner), Some(table), Some(column), Some(data_type)] if !is_decoded(data_type) => {
            Some(format!("{owner}.{table}.{column} ({data_type})"))
        }
        _ => None,
    }
}

/// A column that the connector cannot decode in a table that only a wildcard entry matches, or in any table when a
/// position is saved, does not stop `open`: a wildcard entry reads every table of a schema, and the outbound server
/// may capture only some of them. A captured row that carries such a column stops the connector at that row with an
/// error that names the column, so no change is lost.
fn undecoded_warning(columns: &Findings) -> String {
    format!(
        "UNSUPPORTED COLUMN TYPES: {} column(s) of tables of `tables` cannot be decoded and are NOT RETRIEVED: {}. The \
         connector starts anyway, because a wildcard entry also covers tables that the outbound server may not \
         capture, and a saved position can lie before the change that added the column. If a captured row of one of \
         them arrives, the connector delivers the commits before it and then stops with an error that names the \
         column. To avoid that, list the other tables by name, and keep that list non-empty, because an empty list forwards every \
         captured table.",
        columns.total,
        columns.list()
    )
}

fn is_decoded(data_type: &str) -> bool {
    DECODED_TYPES.contains(&data_type)
        || (data_type.starts_with(TIMESTAMP_PREFIX) && !data_type.ends_with(LOCAL_TIME_ZONE_SUFFIX))
}

fn judge_outbound(name: &str, row: Option<OutboundRow>) -> Result<Option<String>, SetupError> {
    let name = name.to_owned();
    let Some(row) = row else {
        return Err(SetupError::MissingServer { name });
    };
    if row.status == STATUS_ABORTED {
        return Err(SetupError::AbortedServer { name });
    }
    if let Some(connect_user) = row.connect_user
        && connect_user != row.login_user
    {
        return Err(SetupError::OtherConnectUser {
            name,
            user: row.login_user,
            connect_user,
        });
    }
    Ok(row.source_database)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(status: &str, connect_user: Option<&str>) -> OutboundRow {
        OutboundRow {
            status: status.to_owned(),
            source_database: Some("ORCLPDB1".to_owned()),
            connect_user: connect_user.map(str::to_owned),
            login_user: "C##XSTRMADMIN".to_owned(),
        }
    }

    fn texts(values: &[&str]) -> Vec<Option<String>> {
        values
            .iter()
            .map(|value| Some((*value).to_owned()))
            .collect()
    }

    #[test]
    fn given_support_modes_when_listing_should_name_every_table_that_is_not_full() {
        let rows = [
            texts(&["APP", "ORDERS", "FULL"]),
            texts(&["APP", "T", "NONE"]),
            texts(&["APP", "U", "ID KEY"]),
        ];
        assert_eq!(
            rows.iter()
                .filter_map(|row| unsupported_table(row))
                .collect::<Vec<_>>(),
            vec![
                ("APP.T".to_owned(), "NONE".to_owned()),
                ("APP.U".to_owned(), "ID KEY".to_owned())
            ]
        );
    }

    #[test]
    fn given_many_entries_when_warning_should_list_a_bounded_number() {
        let mut tables = Findings::default();
        let mut columns = Findings::default();
        for index in 0..MAX_LISTED_ITEMS + 5 {
            tables.add(format!("APP.T{index}"));
            columns.add(format!("APP.T.C{index} (BLOB)"));
        }
        let tables_warning = unsupported_warning(&tables);
        assert!(tables_warning.contains("APP.T0,"), "{tables_warning}");
        assert!(tables_warning.contains("and 5 more"), "{tables_warning}");
        assert!(
            !tables_warning.contains(&format!("APP.T{MAX_LISTED_ITEMS},")),
            "{tables_warning}"
        );

        let columns_warning = undecoded_warning(&columns);
        assert!(
            columns_warning.contains("NOT RETRIEVED"),
            "{columns_warning}"
        );
        assert!(
            columns_warning.contains("APP.T.C0 (BLOB)"),
            "{columns_warning}"
        );
        assert!(
            !columns_warning.contains(&format!("APP.T.C{MAX_LISTED_ITEMS} ")),
            "{columns_warning}"
        );
        assert!(columns_warning.contains("and 5 more"), "{columns_warning}");
        assert_eq!(columns.total, MAX_LISTED_ITEMS + 5);
    }

    #[test]
    fn given_decoded_types_when_judging_columns_should_pass() {
        let rows: Vec<_> = [
            "NUMBER",
            "VARCHAR2",
            "TIMESTAMP(6)",
            "TIMESTAMP(9) WITH TIME ZONE",
            "BINARY_DOUBLE",
            "RAW",
        ]
        .iter()
        .map(|data_type| texts(&["APP", "T", "C", data_type]))
        .collect();
        assert!(rows.iter().all(|row| undecoded_column(row).is_none()));
    }

    #[test]
    fn given_undecoded_type_when_listing_columns_should_name_table_column_and_type() {
        for data_type in [
            "CLOB",
            "BLOB",
            "LONG",
            "XMLTYPE",
            "ROWID",
            "UROWID",
            "INTERVAL DAY(3) TO SECOND(6)",
            "TIMESTAMP(6) WITH LOCAL TIME ZONE",
            "SDO_GEOMETRY",
        ] {
            assert_eq!(
                undecoded_column(&texts(&["APP", "T", "C", data_type])),
                Some(format!("APP.T.C ({data_type})")),
                "{data_type}"
            );
        }
    }

    #[test]
    fn given_global_name_with_a_domain_when_matching_a_pdb_should_use_the_name_alone() {
        assert_eq!(pdb_name("ORCLPDB1.EXAMPLE.COM"), "ORCLPDB1");
        assert_eq!(pdb_name("ORCLPDB1"), "ORCLPDB1");
    }

    #[test]
    fn given_an_outbound_row_that_cannot_work_when_judging_should_refuse_and_name_the_fix() {
        let missing = judge_outbound("IGGY", None).unwrap_err();
        assert!(matches!(missing, SetupError::MissingServer { .. }));
        assert!(missing.to_string().contains("CREATE_OUTBOUND"));

        assert!(matches!(
            judge_outbound("IGGY", Some(row(STATUS_ABORTED, None))),
            Err(SetupError::AbortedServer { .. })
        ));

        let other_user = judge_outbound("IGGY", Some(row("DETACHED", Some("OTHER")))).unwrap_err();
        let message = other_user.to_string();
        assert!(message.contains("C##XSTRMADMIN") && message.contains("OTHER"));
    }

    #[test]
    fn given_an_outbound_row_that_can_work_when_judging_should_return_the_database() {
        for status in ["ATTACHED", "DISABLED", "DETACHED"] {
            assert_eq!(
                judge_outbound("IGGY", Some(row(status, Some("C##XSTRMADMIN")))),
                Ok(Some("ORCLPDB1".to_owned())),
                "{status}"
            );
        }
        assert!(
            judge_outbound("IGGY", Some(row("DETACHED", None))).is_ok(),
            "no connect user restricts nothing"
        );
    }
}
