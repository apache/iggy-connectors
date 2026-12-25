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

//! Checks that run once at `open`, on the login that the `XStream` attach uses, before the attach.

use super::connection::Connection;
use tracing::warn;

use super::statement::{Select, Statement};
use crate::stream::{SCHEMA_WILDCARD_SUFFIX, SetupError, StreamError};

/// Bounds the log line of a schema with many undecoded columns or unsupported tables.
const MAX_LISTED_COLUMNS: usize = 20;
const OUTBOUND_VIEW: &str = "DBA_XSTREAM_OUTBOUND";
const STATUS_ABORTED: &str = "ABORTED";
const OUTBOUND_SERVER: Select = Select::new(
    "SELECT status, source_database, connect_user, SYS_CONTEXT('USERENV', 'SESSION_USER') \
     FROM dba_xstream_outbound WHERE UPPER(server_name) = UPPER(:1)",
    4,
);

const SUPPORT_VIEW: &str = "CDB_XSTREAM_OUT_SUPPORT_MODE and CDB_PDBS";
const COLUMNS_VIEW: &str = "CDB_TAB_COLUMNS and CDB_PDBS";
const SUPPORT_MODE_FULL: &str = "FULL";
const TABLE_WILDCARD: &str = "*";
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
// database without PDBs has no such container, and no rows then means that nothing is refused.
const SUPPORT_MODE: Select = Select::new(
    "SELECT owner, object_name, support_mode FROM cdb_xstream_out_support_mode \
     WHERE con_id = (SELECT con_id FROM cdb_pdbs WHERE pdb_name = UPPER(:1)) \
     AND owner = :2 AND (:3 = '*' OR object_name = :4)",
    3,
);
const TABLE_COLUMNS: Select = Select::new(
    "SELECT owner, table_name, column_name, data_type FROM cdb_tab_columns \
     WHERE con_id = (SELECT con_id FROM cdb_pdbs WHERE pdb_name = UPPER(:1)) \
     AND owner = :2 AND (:3 = '*' OR table_name = :4) ORDER BY owner, table_name, column_id",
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
        .map(|mut columns| {
            let mut next = || columns.remove(0);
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
/// created later, which no check can see, and one unrelated table of a schema must not block the others. An entry that matches no table passes, because the table may be
/// created later. An empty database name skips the check, because Oracle reads an empty bind as NULL and the filter would
/// match nothing.
pub(super) fn tables(
    connection: &Connection,
    entries: &[String],
    source_database: &str,
) -> Result<(), StreamError> {
    if source_database.is_empty() {
        if !entries.is_empty() {
            warn!(
                "the outbound server reports no source database and no state is saved, so the `tables` entries are not checked at open"
            );
        }
        return Ok(());
    }
    let pdb = pdb_name(source_database);
    let mut undecoded = Vec::new();
    let mut unsupported = Vec::new();
    for entry in entries.iter().map(|entry| entry.to_uppercase()) {
        let Some((owner, table)) = split_entry(&entry) else {
            continue;
        };
        let binds = [pdb, owner, table, table];
        let mut modes = connection
            .query(SUPPORT_MODE, &binds)
            .map_err(|error| error.or_missing_privilege(SUPPORT_VIEW))?;
        let modes = read_rows(&mut modes, SUPPORT_VIEW)?;
        if modes.is_empty() {
            warn!(
                "tables entry {entry} matches no table of PDB {pdb} at open, or {pdb} is no PDB of this CDB, so its columns are not checked"
            );
        }
        let refused = unsupported_tables(&modes);
        let wildcard = table == TABLE_WILDCARD;
        if wildcard {
            unsupported.extend(
                refused
                    .into_iter()
                    .map(|(listed, mode)| format!("{listed} ({mode})")),
            );
        } else if let Some((unsupported_table, mode)) = refused.into_iter().next() {
            return Err(StreamError::Setup(SetupError::UnsupportedTable {
                table: unsupported_table,
                mode,
            }));
        }
        let mut columns = connection
            .query(TABLE_COLUMNS, &binds)
            .map_err(|error| error.or_missing_privilege(COLUMNS_VIEW))?;
        let columns = read_rows(&mut columns, COLUMNS_VIEW)?;
        let entry_undecoded = undecoded_columns(&columns);
        if wildcard {
            undecoded.extend(entry_undecoded);
        } else if !entry_undecoded.is_empty() {
            return Err(StreamError::Setup(SetupError::UnsupportedColumns {
                columns: bounded_list(&entry_undecoded),
            }));
        }
    }
    if !unsupported.is_empty() {
        warn!("{}", unsupported_warning(&unsupported));
    }
    if !undecoded.is_empty() {
        warn!("{}", undecoded_warning(&undecoded));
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

fn split_entry(entry: &str) -> Option<(&str, &str)> {
    entry.strip_suffix(SCHEMA_WILDCARD_SUFFIX).map_or_else(
        || entry.split_once('.'),
        |owner| Some((owner, TABLE_WILDCARD)),
    )
}

fn read_rows(
    statement: &mut Statement<'_>,
    view: &'static str,
) -> Result<Vec<Vec<Option<String>>>, StreamError> {
    let mut rows = Vec::new();
    while let Some(row) = statement
        .fetch()
        .map_err(|error| error.or_missing_privilege(view))?
    {
        rows.push(row);
    }
    Ok(rows)
}

fn unsupported_tables(rows: &[Vec<Option<String>>]) -> Vec<(String, String)> {
    rows.iter()
        .filter_map(|row| match row.as_slice() {
            [Some(owner), Some(name), Some(mode)] if mode != SUPPORT_MODE_FULL => {
                Some((format!("{owner}.{name}"), mode.clone()))
            }
            _ => None,
        })
        .collect()
}

fn unsupported_warning(tables: &[String]) -> String {
    format!(
        "UNSUPPORTED TABLES: {} table(s) that a wildcard entry of `tables` matches have a support mode other than \
         FULL: {}. The connector starts anyway, because the entry also covers tables created later. Changes of a table \
         with support mode NONE are not retrieved, and what XStream sends for an ID KEY table was not tested. To stop \
         this warning, list the other tables by name.",
        tables.len(),
        bounded_list(tables)
    )
}

fn bounded_list(items: &[String]) -> String {
    let listed = items
        .iter()
        .take(MAX_LISTED_COLUMNS)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    match items.len().saturating_sub(MAX_LISTED_COLUMNS) {
        0 => listed,
        more => format!("{listed} and {more} more"),
    }
}

fn undecoded_columns(rows: &[Vec<Option<String>>]) -> Vec<String> {
    rows.iter()
        .filter_map(|row| match row.as_slice() {
            [Some(owner), Some(table), Some(column), Some(data_type)] if !is_decoded(data_type) => {
                Some(format!("{owner}.{table}.{column} ({data_type})"))
            }
            _ => None,
        })
        .collect()
}

/// A column that the connector cannot decode in a table that only a wildcard entry matches does not stop `open`: the
/// entry reads every table of a schema, and the outbound server may capture only some of them. A captured row that
/// carries such a column stops the connector at that row with an error that names the column, so no change is lost.
fn undecoded_warning(columns: &[String]) -> String {
    format!(
        "UNSUPPORTED COLUMN TYPES: {} column(s) of tables that a wildcard entry of `tables` matches cannot be decoded \
         and are NOT RETRIEVED: {}. The connector starts anyway, because the entry also covers tables that the \
         outbound server may not capture. If a captured row of one of them arrives, the connector delivers the commits \
         before it and then stops with an error that names the column. To avoid that, list the other tables by name \
         or drop the column.",
        columns.len(),
        bounded_list(columns)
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
            unsupported_tables(&rows),
            vec![
                ("APP.T".to_owned(), "NONE".to_owned()),
                ("APP.U".to_owned(), "ID KEY".to_owned())
            ]
        );
    }

    #[test]
    fn given_a_refused_table_or_column_when_displaying_should_name_it_and_the_fix() {
        let table = SetupError::UnsupportedTable {
            table: "APP.U".to_owned(),
            mode: "ID KEY".to_owned(),
        }
        .to_string();
        assert!(
            table.contains("APP.U") && table.contains("support mode ID KEY"),
            "{table}"
        );
        let columns = SetupError::UnsupportedColumns {
            columns: "APP.T.C (CLOB)".to_owned(),
        }
        .to_string();
        assert!(
            columns.contains("APP.T.C (CLOB)") && columns.contains("drop the column"),
            "{columns}"
        );
    }

    #[test]
    fn given_many_entries_when_warning_should_list_a_bounded_number() {
        let tables: Vec<String> = (0..MAX_LISTED_COLUMNS + 5)
            .map(|index| format!("APP.T{index}"))
            .collect();
        let tables_warning = unsupported_warning(&tables);
        assert!(tables_warning.contains("APP.T0,"), "{tables_warning}");
        assert!(tables_warning.contains("and 5 more"), "{tables_warning}");
        assert!(
            !tables_warning.contains(&format!("APP.T{MAX_LISTED_COLUMNS},")),
            "{tables_warning}"
        );

        let columns: Vec<String> = (0..MAX_LISTED_COLUMNS + 5)
            .map(|index| format!("APP.T.C{index} (BLOB)"))
            .collect();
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
            !columns_warning.contains(&format!("APP.T.C{MAX_LISTED_COLUMNS} ")),
            "{columns_warning}"
        );
        assert!(columns_warning.contains("and 5 more"), "{columns_warning}");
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
        assert_eq!(undecoded_columns(&rows), Vec::<String>::new());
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
            let rows = [texts(&["APP", "T", "C", data_type])];
            assert_eq!(
                undecoded_columns(&rows),
                vec![format!("APP.T.C ({data_type})")],
                "{data_type}"
            );
        }
    }

    #[test]
    fn given_table_or_schema_entry_when_splitting_should_use_the_wildcard_for_schemas() {
        assert_eq!(split_entry("APP.ORDERS"), Some(("APP", "ORDERS")));
        assert_eq!(split_entry("APP.*"), Some(("APP", TABLE_WILDCARD)));
        assert_eq!(split_entry("ORDERS"), None);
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
