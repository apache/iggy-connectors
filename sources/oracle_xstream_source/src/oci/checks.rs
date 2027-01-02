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

use super::connection::{Connection, OCI_LCRID_V1, OCI_LCRID_V1_MAX_SCN, OCI_LCRID_V2};
use tracing::warn;

use super::statement::{Select, Statement};
use crate::config::SCHEMA_WILDCARD;
use crate::stream::{SetupError, StreamError, oracle_upper};

/// Bounds the log line of a schema with many undecoded columns or unsupported tables.
const MAX_LISTED_ITEMS: usize = 20;
const OUTBOUND_VIEW: &str = "DBA_XSTREAM_OUTBOUND";
const STATUS_ABORTED: &str = "ABORTED";
const OUTBOUND_SERVER: Select = Select::new(
    c"SELECT status, source_database, connect_user, SYS_CONTEXT('USERENV', 'SESSION_USER'), \
     source_root_name, SYS_CONTEXT('USERENV', 'CDB_NAME'), lcrid_version, start_scn \
     FROM dba_xstream_outbound WHERE UPPER(server_name) = UPPER(:1)",
    8,
);

const CHECK_VIEWS: &str = "CDB_XSTREAM_OUT_SUPPORT_MODE, CDB_TAB_COLUMNS and CDB_PDBS";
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
/// A column longer than the standard limit of its type (`MAX_STRING_SIZE = EXTENDED`) can arrive in chunks, which
/// the connector does not retrieve.
const STANDARD_MAX_TEXT_BYTES: u32 = 4000;
const STANDARD_MAX_RAW_BYTES: u32 = 2000;
// The views are read from the CDB root, so they are filtered to the container of the captured database. A
// database without PDBs has no such container, and no rows then means that nothing is refused. Owner and name are
// compared in upper case, as `TableFilter` does, so that an entry also covers a quoted mixed-case name.
// `CDB_TAB_COLUMNS` also lists the columns of views, so it is joined to the support view, which lists tables only, on
// the exact container, owner and name. A view that has the name of a table in other letters must not count as it.
// One statement reads both views, so a table renamed between two reads cannot look like a table without columns, and a
// table whose columns the login user cannot see comes back as one row with no column.
const TABLE_CHECK: Select = Select::new(
    c"SELECT s.owner, s.object_name, s.support_mode, c.column_name, c.data_type, c.data_length \
     FROM cdb_xstream_out_support_mode s \
     LEFT JOIN cdb_tab_columns c \
     ON c.con_id = s.con_id AND c.owner = s.owner AND c.table_name = s.object_name \
     WHERE s.con_id = (SELECT con_id FROM cdb_pdbs WHERE pdb_name = UPPER(:1)) \
     AND UPPER(s.owner) = :2 AND (:3 = '*' OR UPPER(s.object_name) = :4) \
     ORDER BY s.owner, s.object_name, c.column_id",
    6,
);

/// What the check read about the outbound server.
struct OutboundRow {
    status: String,
    source_database: Option<String>,
    connect_user: Option<String>,
    login_user: String,
    source_root: Option<String>,
    connected_root: Option<String>,
    lcrid_version: Option<String>,
    capture_start_scn: Option<String>,
}

/// What `outbound_server` accepted.
#[derive(Debug)]
pub(super) struct OutboundServer {
    /// The database that the server captures from, which the connector expects in every LCR.
    pub source_database: Option<String>,
    /// The root of another CDB that the server captures from (downstream capture). The dictionary of the connected
    /// CDB then says nothing about the captured tables.
    pub remote_root: Option<String>,
    /// `LCRID_VERSION`, the format of the positions of the server, as the view reports it.
    pub lcrid_version: Option<String>,
    /// `START_SCN`, from which the capture process of the server captures. Nothing before it is ever delivered.
    pub capture_start_scn: Option<u64>,
}

/// Refuses an outbound server that does not exist, is aborted, or belongs to another connect user.
///
/// An `ATTACHED` server is not refused: after a killed runtime Oracle still shows the old client as attached until it
/// notices the dead connection, and the attach retry handles that.
pub(super) fn outbound_server(
    connection: &Connection,
    name: &str,
) -> Result<OutboundServer, StreamError> {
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
                source_root: next(),
                connected_root: next(),
                lcrid_version: next(),
                capture_start_scn: next(),
            }
        });
    judge_outbound(name, row).map_err(StreamError::Setup)
}

/// The position format for a start at `scn`, which must not lie below the start SCN of the capture process: on 19.3
/// the server accepted such a start and delivered from the capture start without an error. A version 1 position holds
/// an SCN up to [`OCI_LCRID_V1_MAX_SCN`], and the check runs before the conversion, which the client does not survive.
pub(super) fn start_scn_format(
    server: &OutboundServer,
    name: &str,
    scn: u64,
) -> Result<u8, SetupError> {
    if let Some(capture_start) = server.capture_start_scn
        && scn < capture_start
    {
        return Err(SetupError::StartScnBeforeCapture {
            name: name.to_owned(),
            scn,
            capture_start,
        });
    }
    let version = server
        .lcrid_version
        .as_deref()
        .and_then(|version| version.parse().ok())
        .filter(|version| [OCI_LCRID_V1, OCI_LCRID_V2].contains(version))
        .ok_or_else(|| SetupError::UnknownPositionFormat {
            name: name.to_owned(),
            version: server.lcrid_version.clone().unwrap_or_default(),
        })?;
    if version == OCI_LCRID_V1 && scn > OCI_LCRID_V1_MAX_SCN {
        return Err(SetupError::StartScnBeyondFormat {
            name: name.to_owned(),
            scn,
            max: OCI_LCRID_V1_MAX_SCN,
        });
    }
    Ok(version)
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
    let mut chunked = Findings::default();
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
        let mut entry_undecoded = Findings::default();
        let columns = if warn_only {
            &mut undecoded
        } else {
            &mut entry_undecoded
        };
        let mut tables = EntryTables::default();
        read_rows(
            connection
                .query(TABLE_CHECK, &binds)
                .map_err(|error| error.or_missing_privilege(CHECK_VIEWS))?,
            |row| {
                if tables.note(row)
                    && let Some((listed, mode)) = unsupported_table(row)
                {
                    if warn_only {
                        unsupported.add(format!("{listed} ({mode})"));
                    } else if tables.first_refused.is_none() {
                        tables.first_refused = Some((listed, mode));
                    }
                }
                if let Some(column) = undecoded_column(row) {
                    columns.add(column);
                } else if let Some(column) = chunked_column(row) {
                    chunked.add(column);
                }
            },
        )?;
        if tables.found == 0 {
            warn!(
                "tables entry {entry} matches no table of PDB {pdb} at open, or {pdb} is no PDB of this CDB, so its columns are not checked ({connector})"
            );
        }
        if let Some((refused, mode)) = tables.first_refused {
            return Err(StreamError::Setup(SetupError::UnsupportedTable {
                table: refused,
                mode,
            }));
        }
        if tables.hidden > 0 {
            if warn_only {
                warn!(
                    "tables entry {entry} matches {} table(s) in CDB_XSTREAM_OUT_SUPPORT_MODE, but CDB_TAB_COLUMNS shows no column of them, so their column types are not checked ({connector})",
                    tables.hidden
                );
            } else {
                return Err(StreamError::Setup(SetupError::HiddenColumns {
                    entry: entry.to_string(),
                }));
            }
        }
        if entry_undecoded.total() > 0 {
            return Err(StreamError::Setup(SetupError::UnsupportedColumns {
                columns: entry_undecoded.list(),
            }));
        }
    }
    if unsupported.total() > 0 {
        warn!("{} ({connector})", unsupported_warning(&unsupported));
    }
    if undecoded.total() > 0 {
        warn!("{} ({connector})", undecoded_warning(&undecoded));
    }
    if chunked.total() > 0 {
        warn!("{} ({connector})", chunked_warning(&chunked));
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

/// Hands each row to `on_row` as it arrives. A schema with many columns must not be held in memory to name the first
/// few of them.
fn read_rows(
    mut statement: Statement<'_>,
    mut on_row: impl FnMut(&[Option<String>]),
) -> Result<(), StreamError> {
    while let Some(row) = statement
        .fetch()
        .map_err(|error| error.or_missing_privilege(CHECK_VIEWS))?
    {
        on_row(&row);
    }
    Ok(())
}

/// The tables that one `tables` entry matched. The rows of a table are adjacent, so a new table starts where the
/// owner or the name changes.
#[derive(Default)]
struct EntryTables {
    found: usize,
    /// Tables that came back without a column, because the login user does not see their PDB in `CDB_TAB_COLUMNS`.
    hidden: usize,
    first_refused: Option<(String, String)>,
    current: Option<String>,
}

impl EntryTables {
    /// Counts the table of `row` and returns whether the row starts a new table.
    fn note(&mut self, row: &[Option<String>]) -> bool {
        let [Some(owner), Some(name), _, column, ..] = row else {
            return false;
        };
        let table = format!("{owner}.{name}");
        if self.current.as_deref() == Some(&table) {
            return false;
        }
        self.found += 1;
        if column.is_none() {
            self.hidden += 1;
        }
        self.current = Some(table);
        true
    }
}

/// What a check found, each item once: the number of items and the first `MAX_LISTED_ITEMS` of them for the log. An
/// entry `OWNER.T` and an entry `OWNER.*` match the same table, and its columns must not be counted twice.
#[derive(Default)]
struct Findings {
    items: HashSet<String>,
    listed: Vec<String>,
}

impl Findings {
    fn add(&mut self, item: String) {
        if self.items.insert(item.clone()) && self.listed.len() < MAX_LISTED_ITEMS {
            self.listed.push(item);
        }
    }

    fn total(&self) -> usize {
        self.items.len()
    }

    fn list(&self) -> String {
        let listed = self.listed.join(", ");
        match self.total() - self.listed.len() {
            0 => listed,
            more => format!("{listed} and {more} more"),
        }
    }
}

fn unsupported_table(row: &[Option<String>]) -> Option<(String, String)> {
    match row {
        [Some(owner), Some(name), Some(mode), ..] if mode != SUPPORT_MODE_FULL => {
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
        tables.total(),
        tables.list()
    )
}

fn undecoded_column(row: &[Option<String>]) -> Option<String> {
    match row {
        [
            Some(owner),
            Some(table),
            _,
            Some(column),
            Some(data_type),
            _,
        ] if !is_decoded(data_type) => Some(format!("{owner}.{table}.{column} ({data_type})")),
        _ => None,
    }
}

fn chunked_column(row: &[Option<String>]) -> Option<String> {
    match row {
        [
            Some(owner),
            Some(table),
            _,
            Some(column),
            Some(data_type),
            Some(length),
        ] if is_chunked(data_type, length) => {
            Some(format!("{owner}.{table}.{column} ({data_type}({length}))"))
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
        columns.total(),
        columns.list()
    )
}

/// A column above the standard length does not stop `open`, because `XStream` sends a value of it in chunks only when
/// the value is long, and a short value arrives like any other.
fn chunked_warning(columns: &Findings) -> String {
    format!(
        "POSSIBLY CHUNKED COLUMNS: {} column(s) of tables of `tables` are longer than the standard limit (VARCHAR2 and \
         NVARCHAR2 above {STANDARD_MAX_TEXT_BYTES} bytes, RAW above {STANDARD_MAX_RAW_BYTES} bytes): {}. XStream can \
         send a long value of such a column in chunks, which the connector does not retrieve: it then delivers the \
         commits before that row and stops with an error that names the column. If that happens, leave the table out \
         of `tables`.",
        columns.total(),
        columns.list()
    )
}

fn is_decoded(data_type: &str) -> bool {
    DECODED_TYPES.contains(&data_type)
        || (data_type.starts_with(TIMESTAMP_PREFIX) && !data_type.ends_with(LOCAL_TIME_ZONE_SUFFIX))
}

fn is_chunked(data_type: &str, data_length: &str) -> bool {
    let Ok(length) = data_length.parse::<u32>() else {
        return false;
    };
    match data_type {
        "VARCHAR2" | "NVARCHAR2" => length > STANDARD_MAX_TEXT_BYTES,
        "RAW" => length > STANDARD_MAX_RAW_BYTES,
        _ => false,
    }
}

fn judge_outbound(name: &str, row: Option<OutboundRow>) -> Result<OutboundServer, SetupError> {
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
    let source_database = row
        .source_database
        .filter(|database| !names_root(database, row.source_root.as_deref()));
    Ok(OutboundServer {
        source_database,
        remote_root: remote_root(row.source_root, row.connected_root.as_deref()),
        lcrid_version: row.lcrid_version,
        capture_start_scn: row.capture_start_scn.and_then(|scn| scn.parse().ok()),
    })
}

/// An outbound server created without `source_database` reports the root of its CDB (measured on 19.3), which names
/// no PDB and matches no change, so the database stays unknown until the first change binds it.
fn names_root(database: &str, source_root: Option<&str>) -> bool {
    source_root.is_some_and(|root| pdb_name(database).eq_ignore_ascii_case(pdb_name(root)))
}

/// The source root of a local capture is the connected CDB. Either name can carry a domain, and a missing name, as on
/// a database without PDBs, means that nothing speaks for a remote source.
fn remote_root(source_root: Option<String>, connected_root: Option<&str>) -> Option<String> {
    let source = source_root?;
    let connected = connected_root?;
    (!pdb_name(&source).eq_ignore_ascii_case(pdb_name(connected))).then_some(source)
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
            source_root: Some("ORCLCDB".to_owned()),
            connected_root: Some("ORCLCDB".to_owned()),
            lcrid_version: Some("2".to_owned()),
            capture_start_scn: Some("1000".to_owned()),
        }
    }

    fn texts(values: &[&str]) -> Vec<Option<String>> {
        values
            .iter()
            .map(|value| Some((*value).to_owned()))
            .collect()
    }

    fn column_row(data_type: &str, data_length: &str) -> Vec<Option<String>> {
        texts(&["APP", "T", "FULL", "C", data_type, data_length])
    }

    #[test]
    fn given_support_modes_when_listing_should_name_every_table_that_is_not_full() {
        let rows = [
            texts(&["APP", "ORDERS", "FULL", "ID", "NUMBER", "22"]),
            texts(&["APP", "T", "NONE", "ID", "NUMBER", "22"]),
            texts(&["APP", "U", "ID KEY", "ID", "NUMBER", "22"]),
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
    fn given_rows_of_several_tables_when_noting_should_count_each_table_once_and_the_hidden_ones() {
        let mut tables = EntryTables::default();
        let starts: Vec<bool> = [
            texts(&["APP", "ORDERS", "FULL", "ID", "NUMBER", "22"]),
            texts(&["APP", "ORDERS", "FULL", "NAME", "VARCHAR2", "100"]),
            vec![
                Some("APP".to_owned()),
                Some("T".to_owned()),
                Some("FULL".to_owned()),
                None,
                None,
                None,
            ],
            texts(&["APP", "U", "NONE", "ID", "NUMBER", "22"]),
        ]
        .iter()
        .map(|row| tables.note(row))
        .collect();
        assert_eq!(starts, vec![true, false, true, true]);
        assert_eq!((tables.found, tables.hidden), (3, 1));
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
        assert_eq!(columns.total(), MAX_LISTED_ITEMS + 5);
    }

    #[test]
    fn given_the_same_item_twice_when_adding_should_count_it_once() {
        let mut columns = Findings::default();
        columns.add("APP.T.C (BLOB)".to_owned());
        columns.add("APP.T.C (BLOB)".to_owned());
        assert_eq!(columns.total(), 1);
        assert_eq!(columns.list(), "APP.T.C (BLOB)");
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
        .map(|data_type| column_row(data_type, "22"))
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
                undecoded_column(&column_row(data_type, "0")),
                Some(format!("APP.T.C ({data_type})")),
                "{data_type}"
            );
        }
    }

    #[test]
    fn given_a_column_above_the_standard_length_when_listing_should_name_it_with_its_length() {
        assert_eq!(
            chunked_column(&column_row("VARCHAR2", "32767")),
            Some("APP.T.C (VARCHAR2(32767))".to_owned())
        );
        assert_eq!(
            chunked_column(&column_row("RAW", "2001")),
            Some("APP.T.C (RAW(2001))".to_owned())
        );
        for (data_type, length) in [
            ("VARCHAR2", "4000"),
            ("NVARCHAR2", "4000"),
            ("RAW", "2000"),
            ("CLOB", "4000"),
            ("NUMBER", "22"),
        ] {
            assert_eq!(
                chunked_column(&column_row(data_type, length)),
                None,
                "{data_type}({length})"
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
            let accepted = judge_outbound("IGGY", Some(row(status, Some("C##XSTRMADMIN"))))
                .unwrap_or_else(|error| panic!("{status}: {error}"));
            assert_eq!(accepted.source_database.as_deref(), Some("ORCLPDB1"));
            assert_eq!(accepted.remote_root, None, "{status}");
        }
        assert!(
            judge_outbound("IGGY", Some(row("DETACHED", None))).is_ok(),
            "no connect user restricts nothing"
        );
    }

    #[test]
    fn given_a_start_scn_when_choosing_the_position_format_should_refuse_one_below_the_capture_start()
     {
        let server = judge_outbound("IGGY", Some(row("DETACHED", None))).expect("accepted");
        assert_eq!(server.capture_start_scn, Some(1000));
        assert_eq!(start_scn_format(&server, "IGGY", 1000), Ok(OCI_LCRID_V2));
        assert_eq!(start_scn_format(&server, "IGGY", 5000), Ok(OCI_LCRID_V2));
        assert_eq!(
            start_scn_format(&server, "IGGY", u64::MAX),
            Ok(OCI_LCRID_V2)
        );
        let below = start_scn_format(&server, "IGGY", 999).unwrap_err();
        assert!(matches!(
            below,
            SetupError::StartScnBeforeCapture {
                scn: 999,
                capture_start: 1000,
                ..
            }
        ));
        assert!(below.to_string().contains("ALTER_OUTBOUND"));

        let mut version_1 = row("DETACHED", None);
        version_1.lcrid_version = Some("1".to_owned());
        version_1.capture_start_scn = None;
        let old_format = judge_outbound("IGGY", Some(version_1)).expect("accepted");
        assert_eq!(start_scn_format(&old_format, "IGGY", 1), Ok(OCI_LCRID_V1));
        assert_eq!(
            start_scn_format(&old_format, "IGGY", OCI_LCRID_V1_MAX_SCN),
            Ok(OCI_LCRID_V1)
        );
        let beyond = start_scn_format(&old_format, "IGGY", OCI_LCRID_V1_MAX_SCN + 1).unwrap_err();
        assert!(matches!(
            beyond,
            SetupError::StartScnBeyondFormat {
                max: OCI_LCRID_V1_MAX_SCN,
                ..
            }
        ));
        assert!(beyond.to_string().contains("140737488355327"));

        let mut unknown = row("DETACHED", None);
        unknown.lcrid_version = Some("3".to_owned());
        let unknown_format = judge_outbound("IGGY", Some(unknown)).expect("accepted");
        let error = start_scn_format(&unknown_format, "IGGY", 1000).unwrap_err();
        assert!(matches!(error, SetupError::UnknownPositionFormat { .. }));
        assert!(error.to_string().contains("LCRID_VERSION 3"));
    }

    #[test]
    fn given_a_server_that_reports_its_root_as_source_database_when_judging_should_leave_the_database_unknown()
     {
        let mut root = row("DETACHED", None);
        root.source_database = Some("ORCLCDB.EXAMPLE.COM".to_owned());
        let accepted = judge_outbound("IGGY", Some(root)).expect("the root is no refusal");
        assert_eq!(accepted.source_database, None);
        assert_eq!(accepted.remote_root, None);
    }

    #[test]
    fn given_a_source_root_when_comparing_with_the_connected_root_should_name_only_another_cdb() {
        let local = Some("ORCLCDB.EXAMPLE.COM".to_owned());
        assert_eq!(remote_root(local, Some("orclcdb")), None);
        assert_eq!(remote_root(None, Some("ORCLCDB")), None);
        assert_eq!(remote_root(Some("UPSTREAM".to_owned()), None), None);
        assert_eq!(
            remote_root(Some("UPSTREAM".to_owned()), Some("ORCLCDB")),
            Some("UPSTREAM".to_owned())
        );
    }
}
