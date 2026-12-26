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

use crate::lsn::{InvalidLsnLength, Lsn, Position};
use std::fmt;
use std::time::Duration;
use uuid::Uuid;

const INVALID_OBJECT_NAME: u32 = 208;
/// What `sys.fn_cdc_get_min_lsn` checks before it returns a minimum other than zero.
const CHANGE_DATA_ACCESS: &str = "SELECT on every captured column of the table and membership in the instance's gating role, if one was set";

#[derive(Debug)]
pub enum MssqlError {
    Connect(String),
    Timeout(Duration),
    Server {
        number: u32,
        message: String,
    },
    Protocol(String),
    /// An event could not be written as JSON. The connection is still usable.
    Encoding(String),
    /// The driver could not decode a value, for example an unpaired UTF-16 surrogate in an nvarchar.
    Decode(String),
    /// A value of a change row after `after` could not be decoded.
    Undecodable {
        table: String,
        after: Position,
        message: String,
    },
    PayloadTooLarge {
        table: String,
        position: Position,
        bytes: usize,
        limit: u32,
    },
    Conversion {
        table: String,
        column: String,
        position: Position,
        reason: ConversionError,
    },
    CdcNotEnabled {
        database: String,
    },
    TableNotFound {
        table: String,
    },
    TableNotCaptured {
        table: String,
        /// State is saved under this name, and the table it was saved for no longer has a capture
        /// instance.
        has_saved_state: bool,
    },
    /// The configured name now belongs to another table, and CDC still lists a capture instance for
    /// the table its state was saved for.
    TableReplaced {
        table: String,
        /// The current name of that table. `None` when the login cannot see it, or it was dropped
        /// and the capture job has not read the drop yet.
        saved_for: Option<String>,
        capture_instance: String,
        source_object_id: i32,
    },
    /// The configured name now belongs to another table, and the table its state was saved for no
    /// longer has a capture instance: it was dropped, or CDC was disabled on it.
    SavedTableGone {
        table: String,
        next_needed: Lsn,
    },
    DuplicateTable {
        table: String,
        configured: Vec<String>,
    },
    UnsupportedType {
        table: String,
        /// `(column, type)` pairs.
        columns: Vec<(String, String)>,
    },
    /// Every captured column is computed, so the instance has nothing to read.
    OnlyComputedColumns {
        table: String,
        capture_instance: String,
    },
    NoUsableInstance {
        table: String,
        instances: Vec<(String, Lsn)>,
        /// `None` on a first start with no checkpoint.
        next_needed: Option<Lsn>,
    },
    /// A captured column changed in a way the select list built at `open()` reads wrong.
    ColumnChanged {
        table: String,
        column: String,
        was: String,
        /// `None` when the instance no longer captures the column.
        now: Option<String>,
    },
    /// A running source read a zero minimum: the instance was dropped, its name now belongs to
    /// another table, or the login lost access.
    InstanceMissing {
        table: String,
        capture_instance: String,
        /// The table the instance was opened for.
        source_object_id: i32,
    },
    /// At startup the saved instance is still listed, but its minimum reads as zero. The login
    /// most likely lost access: `sys.fn_cdc_get_min_lsn` returns zero for a caller it does not
    /// authorize.
    InstanceUnreadable {
        table: String,
        capture_instance: String,
    },
    /// A table without state would start at `chosen`, but `capture_instance` is listed with a zero
    /// minimum and starts earlier, so the changes only it holds would be skipped.
    EarlierInstanceUnreadable {
        table: String,
        capture_instance: String,
        chosen: String,
    },
    LsnGap {
        table: String,
        next_needed: Lsn,
        min_lsn: Lsn,
        found: GapFound,
    },
    DatabaseChanged {
        cause: DatabaseChange,
    },
    MissingMetadata(&'static str),
    /// Fewer change rows came back than the key query counted. The batch is read again.
    MissingRows {
        table: String,
        expected: usize,
        found: usize,
    },
}

impl MssqlError {
    /// The connection is unsafe to reuse after these, a decode error included. Server errors leave it usable.
    pub(crate) const fn breaks_connection(&self) -> bool {
        matches!(
            self,
            Self::Connect(_)
                | Self::Protocol(_)
                | Self::Timeout(_)
                | Self::Decode(_)
                | Self::Undecodable { .. }
        )
    }

    /// The change that blocks progress, for an error that repeats on every poll until the data changes.
    pub(crate) const fn stuck_position(&self) -> Option<Position> {
        match self {
            Self::Conversion { position, .. } | Self::PayloadTooLarge { position, .. } => {
                Some(*position)
            }
            Self::Undecodable { after, .. } => Some(*after),
            Self::Connect(_)
            | Self::Timeout(_)
            | Self::Server { .. }
            | Self::Protocol(_)
            | Self::Encoding(_)
            | Self::Decode(_)
            | Self::CdcNotEnabled { .. }
            | Self::TableNotFound { .. }
            | Self::TableNotCaptured { .. }
            | Self::TableReplaced { .. }
            | Self::SavedTableGone { .. }
            | Self::DuplicateTable { .. }
            | Self::UnsupportedType { .. }
            | Self::OnlyComputedColumns { .. }
            | Self::NoUsableInstance { .. }
            | Self::ColumnChanged { .. }
            | Self::InstanceMissing { .. }
            | Self::InstanceUnreadable { .. }
            | Self::EarlierInstanceUnreadable { .. }
            | Self::LsnGap { .. }
            | Self::DatabaseChanged { .. }
            | Self::MissingMetadata(_)
            | Self::MissingRows { .. } => None,
        }
    }

    /// The change table no longer exists, so the capture instance is gone.
    pub(crate) const fn is_missing_object(&self) -> bool {
        matches!(self, Self::Server { number, .. } if *number == INVALID_OBJECT_NAME)
    }
}

/// How the database the connection reaches differs from the one the checkpoint was saved for.
/// A connection string that reaches another database, or an older copy of the same one, shows
/// up as the first two, and the checkpoint is then still valid for the original database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseChange {
    Identity {
        saved_name: String,
        saved_fork: Uuid,
        name: String,
        fork: Uuid,
    },
    CheckpointAboveMaximum {
        checkpoint: Lsn,
        max_lsn: Lsn,
    },
    /// The saved state has progress but names no database, so there is nothing to compare.
    NoSavedIdentity,
}

/// Where a gap was found, which decides what the error advises.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GapFound {
    /// A running source checks only the instance it reads. Another instance may still hold the
    /// changes, and only startup looks for one, so a reset is not the advice.
    WhileRunning,
    /// Startup tried every instance the login can read. `unreadable` is an instance it cannot
    /// read whose change table starts at or below the next needed LSN, so it may still hold the
    /// changes. Without one, only a reset helps.
    AtStartup { unreadable: Option<String> },
}

/// Why one value could not become JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConversionError {
    UnexpectedVariant {
        expected: &'static str,
    },
    InvalidNumeric,
    UnpairedUpdate {
        operation: u8,
    },
    /// `__$command_id` is NULL, which only a change table from before SQL Server 2012 can hold.
    MissingCommandId,
}

impl fmt::Display for ConversionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedVariant { expected } => {
                write!(formatter, "unexpected value type, expected {expected}")
            }
            Self::InvalidNumeric => write!(formatter, "invalid numeric value"),
            Self::UnpairedUpdate { operation } => {
                write!(
                    formatter,
                    "update row with operation {operation} has no partner"
                )
            }
            Self::MissingCommandId => write!(
                formatter,
                "the command id is NULL. Change tables from before SQL Server 2012 are not supported"
            ),
        }
    }
}

impl std::error::Error for ConversionError {}

impl std::error::Error for MssqlError {}

impl fmt::Display for MssqlError {
    #[expect(
        clippy::too_many_lines,
        reason = "One arm per variant, each a single message"
    )]
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(message) => write!(formatter, "connection failed: {message}"),
            Self::Timeout(after) => write!(
                formatter,
                "query timed out after {} (query_timeout)",
                humantime::format_duration(*after)
            ),
            Self::Server { number, message } => {
                write!(formatter, "server error {number}: {message}")
            }
            Self::Protocol(message) => write!(formatter, "protocol error: {message}"),
            Self::Encoding(message) => write!(formatter, "JSON encoding failed: {message}"),
            Self::Decode(message) => write!(formatter, "cannot decode a value: {message}"),
            Self::Undecodable {
                table,
                after,
                message,
            } => write!(
                formatter,
                "cannot decode a change of {table} after {after}: {message}"
            ),
            Self::PayloadTooLarge {
                table,
                position,
                bytes,
                limit,
            } => write!(
                formatter,
                "change of {table} at {position} is {bytes} bytes as JSON, above the Iggy limit of {limit}"
            ),
            Self::Conversion {
                table,
                column,
                position,
                reason,
            } => write!(
                formatter,
                "cannot convert {table}.{column} at {position}: {reason}"
            ),
            Self::CdcNotEnabled { database } => write!(
                formatter,
                "CDC is not enabled on database '{database}'. Check Database= in the connection string and run sys.sp_cdc_enable_db"
            ),
            Self::TableNotFound { table } => write!(
                formatter,
                "table {table} does not exist, or the login has no permission on it"
            ),
            Self::TableNotCaptured {
                table,
                has_saved_state,
            } => {
                write!(
                    formatter,
                    "table {table} has no CDC capture instance. Run sys.sp_cdc_enable_table. If its default instance \
                     name is taken, pass a free name as @capture_instance"
                )?;
                if *has_saved_state {
                    write!(
                        formatter,
                        ". The new instance starts above the saved checkpoint, so then reset the connector's saved \
                         state. Every configured table then starts over"
                    )?;
                }
                Ok(())
            }
            Self::TableReplaced {
                table,
                saved_for,
                capture_instance,
                source_object_id,
            } => write_table_replaced(
                formatter,
                table,
                saved_for.as_deref(),
                capture_instance,
                *source_object_id,
            ),
            Self::SavedTableGone { table, next_needed } => write!(
                formatter,
                "table {table} is not the table its saved state belongs to. That table no longer has a capture \
                 instance: it was dropped, or CDC was disabled on it. Any change it made after {next_needed} is \
                 lost. Reset the connector's saved state. Every configured table then starts over"
            ),
            Self::DuplicateTable { table, configured } => write!(
                formatter,
                "configured tables {} all resolve to {table}",
                configured.join(", ")
            ),
            Self::UnsupportedType { table, columns } => {
                write_unsupported_types(formatter, table, columns)
            }
            Self::OnlyComputedColumns {
                table,
                capture_instance,
            } => write!(
                formatter,
                "capture instance {capture_instance} of {table} captures only computed columns, which CDC records as NULL. Disable it with sys.sp_cdc_disable_table and enable one that captures a non-computed column"
            ),
            Self::NoUsableInstance {
                table,
                instances,
                next_needed,
            } => write_no_usable_instance(formatter, table, instances, *next_needed),
            Self::ColumnChanged {
                table,
                column,
                was,
                now,
            } => write_column_changed(formatter, table, column, was, now.as_deref()),
            Self::InstanceMissing {
                table,
                capture_instance,
                source_object_id,
            } => write!(
                formatter,
                "capture instance {capture_instance} of {table} no longer exists, or the login can no longer read \
                 its change data, which needs {CHANGE_DATA_ACCESS}. If cdc.change_tables lists {capture_instance} with a \
                 source_object_id other than {source_object_id}, the name was given to another table, or {table} was \
                 dropped and re-created. Restart the connector. Startup either resumes or fails with an error that names the cause"
            ),
            Self::InstanceUnreadable {
                table,
                capture_instance,
            } => write!(
                formatter,
                "the login can no longer read the change data of capture instance {capture_instance} of {table}, \
                 which needs {CHANGE_DATA_ACCESS}. Restore access and restart the connector"
            ),
            Self::EarlierInstanceUnreadable {
                table,
                capture_instance,
                chosen,
            } => write!(
                formatter,
                "the login cannot read the change data of capture instance {capture_instance} of {table}, which can \
                 hold changes that {chosen} does not. It needs {CHANGE_DATA_ACCESS}. Grant the login access, wait \
                 until CDC cleanup reaches the start of {chosen}, which takes three to four days with the \
                 default retention, or drop {capture_instance}. Waiting and dropping both give up the changes only \
                 {capture_instance} holds. Then restart the connector"
            ),
            Self::LsnGap {
                table,
                next_needed,
                min_lsn,
                found,
            } => write_lsn_gap(formatter, table, *next_needed, *min_lsn, found),
            Self::MissingMetadata(what) => write!(
                formatter,
                "cannot read {what}. Check the connector's permissions"
            ),
            Self::DatabaseChanged { cause } => write_database_changed(formatter, cause),
            Self::MissingRows {
                table,
                expected,
                found,
            } => write!(
                formatter,
                "read {found} of {expected} change rows of {table}. The batch is read again"
            ),
        }
    }
}

fn write_database_changed(
    formatter: &mut fmt::Formatter<'_>,
    cause: &DatabaseChange,
) -> fmt::Result {
    write!(formatter, "database no longer matches the checkpoint: ")?;
    match cause {
        DatabaseChange::Identity {
            saved_name,
            saved_fork,
            name,
            fork,
        } => {
            write!(
                formatter,
                "the checkpoint belongs to database {saved_name} (fork {saved_fork}), but the connection \
                 reaches {name} (fork {fork}). "
            )?;
            if saved_fork == fork {
                write!(
                    formatter,
                    "The fork is the same, so the database was renamed or the connection reaches a copy of it. \
                     Rename it back, or point connection_string back at the original: the checkpoint is still \
                     valid there. Reset the connector's saved state only to keep the new name or to read the \
                     copy on purpose"
                )
            } else {
                write!(
                    formatter,
                    "Check that connection_string reaches the database the checkpoint was saved for, and point \
                     it back there: the checkpoint is still valid for that database. Reset the connector's \
                     saved state only if that database was restored or re-created, or to read another \
                     database on purpose"
                )
            }
        }
        DatabaseChange::CheckpointAboveMaximum {
            checkpoint,
            max_lsn,
        } => write!(
            formatter,
            "checkpoint {checkpoint} is above the maximum LSN {max_lsn}. Check that connection_string reaches \
             the database the checkpoint was saved for and not an older copy of it. Reset the connector's \
             saved state only if the database was restored or rolled back"
        ),
        DatabaseChange::NoSavedIdentity => write!(
            formatter,
            "the saved state has a checkpoint or tables but names no database, so it cannot be matched to \
             this one. Reset the connector's saved state to resume"
        ),
    }
}

fn write_lsn_gap(
    formatter: &mut fmt::Formatter<'_>,
    table: &str,
    next_needed: Lsn,
    min_lsn: Lsn,
    found: &GapFound,
) -> fmt::Result {
    write!(
        formatter,
        "changes of {table} were cleaned up: next needed LSN {next_needed} is below the minimum {min_lsn}. "
    )?;
    match found {
        GapFound::WhileRunning => write!(
            formatter,
            "Restart the connector without resetting its saved state. Startup switches to another capture \
             instance of {table} if one still holds the changes, or fails with an error that says what to do next"
        ),
        GapFound::AtStartup {
            unreadable: Some(capture_instance),
        } => write!(
            formatter,
            "The login cannot read the change data of capture instance {capture_instance}, which may still \
             hold them. It needs {CHANGE_DATA_ACCESS}. Grant the login access and restart the connector \
             before any reset of its saved state"
        ),
        GapFound::AtStartup { unreadable: None } => {
            write!(formatter, "Reset the connector's saved state to resume")
        }
    }
}

fn write_column_changed(
    formatter: &mut fmt::Formatter<'_>,
    table: &str,
    column: &str,
    was: &str,
    now: Option<&str>,
) -> fmt::Result {
    match now {
        Some(now) => write!(
            formatter,
            "column {column} of {table} changed from {was} to {now}, and the running source would read it wrong. \
             Restart the connector to read it as {now}"
        ),
        None => write!(
            formatter,
            "column {column} of {table} is no longer captured, which points to a capture instance re-created \
             under the same name. Restart the connector. If it then reports a gap, that error says what to do next"
        ),
    }
}

fn write_unsupported_types(
    formatter: &mut fmt::Formatter<'_>,
    table: &str,
    columns: &[(String, String)],
) -> fmt::Result {
    write!(formatter, "table {table} has columns of unsupported types:")?;
    for (column, sql_type) in columns {
        write!(formatter, " {column} ({sql_type})")?;
    }
    Ok(())
}

fn write_table_replaced(
    formatter: &mut fmt::Formatter<'_>,
    table: &str,
    saved_for: Option<&str>,
    capture_instance: &str,
    source_object_id: i32,
) -> fmt::Result {
    write!(
        formatter,
        "table {table} is not the table its saved state belongs to. "
    )?;
    match saved_for {
        Some(saved_for) => write!(
            formatter,
            "That table is now {saved_for} and is still captured, so it can hold changes that were not sent. Add \
             {saved_for} to the tables setting to read them. To give them up, reset the connector's saved state. \
             Every configured table then starts over"
        ),
        None => write!(
            formatter,
            "CDC still lists that table (object_id {source_object_id}, capture instance {capture_instance}), but \
             its name cannot be read. If the login lost access to it, for example through ALTER SCHEMA TRANSFER, \
             it can hold changes that were not sent: restore access and restart. The error then names the table. If \
             it was dropped, its changes after the checkpoint are lost: reset the connector's saved state"
        ),
    }
}

fn write_no_usable_instance(
    formatter: &mut fmt::Formatter<'_>,
    table: &str,
    instances: &[(String, Lsn)],
    next_needed: Option<Lsn>,
) -> fmt::Result {
    match next_needed {
        Some(next_needed) => write!(
            formatter,
            "no capture instance of {table} holds every change after {next_needed}. Instances:"
        )?,
        None => write!(
            formatter,
            "no capture instance of {table} can be read. Instances:"
        )?,
    }
    if instances.is_empty() {
        write!(formatter, " none")?;
    }
    for (name, min_lsn) in instances {
        write!(formatter, " {name} (min {min_lsn})")?;
    }
    // An instance the login cannot read may still hold the changes, so a reset is not the advice.
    if instances.iter().any(|(_, min_lsn)| min_lsn.is_zero()) {
        return write!(
            formatter,
            ". A zero minimum means the instance is gone or the login cannot read its change data, \
             which needs {CHANGE_DATA_ACCESS}"
        );
    }
    if next_needed.is_some() {
        write!(
            formatter,
            ". The changes in between are no longer retained. Reset the connector's saved state. Every \
             configured table then starts over"
        )?;
    }
    Ok(())
}

impl From<tiberius::error::Error> for MssqlError {
    fn from(error: tiberius::error::Error) -> Self {
        match error {
            tiberius::error::Error::Server(token) => Self::Server {
                number: token.code(),
                message: token.message().to_string(),
            },
            tiberius::error::Error::Io { message, .. } => Self::Connect(message),
            tiberius::error::Error::Tls(message) => Self::Connect(format!("TLS: {message}")),
            tiberius::error::Error::Routing { host, port } => Self::Connect(format!(
                "server redirected to {host}:{port}, which is not supported (Azure SQL redirect)"
            )),
            // A bad value is a data problem that holds progress, not a protocol fault.
            error @ (tiberius::error::Error::Utf8
            | tiberius::error::Error::Utf16
            | tiberius::error::Error::Encoding(_)
            | tiberius::error::Error::Conversion(_)) => Self::Decode(error.to_string()),
            // tiberius 0.13 reports an invalid nvarchar as Protocol("nvarchar: invalid UTF-16 sequence").
            tiberius::error::Error::Protocol(message)
                if message.contains("invalid UTF-16") || message.contains("invalid UTF-8") =>
            {
                Self::Decode(message.into_owned())
            }
            other @ (tiberius::error::Error::Protocol(_)
            | tiberius::error::Error::ParseInt(_)
            | tiberius::error::Error::BulkInput(_)) => Self::Protocol(other.to_string()),
        }
    }
}

impl From<InvalidLsnLength> for MssqlError {
    fn from(error: InvalidLsnLength) -> Self {
        Self::Protocol(format!("LSN: {error}"))
    }
}

impl From<MssqlError> for iggy_connector_sdk::Error {
    fn from(error: MssqlError) -> Self {
        match error {
            MssqlError::Conversion { .. }
            | MssqlError::Encoding(_)
            | MssqlError::Decode(_)
            | MssqlError::Undecodable { .. }
            | MssqlError::PayloadTooLarge { .. } => Self::Serialization(error.to_string()),
            MssqlError::Connect(_)
            | MssqlError::Timeout(_)
            | MssqlError::Server { .. }
            | MssqlError::Protocol(_)
            | MssqlError::CdcNotEnabled { .. }
            | MssqlError::TableNotFound { .. }
            | MssqlError::TableNotCaptured { .. }
            | MssqlError::TableReplaced { .. }
            | MssqlError::SavedTableGone { .. }
            | MssqlError::DuplicateTable { .. }
            | MssqlError::UnsupportedType { .. }
            | MssqlError::OnlyComputedColumns { .. }
            | MssqlError::NoUsableInstance { .. }
            | MssqlError::ColumnChanged { .. }
            | MssqlError::InstanceMissing { .. }
            | MssqlError::InstanceUnreadable { .. }
            | MssqlError::EarlierInstanceUnreadable { .. }
            | MssqlError::LsnGap { .. }
            | MssqlError::DatabaseChanged { .. }
            | MssqlError::MissingMetadata(_)
            | MssqlError::MissingRows { .. } => Self::Connection(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lsn::test_support::lsn;

    fn lsn_gap(found: GapFound) -> MssqlError {
        MssqlError::LsnGap {
            table: "dbo.users".to_string(),
            next_needed: Lsn::ZERO,
            min_lsn: Lsn::MAX,
            found,
        }
    }

    fn server(number: u32) -> MssqlError {
        MssqlError::Server {
            number,
            message: "message".to_string(),
        }
    }

    fn column_changed(now: Option<&str>) -> String {
        MssqlError::ColumnChanged {
            table: "dbo.users".to_string(),
            column: "balance".to_string(),
            was: "money".to_string(),
            now: now.map(str::to_string),
        }
        .to_string()
    }

    #[test]
    fn given_column_with_new_type_should_name_both_types() {
        assert_eq!(
            column_changed(Some("decimal")),
            "column balance of dbo.users changed from money to decimal, and the running source would read it wrong. \
             Restart the connector to read it as decimal"
        );
    }

    #[test]
    fn given_column_no_longer_captured_should_say_so() {
        assert_eq!(
            column_changed(None),
            "column balance of dbo.users is no longer captured, which points to a capture instance re-created \
             under the same name. Restart the connector. If it then reports a gap, that error says what to do next"
        );
    }

    #[test]
    fn given_conversion_error_should_map_to_serialization() {
        let error = MssqlError::Conversion {
            table: "dbo.users".to_string(),
            column: "balance".to_string(),
            position: Position::start_of(Lsn::ZERO),
            reason: ConversionError::InvalidNumeric,
        };

        assert!(matches!(
            iggy_connector_sdk::Error::from(error),
            iggy_connector_sdk::Error::Serialization(_)
        ));
    }

    #[test]
    fn given_server_error_should_map_to_connection() {
        assert!(matches!(
            iggy_connector_sdk::Error::from(server(1205)),
            iggy_connector_sdk::Error::Connection(_)
        ));
    }

    #[test]
    fn given_io_protocol_or_timeout_should_break_connection() {
        assert!(MssqlError::Connect("reset".to_string()).breaks_connection());
        assert!(MssqlError::Protocol("bad token".to_string()).breaks_connection());
        assert!(MssqlError::Timeout(Duration::from_secs(30)).breaks_connection());
        assert!(!server(1205).breaks_connection());
    }

    #[test]
    fn given_replaced_table_should_name_the_original_and_the_ways_out() {
        let error = MssqlError::TableReplaced {
            table: "dbo.orders".to_string(),
            saved_for: Some("dbo.orders_old".to_string()),
            capture_instance: "dbo_orders".to_string(),
            source_object_id: 7,
        };

        let message = error.to_string();
        assert!(message.starts_with(
            "table dbo.orders is not the table its saved state belongs to. That table is now dbo.orders_old"
        ));
        assert!(message.contains("Add dbo.orders_old to the tables setting to read them"));
        assert!(message.ends_with(
            "To give them up, reset the connector's saved state. Every configured table then starts over"
        ));
    }

    #[test]
    fn given_replaced_table_the_login_cannot_see_should_name_its_instance_and_both_causes() {
        let error = MssqlError::TableReplaced {
            table: "dbo.orders".to_string(),
            saved_for: None,
            capture_instance: "dbo_orders".to_string(),
            source_object_id: 7,
        };

        let message = error.to_string();
        assert!(message.contains(
            "CDC still lists that table (object_id 7, capture instance dbo_orders), but its name cannot be read"
        ));
        assert!(message.contains("restore access and restart. The error then names the table"));
        assert!(message.ends_with(
            "If it was dropped, its changes after the checkpoint are lost: reset the connector's saved state"
        ));
    }

    #[test]
    fn given_no_instance_covering_the_checkpoint_should_say_to_reset_the_saved_state() {
        let error = MssqlError::NoUsableInstance {
            table: "dbo.orders".to_string(),
            instances: vec![("dbo_orders_v2".to_string(), lsn(9))],
            next_needed: Some(lsn(5)),
        };

        let message = error.to_string();
        assert!(message.starts_with("no capture instance of dbo.orders holds every change after"));
        assert!(message.ends_with(
            "The changes in between are no longer retained. Reset the connector's saved state. Every \
             configured table then starts over"
        ));
    }

    #[test]
    fn given_zero_minimum_with_a_checkpoint_should_explain_access_and_not_say_to_reset() {
        let only_unreadable = MssqlError::NoUsableInstance {
            table: "dbo.orders".to_string(),
            instances: vec![("dbo_orders".to_string(), Lsn::ZERO)],
            next_needed: Some(lsn(5)),
        };
        let mixed = MssqlError::NoUsableInstance {
            table: "dbo.orders".to_string(),
            instances: vec![
                ("dbo_orders_v2".to_string(), lsn(9)),
                ("dbo_orders".to_string(), Lsn::ZERO),
            ],
            next_needed: Some(lsn(5)),
        };

        for message in [only_unreadable.to_string(), mixed.to_string()] {
            assert!(message.contains("membership in the instance's gating role"));
            assert!(!message.contains("Reset the connector's saved state"));
        }
    }

    #[test]
    fn given_uncaptured_table_should_say_to_reset_only_with_saved_state() {
        let error = |has_saved_state| MssqlError::TableNotCaptured {
            table: "dbo.orders".to_string(),
            has_saved_state,
        };

        assert!(error(true).to_string().ends_with(
            "so then reset the connector's saved state. Every configured table then starts over"
        ));
        assert!(
            error(false)
                .to_string()
                .ends_with("pass a free name as @capture_instance")
        );
    }

    #[test]
    fn given_saved_table_gone_should_name_the_loss_and_the_reset() {
        let error = MssqlError::SavedTableGone {
            table: "dbo.orders".to_string(),
            next_needed: lsn(5),
        };

        let message = error.to_string();
        assert!(message.starts_with(
            "table dbo.orders is not the table its saved state belongs to. That table no longer has a capture \
             instance"
        ));
        assert!(message.contains("it was dropped, or CDC was disabled on it"));
        assert!(message.contains(&format!("Any change it made after {} is lost", lsn(5))));
        assert!(message.ends_with(
            "Reset the connector's saved state. Every configured table then starts over"
        ));
    }

    #[test]
    fn given_only_zero_minimums_should_explain_them() {
        let error = MssqlError::NoUsableInstance {
            table: "dbo.users".to_string(),
            instances: vec![("dbo_users".to_string(), Lsn::ZERO)],
            next_needed: None,
        };

        let message = error.to_string();
        assert!(message.starts_with("no capture instance of dbo.users can be read."));
        assert!(message.contains("the login cannot read its change data"));
        assert!(message.contains("membership in the instance's gating role"));
    }

    #[test]
    fn given_other_database_should_say_to_check_the_connection_before_any_reset() {
        let message = MssqlError::DatabaseChanged {
            cause: DatabaseChange::Identity {
                saved_name: "shop".to_string(),
                saved_fork: Uuid::from_u128(1),
                name: "shop_test".to_string(),
                fork: Uuid::from_u128(2),
            },
        }
        .to_string();

        assert!(message.starts_with(
            "database no longer matches the checkpoint: the checkpoint belongs to database shop (fork \
             00000000-0000-0000-0000-000000000001), but the connection reaches shop_test (fork \
             00000000-0000-0000-0000-000000000002). Check that"
        ));
        assert!(message.contains(
            "only if that database was restored or re-created, or to read another database on purpose"
        ));
        assert!(message.contains(
            "Check that connection_string reaches the database the checkpoint was saved for, and point it back there"
        ));
        assert!(message.contains("Reset the connector's saved state only if"));
        assert!(!message.contains("Reset the connector's saved state to resume"));
    }

    #[test]
    fn given_other_name_on_the_same_fork_should_say_that_renaming_back_keeps_the_checkpoint() {
        let message = MssqlError::DatabaseChanged {
            cause: DatabaseChange::Identity {
                saved_name: "shop".to_string(),
                saved_fork: Uuid::from_u128(1),
                name: "shop_v2".to_string(),
                fork: Uuid::from_u128(1),
            },
        }
        .to_string();

        assert!(message.contains("the checkpoint belongs to database shop (fork"));
        assert!(message.contains("but the connection reaches shop_v2 (fork"));
        assert!(message.contains(
            "The fork is the same, so the database was renamed or the connection reaches a copy of it. \
             Rename it back, or point connection_string back at the original"
        ));
        assert!(message.ends_with(
            "Reset the connector's saved state only to keep the new name or to read the copy on purpose"
        ));
    }

    #[test]
    fn given_checkpoint_above_maximum_should_say_to_check_for_an_older_copy_before_any_reset() {
        let message = MssqlError::DatabaseChanged {
            cause: DatabaseChange::CheckpointAboveMaximum {
                checkpoint: Lsn::MAX,
                max_lsn: Lsn::ZERO,
            },
        }
        .to_string();

        assert!(message.contains(
            "checkpoint 0xFFFFFFFFFFFFFFFFFFFF is above the maximum LSN 0x00000000000000000000"
        ));
        assert!(message.contains("and not an older copy of it"));
        assert!(message.ends_with(
            "Reset the connector's saved state only if the database was restored or rolled back"
        ));
    }

    #[test]
    fn given_state_without_database_should_say_to_reset() {
        let message = MssqlError::DatabaseChanged {
            cause: DatabaseChange::NoSavedIdentity,
        }
        .to_string();

        assert!(message.contains("names no database"));
        assert!(message.ends_with("Reset the connector's saved state to resume"));
    }

    #[test]
    fn given_gap_found_while_running_should_say_to_restart_before_any_reset() {
        let message = lsn_gap(GapFound::WhileRunning).to_string();

        assert!(message.starts_with("changes of dbo.users were cleaned up: next needed LSN"));
        assert!(message.contains("Restart the connector without resetting its saved state"));
        assert!(!message.contains("Reset the connector's saved state to resume"));
    }

    #[test]
    fn given_gap_found_at_startup_should_say_to_reset() {
        let message = lsn_gap(GapFound::AtStartup { unreadable: None }).to_string();

        assert!(message.starts_with("changes of dbo.users were cleaned up: next needed LSN"));
        assert!(message.ends_with("Reset the connector's saved state to resume"));
    }

    #[test]
    fn given_gap_found_at_startup_with_unreadable_instance_should_name_it_and_not_say_to_reset() {
        let message = lsn_gap(GapFound::AtStartup {
            unreadable: Some("dbo_users_v2".to_string()),
        })
        .to_string();

        assert!(message.contains(
            "The login cannot read the change data of capture instance dbo_users_v2, which may still hold them"
        ));
        assert!(message.contains("membership in the instance's gating role"));
        assert!(message.ends_with(
            "Grant the login access and restart the connector before any reset of its saved state"
        ));
        assert!(!message.contains("Reset the connector's saved state to resume"));
    }

    #[test]
    fn given_unreadable_earlier_instance_should_name_both_instances_and_the_access() {
        let error = MssqlError::EarlierInstanceUnreadable {
            table: "dbo.users".to_string(),
            capture_instance: "dbo_users".to_string(),
            chosen: "dbo_users_v2".to_string(),
        };

        let message = error.to_string();
        assert!(message.starts_with(
            "the login cannot read the change data of capture instance dbo_users of dbo.users, which can hold \
             changes that dbo_users_v2 does not."
        ));
        assert!(message.contains(
            "wait until CDC cleanup reaches the start of dbo_users_v2, which takes three to four days with the \
             default retention, or drop dbo_users."
        ));
        assert!(
            message.contains("Waiting and dropping both give up the changes only dbo_users holds")
        );
        assert!(message.contains("membership in the instance's gating role"));
    }

    #[test]
    fn given_utf16_decode_error_should_be_decode() {
        let error = MssqlError::from(tiberius::error::Error::Utf16);

        assert!(matches!(error, MssqlError::Decode(_)));
        assert!(error.breaks_connection());
    }

    #[test]
    fn given_invalid_nvarchar_protocol_error_should_be_decode() {
        let error = MssqlError::from(tiberius::error::Error::Protocol(
            "nvarchar: invalid UTF-16 sequence".into(),
        ));

        assert!(matches!(error, MssqlError::Decode(_)));
    }

    #[test]
    fn given_other_protocol_error_should_stay_protocol() {
        let error = MssqlError::from(tiberius::error::Error::Protocol("bad token".into()));

        assert!(matches!(error, MssqlError::Protocol(_)));
    }

    #[test]
    fn given_undecodable_change_should_report_stuck_position() {
        let after = Position::end_of(Lsn::ZERO);
        let error = MssqlError::Undecodable {
            table: "dbo.orders".to_string(),
            after,
            message: "UTF-16 error".to_string(),
        };

        assert_eq!(error.stuck_position(), Some(after));
    }

    #[test]
    fn given_error_208_should_be_missing_object() {
        assert!(server(208).is_missing_object());
        assert!(!server(313).is_missing_object());
    }
}
