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

use super::config::{CreationPolicy, PayloadFormat, SqliteSinkConfig, TableName};
use super::{init_error, sqlite_error};
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Payload, TopicMetadata};
use rusqlite::types::{ToSqlOutput, Value, ValueRef};
use rusqlite::{Connection, ErrorCode};
use std::fmt::{self, Display};
use std::str::FromStr;

#[derive(Debug)]
pub(super) struct TableSchema {
    table_name: TableName,
    columns: Vec<Column>,
    insert_sql: String,
}

impl TableSchema {
    pub(super) fn new(config: &SqliteSinkConfig) -> Self {
        let columns: Vec<_> = std::iter::once(Column::Id)
            .chain(
                Column::METADATA
                    .into_iter()
                    .filter(|column| column.enabled(config)),
            )
            .chain(std::iter::once(Column::Payload(config.payload_format)))
            .collect();

        let table_name = config.target_table.clone();
        let quoted_table = table_name.quoted();
        let column_names = columns
            .iter()
            .map(Column::definition)
            .map(|column| column.name)
            .collect::<Vec<_>>()
            .join(", ");

        let placeholders = (1..=columns.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");

        let insert_sql =
            format!("INSERT INTO main.{quoted_table} ({column_names}) VALUES ({placeholders})");

        Self {
            table_name,
            columns,
            insert_sql,
        }
    }

    pub(super) fn ensure_table(
        &self,
        connection: &Connection,
        creation: CreationPolicy,
    ) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        match (self.table_exists(connection, Error::InitError)?, creation) {
            (true, _) => Ok(()),
            (false, CreationPolicy::ExistingOnly) => Err(Error::InitError(format!(
                "SQLite table '{table_name}' does not exist and auto_create_table is disabled"
            ))),
            (false, CreationPolicy::CreateTable | CreationPolicy::CreateDbAndTable) => {
                self.create(connection)
            }
        }
    }

    /// `error_kind` wraps a failed SQLite call: an init error at startup, a write error in
    /// `consume`.
    pub(super) fn validate(
        &self,
        connection: &Connection,
        error_kind: fn(String) -> Error,
    ) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        if !self.table_exists(connection, error_kind)? {
            return Err(Error::SchemaMismatch(format!(
                "SQLite target table '{table_name}' does not exist"
            )));
        }

        self.validate_columns(connection, error_kind)?;
        connection.prepare(self.insert_sql()).map_err(|error| {
            let message = format!("Failed to prepare SQLite insert into '{table_name}': {error}");
            if matches!(error, rusqlite::Error::SqlInputError { .. })
                || error.sqlite_error_code() == Some(ErrorCode::Unknown)
            {
                Error::SchemaMismatch(message)
            } else {
                error_kind(message)
            }
        })?;

        Ok(())
    }

    pub(super) fn parameter_count(&self) -> usize {
        self.columns.len()
    }

    pub(super) fn prepare_row<'a>(
        &self,
        mut message: ConsumedMessage,
        topic: &'a TopicMetadata,
        metadata: &MessagesMetadata,
        values: &mut Vec<ToSqlOutput<'a>>,
    ) -> Result<u128, Error> {
        let id = message.id;

        for column in &self.columns {
            values.push(column.prepare_value(&mut message, topic, metadata)?);
        }

        Ok(id)
    }

    pub(super) fn insert_sql(&self) -> &str {
        &self.insert_sql
    }
}

pub(super) fn read_schema_version(connection: &Connection) -> rusqlite::Result<i64> {
    connection
        .prepare_cached("PRAGMA main.schema_version")?
        .query_row([], |row| row.get(0))
}

impl TableSchema {
    fn table_exists(
        &self,
        connection: &Connection,
        error_kind: fn(String) -> Error,
    ) -> Result<bool, Error> {
        let table_name = self.table_name.as_str();
        let mut kind: Option<String> = None;
        connection
            .pragma(Some("main"), "table_list", table_name, |row| {
                kind = Some(row.get(2)?);
                Ok(())
            })
            .map_err(sqlite_error(
                error_kind,
                format_args!("Failed to inspect SQLite target '{table_name}'"),
            ))?;

        match kind.as_deref() {
            Some("table") => Ok(true),
            None => Ok(false),
            Some(kind) => Err(Error::SchemaMismatch(format!(
                "SQLite target '{table_name}' must be an ordinary table, found '{kind}'"
            ))),
        }
    }

    fn create(&self, connection: &Connection) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        let quoted_table = self.table_name.quoted();
        let definitions = self
            .columns
            .iter()
            .map(Column::definition)
            .map(|column| {
                let nullability = if column.not_null { " NOT NULL" } else { "" };
                format!("{} {}{nullability}", column.name, column.declared_type)
            })
            .collect::<Vec<_>>()
            .join(", ");

        let sql = format!("CREATE TABLE IF NOT EXISTS main.{quoted_table} ({definitions})");
        connection
            .execute(&sql, [])
            .map_err(init_error(format_args!(
                "Failed to create SQLite table '{table_name}'"
            )))?;

        Ok(())
    }

    fn validate_columns(
        &self,
        connection: &Connection,
        error_kind: fn(String) -> Error,
    ) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        let mut declared_columns =
            read_declared_columns(connection, table_name).map_err(sqlite_error(
                error_kind,
                format_args!("Failed to read SQLite columns for table '{table_name}'"),
            ))?;

        for definition in self.columns.iter().map(Column::definition) {
            let column = definition.name;
            let expected = definition.declared_type;
            let index = declared_columns
                .iter()
                .position(|actual| actual.name.eq_ignore_ascii_case(column))
                .ok_or_else(|| {
                    Error::SchemaMismatch(format!(
                        "SQLite table '{table_name}' is missing column '{column}'"
                    ))
                })?;

            let actual = declared_columns.swap_remove(index);
            if actual.column_type() != Some(expected) {
                return Err(Error::SchemaMismatch(format!(
                    "SQLite table '{table_name}' column '{column}' must be declared {expected}, found '{}'",
                    actual.declared_type
                )));
            }

            if !actual.writable {
                return Err(Error::SchemaMismatch(format!(
                    "SQLite table '{table_name}' column '{column}' is not writable"
                )));
            }
        }

        // Only disabled metadata columns may remain after matching the INSERT columns.
        for column in declared_columns {
            let Some(metadata) = Column::METADATA
                .iter()
                .map(Column::definition)
                .find(|definition| definition.name.eq_ignore_ascii_case(&column.name))
            else {
                return Err(Error::SchemaMismatch(format!(
                    "SQLite table '{table_name}' contains unsupported column '{}'",
                    column.name
                )));
            };

            if !column.writable
                || !column.can_omit_as_null
                || column.column_type() != Some(metadata.declared_type)
            {
                return Err(Error::SchemaMismatch(format!(
                    "SQLite table '{table_name}' omitted metadata column '{}' must be a writable, nullable {} column without a default or primary key",
                    column.name, metadata.declared_type
                )));
            }
        }

        Ok(())
    }
}

#[derive(Clone, Copy)]
struct ColumnDefinition {
    name: &'static str,
    declared_type: ColumnType,
    not_null: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnType {
    Integer,
    Text,
    Blob,
}

#[derive(Debug)]
struct UnknownColumnType;

#[derive(Debug)]
enum Column {
    Id,
    Offset,
    Timestamp,
    Stream,
    Topic,
    PartitionId,
    Checksum,
    OriginTimestamp,
    Payload(PayloadFormat),
}

impl Column {
    const METADATA: [Self; 7] = [
        Self::Offset,
        Self::Timestamp,
        Self::Stream,
        Self::Topic,
        Self::PartitionId,
        Self::Checksum,
        Self::OriginTimestamp,
    ];

    fn enabled(&self, config: &SqliteSinkConfig) -> bool {
        match self {
            Self::Id | Self::Payload(_) => true,
            Self::Offset | Self::Timestamp | Self::Stream | Self::Topic | Self::PartitionId => {
                config.include_metadata
            }
            Self::Checksum => config.include_checksum,
            Self::OriginTimestamp => config.include_origin_timestamp,
        }
    }

    fn definition(&self) -> ColumnDefinition {
        let (name, declared_type) = match self {
            Self::Id => ("id", ColumnType::Text),
            Self::Offset => ("iggy_offset", ColumnType::Integer),
            Self::Timestamp => ("iggy_timestamp", ColumnType::Integer),
            Self::Stream => ("iggy_stream", ColumnType::Text),
            Self::Topic => ("iggy_topic", ColumnType::Text),
            Self::PartitionId => ("iggy_partition_id", ColumnType::Integer),
            Self::Checksum => ("iggy_checksum", ColumnType::Integer),
            Self::OriginTimestamp => ("iggy_origin_timestamp", ColumnType::Integer),
            Self::Payload(format) => ("payload", ColumnType::from(*format)),
        };
        ColumnDefinition {
            name,
            declared_type,
            not_null: matches!(self, Self::Id | Self::Payload(_)),
        }
    }

    fn prepare_value<'a>(
        &self,
        message: &mut ConsumedMessage,
        topic: &'a TopicMetadata,
        metadata: &MessagesMetadata,
    ) -> Result<ToSqlOutput<'a>, Error> {
        let id = message.id;
        Ok(match self {
            Self::Id => ToSqlOutput::Owned(Value::Text(id.to_string())),
            Self::Offset => checked_sqlite_integer(self, message.offset, id)?,
            Self::Timestamp => checked_sqlite_integer(self, message.timestamp, id)?,
            Self::Stream => ToSqlOutput::Borrowed(ValueRef::Text(topic.stream.as_bytes())),
            Self::Topic => ToSqlOutput::Borrowed(ValueRef::Text(topic.topic.as_bytes())),
            Self::PartitionId => {
                ToSqlOutput::Owned(Value::Integer(i64::from(metadata.partition_id)))
            }
            Self::Checksum => ToSqlOutput::Owned(Value::Integer(message.checksum.cast_signed())),
            Self::OriginTimestamp => checked_sqlite_integer(self, message.origin_timestamp, id)?,
            Self::Payload(format) => {
                // This row owns the message. Move its payload buffer into SQLite's value.
                let payload = std::mem::replace(&mut message.payload, Payload::Raw(Vec::new()));
                ToSqlOutput::Owned(sqlite_payload(*format, payload, id)?)
            }
        })
    }
}

impl ColumnType {
    const ALL: [Self; 3] = [Self::Integer, Self::Text, Self::Blob];

    fn as_str(self) -> &'static str {
        match self {
            Self::Integer => "INTEGER",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
        }
    }
}

impl Display for ColumnType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

// SQLite compares declared types case-insensitively, so the narrowing does too.
impl FromStr for ColumnType {
    type Err = UnknownColumnType;

    fn from_str(declared: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|column_type| declared.eq_ignore_ascii_case(column_type.as_str()))
            .ok_or(UnknownColumnType)
    }
}

impl From<PayloadFormat> for ColumnType {
    fn from(format: PayloadFormat) -> Self {
        match format {
            PayloadFormat::Blob => Self::Blob,
            PayloadFormat::Json | PayloadFormat::Text => Self::Text,
        }
    }
}

struct DeclaredColumn {
    name: String,
    declared_type: String,
    writable: bool,
    can_omit_as_null: bool,
}

impl DeclaredColumn {
    fn column_type(&self) -> Option<ColumnType> {
        self.declared_type.parse().ok()
    }
}

fn read_declared_columns(
    connection: &Connection,
    table_name: &str,
) -> rusqlite::Result<Vec<DeclaredColumn>> {
    let mut columns = Vec::new();
    connection.pragma(Some("main"), "table_xinfo", table_name, |row| {
        columns.push(DeclaredColumn {
            name: row.get(1)?,
            declared_type: row.get(2)?,
            can_omit_as_null: !row.get::<_, bool>(3)?
                && matches!(row.get_ref(4)?, ValueRef::Null)
                && row.get::<_, i32>(5)? == 0,
            writable: row.get::<_, i32>(6)? == 0,
        });
        Ok(())
    })?;

    Ok(columns)
}

fn checked_sqlite_integer(
    column: &Column,
    value: u64,
    id: u128,
) -> Result<ToSqlOutput<'static>, Error> {
    let integer = i64::try_from(value).map_err(|_| {
        let name = column.definition().name;
        Error::InvalidRecordValue(format!(
            "SQLite column {name} exceeds the INTEGER range for message {id}: {value}"
        ))
    })?;

    Ok(ToSqlOutput::Owned(Value::Integer(integer)))
}

fn sqlite_payload(format: PayloadFormat, payload: Payload, id: u128) -> Result<Value, Error> {
    match format {
        PayloadFormat::Blob => Ok(Value::Blob(payload.try_into_vec()?)),
        PayloadFormat::Text => utf8_text(payload, id).map(Value::Text),
        PayloadFormat::Json => {
            // A `Payload::Json` was parsed by the stream decoder, so only other variants need the check.
            let already_parsed = matches!(payload, Payload::Json(_));
            let text = utf8_text(payload, id)?;
            if !already_parsed {
                serde_json::from_str::<&serde_json::value::RawValue>(&text).map_err(|error| {
                    Error::InvalidRecordValue(format!(
                        "Invalid JSON payload for message {id}: {error}"
                    ))
                })?;
            }
            Ok(Value::Text(text))
        }
    }
}

fn utf8_text(payload: Payload, id: u128) -> Result<String, Error> {
    String::from_utf8(payload.try_into_vec()?).map_err(|error| {
        Error::InvalidRecordValue(format!("Invalid UTF-8 payload for message {id}: {error}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_declared_type_in_any_case_when_parsing_should_find_the_column_type() {
        for (declared, expected) in [
            ("TEXT", ColumnType::Text),
            ("text", ColumnType::Text),
            ("Integer", ColumnType::Integer),
            ("blob", ColumnType::Blob),
        ] {
            assert_eq!(
                declared.parse::<ColumnType>().ok(),
                Some(expected),
                "{declared}"
            );
        }
        assert!("NUMERIC".parse::<ColumnType>().is_err());
    }
}
