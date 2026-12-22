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

use crate::encode::{ChangeRow, InstanceRows, OPERATION_UPDATE_BEFORE, column_value};
use crate::error::{ConversionError, MssqlError};
use crate::lsn::{Lsn, Position};
use crate::table::{TableName, quote_identifier};
use chrono::{DateTime, FixedOffset};
use std::collections::HashMap;
use std::fmt::Write;
use std::time::Duration;
use tiberius::{Client, Config, Row, ToSql};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use uuid::Uuid;

const ROW_METADATA_COLUMNS: usize = 5;
// SQL Server takes at most 2,100 parameters per request. These queries bind one per name, and
// sp_executesql adds @stmt and @params.
const MAX_NAMES_PER_QUERY: usize = 2000;
/// The rows of every result set of a batch, in order, moved out of the driver's result sets.
type BatchRows = std::iter::Flatten<std::vec::IntoIter<Vec<Row>>>;
// Through the last position of the batch. The seek already ends at @P2, so this only filters
// rows of that one transaction. ISNULL keeps a NULL command id visible, so reading it fails loudly.
const UP_TO_THROUGH: &str = "(changes.__$start_lsn < @P2 OR \
     ISNULL(changes.__$command_id, 0) < @P6 OR \
     (ISNULL(changes.__$command_id, 0) = @P6 AND changes.__$seqval <= @P7))";
/// `change_keys` selects `__$command_id` after the start LSN and seqval.
const KEY_COMMAND_ID_COLUMN: usize = 2;
const UNKNOWN_BUILT_IN_FUNCTION: u32 = 195;
// From the `times` join, with the offset of that local time, so changes before a DST switch stay correct.
// In the hour that repeats when clocks go back, both occurrences get the pre-switch offset.
const COMMIT_TIME_BY_ZONE: &str = "times.tran_end_time AT TIME ZONE CURRENT_TIMEZONE_ID()";
// Pre-2022 servers lack CURRENT_TIMEZONE_ID() and get today's offset. Untested: the tests run SQL Server 2022.
const COMMIT_TIME_BY_CURRENT_OFFSET: &str =
    "TODATETIMEOFFSET(times.tran_end_time, DATEPART(TZOFFSET, SYSDATETIMEOFFSET()))";

pub struct CdcClient {
    client: Client<Compat<TcpStream>>,
    query_timeout: Duration,
    commit_time: &'static str,
}

/// A capture instance by name, with the table it has to belong to. Once an instance is dropped,
/// another table can take its name.
#[derive(Debug, Clone, Copy)]
pub struct InstanceRef<'a> {
    pub(crate) name: &'a str,
    pub(crate) source_object_id: i32,
}

/// A table that `cdc.change_tables` still lists a capture instance for.
#[derive(Debug)]
pub struct TrackedTable {
    pub(crate) capture_instance: String,
    /// `None` when the login cannot see the table, or it was dropped and the capture job has not
    /// read the drop yet. Until then a dropped table stays listed.
    pub(crate) name: Option<TableName>,
}

/// A capture instance as listed by `cdc.change_tables`, before its column types are checked.
#[derive(Debug)]
pub struct DiscoveredInstance {
    pub(crate) name: String,
    /// The captured table. It survives a rename.
    pub(crate) source_object_id: i32,
    pub(crate) columns: Vec<CapturedColumn>,
}

/// A capture instance the connector reads from.
#[derive(Debug)]
pub struct CaptureInstance {
    pub(crate) name: String,
    /// Canonical names from SQL Server, not the configured string.
    pub(crate) table: TableName,
    /// `schema.table`, the key of this table in the saved state.
    pub(crate) key: String,
    /// The table's `object_id`. Message ids hash it, so they survive a rename.
    pub(crate) source_object_id: i32,
    pub(crate) columns: Vec<CapturedColumn>,
    /// Precomputed select list with per-type casts.
    pub(crate) select_list: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedColumn {
    pub(crate) name: String,
    pub(crate) ordinal: u16,
    pub(crate) sql_type: String,
    /// Unchanged values are NULL in update before images.
    pub(crate) is_lob: bool,
    /// text, ntext and image: always NULL in delete and before image rows.
    pub(crate) is_legacy_lob: bool,
}

/// What `cdc.change_tables` lists for an instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedLsns {
    /// Zero when the login cannot read the instance's change data, or SQL Server has set neither
    /// the minimum nor the start.
    pub(crate) min_lsn: Lsn,
    /// Where the change table starts. Cleanup moves it, and the login reads it without the gating
    /// role. `None` while SQL Server has not set it.
    pub(crate) start_lsn: Option<Lsn>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeKey {
    pub(crate) position: Position,
    pub(crate) instance: usize,
}

impl ListedLsns {
    pub(crate) fn is_readable(&self) -> bool {
        !self.min_lsn.is_zero()
    }
}

impl CaptureInstance {
    /// Fails with `UnsupportedType` when a captured column has no JSON mapping, and with
    /// `OnlyComputedColumns` when no column is left to read.
    pub(crate) fn new(
        discovered: DiscoveredInstance,
        table: TableName,
    ) -> Result<Self, MssqlError> {
        // An empty select list would make the row query invalid.
        if discovered.columns.is_empty() {
            return Err(MssqlError::OnlyComputedColumns {
                table: table.to_string(),
                capture_instance: discovered.name,
            });
        }
        let select_list =
            select_list(&discovered.columns).map_err(|columns| MssqlError::UnsupportedType {
                table: table.to_string(),
                columns,
            })?;
        Ok(Self {
            name: discovered.name,
            key: table.to_string(),
            table,
            source_object_id: discovered.source_object_id,
            columns: discovered.columns,
            select_list,
        })
    }
}

impl CapturedColumn {
    pub(crate) fn new(name: String, ordinal: u16, sql_type: String, max_length: i16) -> Self {
        let is_legacy_lob = matches!(sql_type.as_str(), "text" | "ntext" | "image");
        Self {
            is_lob: is_legacy_lob || max_length == -1,
            is_legacy_lob,
            name,
            ordinal,
            sql_type,
        }
    }

    /// True when rows of `current` can be read with what was planned for this column: the same
    /// cast and the same LOB handling. A change such as `int` to `bigint` reads the same.
    pub(crate) fn reads_like(&self, current: &Self) -> bool {
        self.is_lob == current.is_lob
            && self.is_legacy_lob == current.is_legacy_lob
            && self.select_expression() == current.select_expression()
    }

    /// The type as an error names it, with `(max)` where the length decides how it is read.
    pub(crate) fn type_label(&self) -> String {
        let sized = matches!(self.sql_type.as_str(), "varchar" | "nvarchar" | "varbinary");
        if self.is_lob && sized {
            format!("{}(max)", self.sql_type)
        } else {
            self.sql_type.clone()
        }
    }

    /// The `changes`-qualified select expression, or `None` for a type outside the type table.
    pub(crate) fn select_expression(&self) -> Option<String> {
        let quoted = quote_identifier(&self.name);
        let column = format!("changes.{quoted}");
        let expression = match self.sql_type.as_str() {
            "money" | "smallmoney" => format!("CAST({column} AS DECIMAL(19, 4)) AS {quoted}"),
            "geography" | "geometry" | "hierarchyid" => {
                format!("CAST({column} AS VARBINARY(MAX)) AS {quoted}")
            }
            "tinyint" | "smallint" | "int" | "bigint" | "bit" | "decimal" | "numeric" | "real"
            | "float" | "char" | "varchar" | "nchar" | "nvarchar" | "text" | "ntext" | "date"
            | "time" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset"
            | "uniqueidentifier" | "binary" | "varbinary" | "image" | "timestamp"
            | "rowversion" | "xml" => format!("{column} AS {quoted}"),
            _ => return None,
        };
        Some(expression)
    }
}

/// From the first four values of a row: name, ordinal, type and `max_length`. The last two come
/// from the change table's own column, so a row without them is an error, not a guess.
impl TryFrom<&Row> for CapturedColumn {
    type Error = MssqlError;

    fn try_from(row: &Row) -> Result<Self, Self::Error> {
        let name = row
            .try_get::<&str, _>(0)?
            .ok_or(MssqlError::MissingMetadata(
                "cdc.captured_columns.column_name",
            ))?;
        let ordinal = row
            .try_get::<i32, _>(1)?
            .and_then(|ordinal| u16::try_from(ordinal).ok())
            .ok_or(MssqlError::MissingMetadata(
                "cdc.captured_columns.column_ordinal",
            ))?;
        let sql_type = row
            .try_get::<&str, _>(2)?
            .ok_or(MssqlError::MissingMetadata(
                "sys.columns.user_type_id of a change table",
            ))?;
        let max_length = row
            .try_get::<i16, _>(3)?
            .ok_or(MssqlError::MissingMetadata(
                "sys.columns.max_length of a change table",
            ))?;
        Ok(Self::new(
            name.to_string(),
            ordinal,
            sql_type.to_lowercase(),
            max_length,
        ))
    }
}

/// Builds the select list, or returns every `(column, type)` that is not supported.
fn select_list(columns: &[CapturedColumn]) -> Result<String, Vec<(String, String)>> {
    let mut expressions = Vec::with_capacity(columns.len());
    let mut unsupported = Vec::new();
    for column in columns {
        match column.select_expression() {
            Some(expression) => expressions.push(expression),
            None => unsupported.push((column.name.clone(), column.sql_type.clone())),
        }
    }
    if !unsupported.is_empty() {
        return Err(unsupported);
    }
    Ok(expressions.join(", "))
}

impl CdcClient {
    pub(crate) async fn connect(
        config: &Config,
        query_timeout: Duration,
    ) -> Result<Self, MssqlError> {
        let connect = async {
            let tcp = TcpStream::connect(config.get_addr())
                .await
                .map_err(|error| MssqlError::Connect(error.to_string()))?;
            tcp.set_nodelay(true)
                .map_err(|error| MssqlError::Connect(error.to_string()))?;
            // The tiberius handshake future is about 17 KB, and every caller's future would embed it.
            Box::pin(Client::connect(config.clone(), tcp.compat_write()))
                .await
                .map_err(MssqlError::from)
        };
        let client = timeout(query_timeout, connect).await.map_err(|_| {
            MssqlError::Connect(format!(
                "timed out after {} (query_timeout)",
                humantime::format_duration(query_timeout)
            ))
        })??;
        let mut connected = Self {
            client,
            query_timeout,
            commit_time: COMMIT_TIME_BY_ZONE,
        };
        match connected.rows("SELECT CURRENT_TIMEZONE_ID()", &[]).await {
            Ok(_) => {}
            Err(MssqlError::Server { number, .. }) if number == UNKNOWN_BUILT_IN_FUNCTION => {
                connected.commit_time = COMMIT_TIME_BY_CURRENT_OFFSET;
            }
            Err(error) => return Err(error),
        }
        Ok(connected)
    }

    /// False when the server lacks `CURRENT_TIMEZONE_ID()`, so commit times get today's offset.
    pub(crate) fn has_time_zone_support(&self) -> bool {
        self.commit_time == COMMIT_TIME_BY_ZONE
    }

    /// The database name and its `recovery_fork_guid`.
    pub(crate) async fn database(&mut self) -> Result<(String, Uuid), MssqlError> {
        let row = self
            .single_row(
                "SELECT DB_NAME(), recovery_fork_guid FROM sys.database_recovery_status WHERE database_id = DB_ID()",
                &[],
            )
            .await?
            .ok_or(MssqlError::MissingMetadata(
                "sys.database_recovery_status for the current database",
            ))?;
        let name = row
            .try_get::<&str, _>(0)?
            .ok_or(MssqlError::MissingMetadata("DB_NAME()"))?
            .to_string();
        let fork = row
            .try_get::<Uuid, _>(1)?
            .ok_or(MssqlError::MissingMetadata("recovery_fork_guid"))?;
        Ok((name, fork))
    }

    pub(crate) async fn check_cdc_enabled(&mut self, database: &str) -> Result<(), MssqlError> {
        let row = self
            .single_row(
                "SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()",
                &[],
            )
            .await?
            .ok_or(MssqlError::MissingMetadata("sys.databases.is_cdc_enabled"))?;
        let enabled = row.try_get::<bool, _>(0)?.unwrap_or(false);
        if !enabled {
            return Err(MssqlError::CdcNotEnabled {
                database: database.to_string(),
            });
        }
        Ok(())
    }

    /// Canonical schema and table names, or `TableNotFound`.
    pub(crate) async fn resolve_table(
        &mut self,
        table: &TableName,
    ) -> Result<TableName, MssqlError> {
        let quoted = table.quoted();
        let row = self
            .single_row(
                "SELECT OBJECT_SCHEMA_NAME(OBJECT_ID(@P1)), OBJECT_NAME(OBJECT_ID(@P1))",
                &[&quoted],
            )
            .await?;
        let not_found = || MssqlError::TableNotFound {
            table: table.to_string(),
        };
        let row = row.ok_or_else(not_found)?;
        let schema = row.try_get::<&str, _>(0)?.ok_or_else(not_found)?;
        let name = row.try_get::<&str, _>(1)?.ok_or_else(not_found)?;
        Ok(TableName::new(schema, name))
    }

    /// The `object_id` the table name resolves to now.
    pub(crate) async fn object_id(&mut self, table: &TableName) -> Result<Option<i32>, MssqlError> {
        let quoted = table.quoted();
        let row = self.single_row("SELECT OBJECT_ID(@P1)", &[&quoted]).await?;
        Ok(match row {
            Some(row) => row.try_get::<i32, _>(0)?,
            None => None,
        })
    }

    /// The table with this `object_id`, while `cdc.change_tables` lists a capture instance for it.
    pub(crate) async fn tracked_table(
        &mut self,
        source_object_id: i32,
    ) -> Result<Option<TrackedTable>, MssqlError> {
        let row = self
            .single_row(
                "SELECT TOP (1) capture_instance, OBJECT_SCHEMA_NAME(source_object_id), OBJECT_NAME(source_object_id) \
                 FROM cdc.change_tables WHERE source_object_id = @P1 ORDER BY create_date",
                &[&source_object_id],
            )
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let capture_instance = row
            .try_get::<&str, _>(0)?
            .ok_or(MssqlError::MissingMetadata(
                "cdc.change_tables.capture_instance",
            ))?
            .to_string();
        let schema = row.try_get::<&str, _>(1)?;
        let table = row.try_get::<&str, _>(2)?;
        Ok(Some(TrackedTable {
            capture_instance,
            name: schema
                .zip(table)
                .map(|(schema, table)| TableName::new(schema, table)),
        }))
    }

    /// Every capture instance of the table, newest first, with its captured columns.
    pub(crate) async fn capture_instances(
        &mut self,
        table: &TableName,
    ) -> Result<Vec<DiscoveredInstance>, MssqlError> {
        let quoted = table.quoted();
        let rows = self
            .rows(
                "SELECT capture_instance, source_object_id FROM cdc.change_tables \
                 WHERE source_object_id = OBJECT_ID(@P1) ORDER BY create_date DESC, object_id DESC",
                &[&quoted],
            )
            .await?;
        let mut instances = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row
                .try_get::<&str, _>(0)?
                .ok_or(MssqlError::MissingMetadata(
                    "cdc.change_tables.capture_instance",
                ))?
                .to_string();
            let source_object_id = row
                .try_get::<i32, _>(1)?
                .ok_or(MssqlError::MissingMetadata(
                    "cdc.change_tables.source_object_id",
                ))?;
            instances.push((name, source_object_id));
        }

        let listed: Vec<InstanceRef<'_>> = instances
            .iter()
            .map(|(name, source_object_id)| InstanceRef {
                name,
                source_object_id: *source_object_id,
            })
            .collect();
        let columns = self.captured_columns(&listed).await?;
        Ok(instances
            .into_iter()
            .zip(columns)
            .map(|((name, source_object_id), columns)| DiscoveredInstance {
                name,
                source_object_id,
                columns,
            })
            .collect())
    }

    /// The minimum of each instance, in the given order. Zero when the instance is gone, its name
    /// now belongs to another table, or the login cannot read its change data.
    pub(crate) async fn min_lsns(
        &mut self,
        capture_instances: &[InstanceRef<'_>],
    ) -> Result<Vec<Lsn>, MssqlError> {
        let listed = self.listed_lsns(capture_instances).await?;
        Ok(listed
            .into_iter()
            .map(|listed| listed.map_or(Lsn::ZERO, |listed| listed.min_lsn))
            .collect())
    }

    /// The minimum and start of each instance, in the given order. `None` when the instance is
    /// gone or its name now belongs to another table. The minimum is zero when it is listed but
    /// the login cannot read its change data.
    pub(crate) async fn listed_lsns(
        &mut self,
        capture_instances: &[InstanceRef<'_>],
    ) -> Result<Vec<Option<ListedLsns>>, MssqlError> {
        let mut listed = Vec::with_capacity(capture_instances.len());
        for chunk in capture_instances.chunks(MAX_NAMES_PER_QUERY) {
            listed.extend(self.chunk_listed_lsns(chunk).await?);
        }
        Ok(listed)
    }

    /// At most `MAX_NAMES_PER_QUERY` names, in one query.
    async fn chunk_listed_lsns(
        &mut self,
        capture_instances: &[InstanceRef<'_>],
    ) -> Result<Vec<Option<ListedLsns>>, MssqlError> {
        let placeholders = placeholders(capture_instances.len());
        // fn_cdc_get_min_lsn returns NULL for the first seconds of a new instance, whose start_lsn
        // is then the minimum. A caller it does not authorize gets zero, which COALESCE keeps.
        let sql = format!(
            "SELECT capture_instance, COALESCE(sys.fn_cdc_get_min_lsn(capture_instance), start_lsn), start_lsn, \
             source_object_id FROM cdc.change_tables WHERE capture_instance IN ({placeholders})"
        );
        let rows = self.rows(&sql, &name_params(capture_instances)).await?;
        let mut listed = vec![None; capture_instances.len()];
        let indexes = index_by_name(capture_instances);
        for row in &rows {
            let name = row
                .try_get::<&str, _>(0)?
                .ok_or(MssqlError::MissingMetadata(
                    "cdc.change_tables.capture_instance",
                ))?;
            let Some(index) = matching_index(&indexes, capture_instances, name, row.try_get(3)?)
            else {
                continue;
            };
            listed[index] = Some(ListedLsns {
                min_lsn: optional_lsn(row, 1)?.unwrap_or(Lsn::ZERO),
                start_lsn: optional_lsn(row, 2)?,
            });
        }
        Ok(listed)
    }

    /// `None` on a CDC database that has no changes yet.
    pub(crate) async fn max_lsn(&mut self) -> Result<Option<Lsn>, MssqlError> {
        let Some(row) = self
            .single_row("SELECT sys.fn_cdc_get_max_lsn()", &[])
            .await?
        else {
            return Ok(None);
        };
        optional_lsn(&row, 0)
    }

    /// Seconds since the transaction at `lsn` committed, by the server's clock.
    pub(crate) async fn lsn_age_seconds(&mut self, lsn: Lsn) -> Result<Option<i64>, MssqlError> {
        let row = self
            .single_row(
                "SELECT DATEDIFF_BIG(SECOND, sys.fn_cdc_map_lsn_to_time(@P1), GETDATE())",
                &[&lsn.as_bytes()],
            )
            .await?;
        match row {
            Some(row) => Ok(row.try_get::<i64, _>(0)?),
            None => Ok(None),
        }
    }

    /// Keys after `from` up to `to`, at least `limit` of them when that many exist, ending on a whole group.
    pub(crate) async fn change_keys(
        &mut self,
        instance: &CaptureInstance,
        instance_index: usize,
        from: Position,
        to: Lsn,
        limit: usize,
    ) -> Result<Vec<ChangeKey>, MssqlError> {
        if from.start_lsn > to {
            return Ok(Vec::new());
        }
        let table = change_table(&instance.name);
        let rows = self
            .rows_after(AfterRange::of(from), from, to, limit, &[], |range| {
                format!(
                    "SELECT TOP (@left) WITH TIES changes.__$start_lsn, changes.__$seqval, changes.__$command_id \
                     FROM cdc.{table} AS changes WITH (NOLOCK) \
                     WHERE changes.__$operation IN (1, 2, 3, 4) AND {range} \
                     ORDER BY changes.__$start_lsn, changes.__$command_id, changes.__$seqval"
                )
            })
            .await?;
        rows.map(|row| {
            Ok(ChangeKey {
                position: read_position(&row, KEY_COMMAND_ID_COLUMN, instance)?,
                instance: instance_index,
            })
        })
        .collect()
    }

    /// The full rows after `from` up to and including `through`, as many as `expected` counts.
    pub(crate) async fn change_rows(
        &mut self,
        instance: &CaptureInstance,
        instance_index: usize,
        from: Position,
        through: Position,
        expected: InstanceRows,
    ) -> Result<Vec<ChangeRow>, MssqlError> {
        // The keys show where the rows begin, so the ranges before that are not queried.
        let first = AfterRange::holding(from, expected.first);
        let ranges = AfterRange::of(from).skip_while(|range| *range < first);
        let table = change_table(&instance.name);
        let commit_time = self.commit_time;
        let columns = &instance.select_list;
        let rows = self
            .rows_after(
                ranges,
                from,
                through.start_lsn,
                // The keys were counted in the same bounds, and rows up to the committed max LSN
                // are complete, so there are never more rows than keys. Cleanup can leave fewer,
                // which the minimum check after the queries reports as a gap. The TOP is what
                // ends the seek inside a large transaction instead of at its end.
                expected.count,
                &[&through.command_id, &through.seqval.as_bytes()],
                |range| {
                    // The command id comes last, so the captured columns keep their indexes after the metadata.
                    format!(
                        "SELECT TOP (@left) changes.__$start_lsn, changes.__$seqval, changes.__$operation, changes.__$update_mask, \
                         {commit_time}, \
                         {columns}, \
                         changes.__$command_id \
                         FROM cdc.{table} AS changes WITH (NOLOCK) \
                         LEFT JOIN cdc.lsn_time_mapping AS times ON times.start_lsn = changes.__$start_lsn \
                         WHERE changes.__$operation IN (1, 2, 3, 4) AND {range} AND {UP_TO_THROUGH} \
                         ORDER BY changes.__$start_lsn, changes.__$command_id, changes.__$seqval, changes.__$operation"
                    )
                },
            )
            .await?;
        // Each driver row is consumed, so its strings move into the event instead of being copied.
        rows.map(|row| read_change_row(row, instance, instance_index))
            .collect()
    }

    /// At least `limit` rows after `from` when that many exist. More can come back when `sql` uses
    /// `TOP ... WITH TIES`. `sql` builds the statement of one range from its predicate, with
    /// `TOP (@left)`. The statements bind @P1 to @P4 as `AfterRange` describes, and `extra` from @P6.
    ///
    /// One batch, one round trip. Each range is its own statement, so each seeks to its first row,
    /// and asks only for the rows still missing, so a seek inside a large transaction stops there.
    /// `@left` can drop below zero after a WITH TIES, and a negative TOP is an error, so each later
    /// statement runs only while rows are still missing.
    async fn rows_after(
        &mut self,
        ranges: impl Iterator<Item = AfterRange>,
        from: Position,
        upper: Lsn,
        limit: usize,
        extra: &[&dyn ToSql],
        sql: impl Fn(&str) -> String,
    ) -> Result<BatchRows, MssqlError> {
        // NOLOCK as in fn_cdc_get_all_changes. Every bound is at or below the committed max LSN, so rows up to it are complete.
        let mut batch = String::from("DECLARE @left bigint = @P5;");
        for range in ranges {
            let _written = write!(
                batch,
                " IF @left > 0 BEGIN {}; SET @left -= @@ROWCOUNT; END;",
                sql(range.predicate())
            );
        }
        let from_lsn = from.start_lsn.as_bytes();
        let upper_lsn = upper.as_bytes();
        let from_seqval = from.seqval.as_bytes();
        let limit = row_limit(limit);
        let mut params: Vec<&dyn ToSql> = vec![
            &from_lsn,
            &upper_lsn,
            &from.command_id,
            &from_seqval,
            &limit,
        ];
        params.extend_from_slice(extra);
        self.all_rows(&batch, &params).await
    }

    /// The captured columns of each instance, in the given order. Empty for an instance that is
    /// gone or whose name now belongs to another table.
    ///
    /// The type and length come from the change table, not the source table. SQL Server gives the
    /// change table the new type when a source column is altered, and the change table keeps a
    /// column that the source table dropped.
    pub(crate) async fn captured_columns(
        &mut self,
        capture_instances: &[InstanceRef<'_>],
    ) -> Result<Vec<Vec<CapturedColumn>>, MssqlError> {
        let mut columns = Vec::with_capacity(capture_instances.len());
        for chunk in capture_instances.chunks(MAX_NAMES_PER_QUERY) {
            columns.extend(self.chunk_captured_columns(chunk).await?);
        }
        Ok(columns)
    }

    /// At most `MAX_NAMES_PER_QUERY` names, in one query.
    async fn chunk_captured_columns(
        &mut self,
        capture_instances: &[InstanceRef<'_>],
    ) -> Result<Vec<Vec<CapturedColumn>>, MssqlError> {
        let placeholders = placeholders(capture_instances.len());
        let sql = format!(
            "SELECT cc.column_name, cc.column_ordinal, TYPE_NAME(c.user_type_id), \
             c.max_length, ct.capture_instance, ct.source_object_id \
             FROM cdc.captured_columns cc \
             JOIN cdc.change_tables ct ON ct.object_id = cc.object_id \
             LEFT JOIN sys.columns c ON c.object_id = cc.object_id AND c.name = cc.column_name \
             WHERE ct.capture_instance IN ({placeholders}) AND cc.is_computed = 0 \
             ORDER BY cc.column_ordinal"
        );
        let rows = self.rows(&sql, &name_params(capture_instances)).await?;
        let mut columns = vec![Vec::new(); capture_instances.len()];
        let indexes = index_by_name(capture_instances);
        for row in &rows {
            let name = row
                .try_get::<&str, _>(4)?
                .ok_or(MssqlError::MissingMetadata(
                    "cdc.change_tables.capture_instance",
                ))?;
            if let Some(index) = matching_index(&indexes, capture_instances, name, row.try_get(5)?)
            {
                columns[index].push(CapturedColumn::try_from(row)?);
            }
        }
        Ok(columns)
    }

    async fn single_row(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Option<Row>, MssqlError> {
        Ok(self.rows(sql, params).await?.into_iter().next())
    }

    async fn rows(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>, MssqlError> {
        let client = &mut self.client;
        let query = async move { client.query(sql, params).await?.into_first_result().await };
        timeout(self.query_timeout, query)
            .await
            .map_err(|_| MssqlError::Timeout(self.query_timeout))?
            .map_err(MssqlError::from)
    }

    /// The rows of every result set of a batch, in order.
    async fn all_rows(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<BatchRows, MssqlError> {
        let client = &mut self.client;
        let query = async move { client.query(sql, params).await?.into_results().await };
        let results = timeout(self.query_timeout, query)
            .await
            .map_err(|_| MssqlError::Timeout(self.query_timeout))??;
        Ok(results.into_iter().flatten())
    }
}

fn optional_lsn(row: &Row, column: usize) -> Result<Option<Lsn>, MssqlError> {
    Ok(row
        .try_get::<&[u8], _>(column)?
        .map(Lsn::try_from)
        .transpose()?)
}

/// `@P1, @P2, ...` for `count` parameters.
fn placeholders(count: usize) -> String {
    (1..=count)
        .map(|index| format!("@P{index}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The names as query parameters, in their order.
fn name_params<'a>(instances: &'a [InstanceRef<'a>]) -> Vec<&'a dyn ToSql> {
    instances
        .iter()
        .map(|instance| &instance.name as &dyn ToSql)
        .collect()
}

/// The index of each name. A repeated name keeps its first index.
fn index_by_name<'a>(instances: &[InstanceRef<'a>]) -> HashMap<&'a str, usize> {
    let mut indexes = HashMap::with_capacity(instances.len());
    for (index, instance) in instances.iter().enumerate() {
        let _: &mut usize = indexes.entry(instance.name).or_insert(index);
    }
    indexes
}

/// The index of the row's instance, unless its name now belongs to another table.
fn matching_index(
    indexes: &HashMap<&str, usize>,
    instances: &[InstanceRef<'_>],
    name: &str,
    source_object_id: Option<i32>,
) -> Option<usize> {
    let index = *indexes.get(name)?;
    (source_object_id == Some(instances[index].source_object_id)).then_some(index)
}

/// One piece of the positions after `from`, in position order.
///
/// T-SQL has no row-value comparison, and an OR across the key columns lets SQL Server seek only
/// on `__$start_lsn`. A resume inside a large transaction would then read it again from its first
/// row on every poll. Each piece is a prefix range of the clustered index
/// (`__$start_lsn`, `__$command_id`, `__$seqval`, `__$operation`), so each query seeks to its first row.
///
/// Every piece binds @P1 to the start LSN of `from`, @P2 to the upper start LSN, @P3 to the
/// command id and @P4 to the seqval of `from`.
/// Declared in position order, so the derived `Ord` is position order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum AfterRange {
    /// Rows with a NULL command id sort first, as command id 0. They are read so that reading
    /// them fails loudly instead of the row being filtered out.
    NullCommand,
    SameCommand,
    LaterCommand,
    LaterLsn,
}

impl AfterRange {
    /// The pieces that can hold rows after `from`. At the end of a transaction, only `LaterLsn`.
    fn of(from: Position) -> impl Iterator<Item = Self> {
        [
            (from.command_id == 0).then_some(Self::NullCommand),
            (from.command_id > 0 && from.seqval < Lsn::MAX).then_some(Self::SameCommand),
            (from.command_id < i32::MAX).then_some(Self::LaterCommand),
            Some(Self::LaterLsn),
        ]
        .into_iter()
        .flatten()
    }

    /// The piece of the positions after `from` that holds `position`, a position after `from`.
    fn holding(from: Position, position: Position) -> Self {
        if position.start_lsn > from.start_lsn {
            Self::LaterLsn
        } else if position.command_id > from.command_id {
            Self::LaterCommand
        } else {
            // A key never has a NULL command id: reading one fails before the cut.
            Self::SameCommand
        }
    }

    const fn predicate(self) -> &'static str {
        match self {
            Self::NullCommand => {
                "changes.__$start_lsn = @P1 AND changes.__$command_id IS NULL AND changes.__$seqval > @P4"
            }
            Self::SameCommand => {
                "changes.__$start_lsn = @P1 AND changes.__$command_id = @P3 AND changes.__$seqval > @P4"
            }
            Self::LaterCommand => "changes.__$start_lsn = @P1 AND changes.__$command_id > @P3",
            Self::LaterLsn => "changes.__$start_lsn > @P1 AND changes.__$start_lsn <= @P2",
        }
    }
}

/// `@left` is a bigint. `batch_size` is a `usize`, so it saturates instead of wrapping.
fn row_limit(rows: usize) -> i64 {
    i64::try_from(rows).unwrap_or(i64::MAX)
}

fn change_table(capture_instance: &str) -> String {
    quote_identifier(&format!("{capture_instance}_CT"))
}

/// The start LSN, seqval and command id of a change row. A NULL command id, possible only in a
/// change table from before SQL Server 2012, stops the read instead of being guessed.
fn read_position(
    row: &Row,
    command_id_column: usize,
    instance: &CaptureInstance,
) -> Result<Position, MssqlError> {
    let start_lsn = read_lsn(row, 0)?;
    let seqval = read_lsn(row, 1)?;
    row.try_get::<i32, _>(command_id_column)?
        .map(|command_id| Position::new(start_lsn, command_id, seqval))
        .ok_or_else(|| MssqlError::Conversion {
            table: instance.table.to_string(),
            column: "__$command_id".to_string(),
            position: Position::new(start_lsn, 0, seqval),
            reason: ConversionError::MissingCommandId,
        })
}

fn read_lsn(row: &Row, index: usize) -> Result<Lsn, MssqlError> {
    optional_lsn(row, index)?.ok_or(MssqlError::MissingMetadata("change row LSN"))
}

fn read_operation(row: &Row) -> Result<u8, MssqlError> {
    row.try_get::<i32, _>(2)?
        .and_then(|operation| u8::try_from(operation).ok())
        .ok_or(MssqlError::MissingMetadata("change row __$operation"))
}

fn read_change_row(
    row: Row,
    instance: &CaptureInstance,
    instance_index: usize,
) -> Result<ChangeRow, MssqlError> {
    let position = read_position(
        &row,
        ROW_METADATA_COLUMNS + instance.columns.len(),
        instance,
    )?;
    let operation = read_operation(&row)?;
    // Only an update's before image reads the mask.
    let update_mask = if operation == OPERATION_UPDATE_BEFORE {
        row.try_get::<&[u8], _>(3)?.map_or_default(<[u8]>::to_vec)
    } else {
        Vec::new()
    };
    let commit_time = row.try_get::<DateTime<FixedOffset>, _>(4)?;
    let mut values = Vec::with_capacity(instance.columns.len());
    for (data, column) in row
        .into_iter()
        .skip(ROW_METADATA_COLUMNS)
        .zip(&instance.columns)
    {
        let value = column_value(data).map_err(|reason| MssqlError::Conversion {
            table: instance.table.to_string(),
            column: column.name.clone(),
            position,
            reason,
        })?;
        values.push(value);
    }
    Ok(ChangeRow {
        position,
        operation,
        update_mask,
        commit_time,
        values,
        instance: instance_index,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lsn::test_support::{lsn, position};

    fn column(sql_type: &str, max_length: i16) -> CapturedColumn {
        CapturedColumn::new("c".to_string(), 1, sql_type.to_string(), max_length)
    }

    fn instance_ref(name: &str, source_object_id: i32) -> InstanceRef<'_> {
        InstanceRef {
            name,
            source_object_id,
        }
    }

    #[test]
    fn given_repeated_name_should_keep_its_first_index() {
        let indexes = index_by_name(&[
            instance_ref("dbo_users", 7),
            instance_ref("dbo_orders", 8),
            instance_ref("dbo_users", 7),
        ]);

        assert_eq!(indexes.get("dbo_users"), Some(&0));
        assert_eq!(indexes.get("dbo_orders"), Some(&1));
        assert_eq!(indexes.get("dbo_missing"), None);
    }

    #[test]
    fn given_row_of_the_expected_table_should_match_its_instance() {
        let instances = [instance_ref("dbo_users", 7), instance_ref("dbo_orders", 8)];
        let indexes = index_by_name(&instances);

        assert_eq!(
            matching_index(&indexes, &instances, "dbo_orders", Some(8)),
            Some(1)
        );
        assert_eq!(
            matching_index(&indexes, &instances, "dbo_missing", Some(8)),
            None
        );
    }

    #[test]
    fn given_row_whose_instance_name_belongs_to_another_table_should_not_match() {
        let instances = [instance_ref("dbo_users", 7), instance_ref("dbo_orders", 8)];
        let indexes = index_by_name(&instances);

        assert_eq!(
            matching_index(&indexes, &instances, "dbo_orders", Some(9)),
            None
        );
        assert_eq!(
            matching_index(&indexes, &instances, "dbo_orders", None),
            None
        );
    }

    #[test]
    fn given_instance_without_columns_should_be_rejected() {
        let discovered = DiscoveredInstance {
            name: "dbo_totals".to_string(),
            source_object_id: 7,
            columns: Vec::new(),
        };

        let result = CaptureInstance::new(discovered, TableName::new("dbo", "totals"));

        assert!(matches!(
            result,
            Err(MssqlError::OnlyComputedColumns { table, capture_instance })
                if table == "dbo.totals" && capture_instance == "dbo_totals"
        ));
    }

    #[test]
    fn given_max_length_column_should_be_labelled_with_max() {
        assert_eq!(column("nvarchar", -1).type_label(), "nvarchar(max)");
        assert_eq!(column("nvarchar", 100).type_label(), "nvarchar");
    }

    #[test]
    fn given_xml_column_should_be_labelled_without_a_length() {
        assert_eq!(column("xml", -1).type_label(), "xml");
    }

    fn ranges(from: Position) -> Vec<AfterRange> {
        AfterRange::of(from).collect()
    }

    #[test]
    fn given_end_of_transaction_should_read_only_later_lsns() {
        assert_eq!(ranges(Position::end_of(Lsn::ZERO)), [AfterRange::LaterLsn]);
    }

    #[test]
    fn given_start_of_transaction_should_read_null_and_every_command_first() {
        assert_eq!(
            ranges(Position::start_of(Lsn::ZERO)),
            [
                AfterRange::NullCommand,
                AfterRange::LaterCommand,
                AfterRange::LaterLsn
            ]
        );
    }

    #[test]
    fn given_position_inside_transaction_should_resume_at_same_command() {
        assert_eq!(
            ranges(Position::new(Lsn::ZERO, 3, Lsn::ZERO)),
            [
                AfterRange::SameCommand,
                AfterRange::LaterCommand,
                AfterRange::LaterLsn
            ]
        );
    }

    #[test]
    fn given_key_position_should_name_range_that_holds_it() {
        let from = position(5, 3, 4);

        assert_eq!(
            AfterRange::holding(from, position(5, 3, 6)),
            AfterRange::SameCommand
        );
        assert_eq!(
            AfterRange::holding(from, position(5, 4, 1)),
            AfterRange::LaterCommand
        );
        assert_eq!(
            AfterRange::holding(from, position(6, 1, 1)),
            AfterRange::LaterLsn
        );
        assert_eq!(
            AfterRange::holding(Position::start_of(lsn(5)), position(5, 1, 1)),
            AfterRange::LaterCommand
        );
    }

    #[test]
    fn given_max_length_minus_one_should_be_lob() {
        assert!(column("nvarchar", -1).is_lob);
        assert!(!column("nvarchar", -1).is_legacy_lob);
        assert!(!column("nvarchar", 200).is_lob);
    }

    #[test]
    fn given_text_ntext_or_image_should_be_legacy_lob() {
        for sql_type in ["text", "ntext", "image"] {
            let captured = column(sql_type, 16);
            assert!(captured.is_lob, "{sql_type}");
            assert!(captured.is_legacy_lob, "{sql_type}");
        }
    }

    #[test]
    fn given_hierarchyid_should_not_be_lob() {
        assert!(!column("hierarchyid", 892).is_lob);
    }

    #[test]
    fn given_money_should_cast_to_decimal() {
        assert_eq!(
            column("money", 8).select_expression().as_deref(),
            Some("CAST(changes.[c] AS DECIMAL(19, 4)) AS [c]")
        );
    }

    #[test]
    fn given_clr_type_should_cast_to_varbinary() {
        assert_eq!(
            column("geography", -1).select_expression().as_deref(),
            Some("CAST(changes.[c] AS VARBINARY(MAX)) AS [c]")
        );
    }

    // A string cast truncates long values and drops float and datetime precision, so it is rejected.
    #[test]
    fn given_sql_variant_should_be_unsupported() {
        assert_eq!(column("sql_variant", 8016).select_expression(), None);
    }

    #[test]
    fn given_unsupported_type_should_be_named() {
        let columns = vec![
            column("int", 4),
            CapturedColumn::new("v".to_string(), 2, "vector".to_string(), 100),
        ];

        assert_eq!(
            select_list(&columns),
            Err(vec![("v".to_string(), "vector".to_string())])
        );
    }

    #[test]
    fn given_capture_instance_with_bracket_should_quote_change_table() {
        assert_eq!(change_table("sales_order]items"), "[sales_order]]items_CT]");
    }
}
