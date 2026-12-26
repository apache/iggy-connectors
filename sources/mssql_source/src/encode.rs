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

use crate::client::{CaptureInstance, ChangeKey};
use crate::error::{ConversionError, MssqlError};
use crate::lsn::{Lsn, Position};
use crate::table::TableName;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{
    DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, SecondsFormat, SubsecRound,
    Timelike,
};
use serde::{Serialize, Serializer};
use serde_json::{Number, Value};
use std::collections::BTreeMap;
use std::fmt::Write;
use tiberius::{ColumnData, FromSql};
use uuid::Uuid;

pub const OPERATION_DELETE: u8 = 1;
pub const OPERATION_INSERT: u8 = 2;
pub const OPERATION_UPDATE_BEFORE: u8 = 3;
pub const OPERATION_UPDATE_AFTER: u8 = 4;
/// `YYYY-MM-DDTHH:MM:SS.fffffff+HH:MM`, the longest datetime text.
const DATETIME_TEXT_CAPACITY: usize = 33;
/// `HH:MM:SS.fffffff`.
const TIME_TEXT_CAPACITY: usize = 16;
/// A sign, 39 digits and the decimal point.
const NUMERIC_TEXT_CAPACITY: usize = 41;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeRow {
    pub(crate) position: Position,
    pub(crate) operation: u8,
    pub(crate) update_mask: Vec<u8>,
    pub(crate) commit_time: Option<DateTime<FixedOffset>>,
    pub(crate) values: Vec<Value>,
    pub(crate) instance: usize,
}

#[derive(Debug, Serialize)]
pub struct SourceInfo<'a> {
    database: &'a str,
    schema: &'a str,
    table: &'a str,
}

#[derive(Debug, Serialize)]
pub struct ChangeEvent<'a> {
    source: SourceInfo<'a>,
    op: &'static str,
    // As hex text. The derived Serialize of `Lsn` writes bytes, for the saved state.
    #[serde(serialize_with = "serialize_display")]
    lsn: Lsn,
    command_id: i32,
    #[serde(serialize_with = "serialize_display")]
    seqval: Lsn,
    commit_time: Option<String>,
    before: Option<BTreeMap<&'a str, Value>>,
    after: Option<BTreeMap<&'a str, Value>>,
    unavailable_columns: Vec<&'a str>,
}

impl ChangeEvent<'_> {
    pub(crate) fn commit_time(&self) -> Option<&str> {
        self.commit_time.as_deref()
    }
}

/// One event ready to send, with its deterministic message id.
#[derive(Debug)]
pub struct EncodedEvent<'a> {
    pub(crate) id: u128,
    pub(crate) table: &'a TableName,
    pub(crate) position: Position,
    /// The change rows this event was built from: two for an update, else one.
    pub(crate) rows: usize,
    pub(crate) event: ChangeEvent<'a>,
}

/// The keys of one batch, as the row queries need them.
#[derive(Debug, PartialEq, Eq)]
pub struct Cut {
    /// The rows of each instance inside the batch, for every instance that has any.
    pub(crate) instances: BTreeMap<usize, InstanceRows>,
    /// Last position inside the batch. Every row query is bounded by it.
    pub(crate) last: Option<Position>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstanceRows {
    pub(crate) count: usize,
    /// The row query starts at the range that holds it.
    pub(crate) first: Position,
}

/// Groups the keys of a batch by instance. The keys are the ones `keep_first_batch` kept, so every
/// one of them is inside the batch.
pub fn group(keys: &[ChangeKey]) -> Cut {
    let mut instances: BTreeMap<usize, InstanceRows> = BTreeMap::new();
    for key in keys {
        let rows = instances.entry(key.instance).or_insert(InstanceRows {
            count: 0,
            first: key.position,
        });
        rows.count += 1;
        rows.first = rows.first.min(key.position);
    }
    Cut {
        instances,
        last: keys.iter().map(|key| key.position).max(),
    }
}

/// Keeps the first `limit` keys by position and extends to the end of the last position, so whole
/// positions are kept and the order inside one cannot change the batch. It runs after each table,
/// so the keys of many tables are never all held at once. `None` below `limit` keys. Otherwise the
/// last position kept, also when nothing was dropped. The batch cannot end after it, whatever keys
/// are added later.
pub fn keep_first_batch(keys: &mut Vec<ChangeKey>, limit: usize) -> Option<Position> {
    if limit == 0 || keys.len() < limit {
        return None;
    }
    keys.sort_unstable_by_key(|key| key.position);
    keys.truncate(batch_end(keys, limit));
    keys.last().map(|key| key.position)
}

/// Where a batch of `limit` sorted keys ends: after the whole group at its last position.
fn batch_end(keys: &[ChangeKey], limit: usize) -> usize {
    let mut end = limit.min(keys.len());
    if end > 0 {
        let last = keys[end - 1].position;
        while end < keys.len() && keys[end].position == last {
            end += 1;
        }
    }
    end
}

fn serialize_display<S: Serializer>(value: &Lsn, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

/// Merges rows in commit order and pairs update rows. Deletes and inserts pass through.
pub fn to_events<'a>(
    mut rows: Vec<ChangeRow>,
    instances: &'a [CaptureInstance],
    database: &'a str,
    recovery_fork_guid: Uuid,
) -> Result<Vec<EncodedEvent<'a>>, MssqlError> {
    // The instance comes before the operation. If two tables ever hold an update pair at one
    // position, each before image must still sit right before its after image.
    rows.sort_by_key(|row| (row.position, row.instance, row.operation));
    let mut events = Vec::with_capacity(rows.len());
    let mut rows = rows.into_iter().peekable();
    while let Some(row) = rows.next() {
        let instance = &instances[row.instance];
        let event = match row.operation {
            OPERATION_INSERT => build_event(
                database,
                recovery_fork_guid,
                instance,
                Identity::from(&row),
                None,
                Some(row),
            ),
            OPERATION_DELETE => build_event(
                database,
                recovery_fork_guid,
                instance,
                Identity::from(&row),
                Some(row),
                None,
            ),
            OPERATION_UPDATE_BEFORE => {
                let after = rows.next_if(|next| {
                    next.operation == OPERATION_UPDATE_AFTER
                        && next.position == row.position
                        && next.instance == row.instance
                });
                let Some(after) = after else {
                    return Err(unpaired(instance, &row));
                };
                build_event(
                    database,
                    recovery_fork_guid,
                    instance,
                    Identity::from(&after),
                    Some(row),
                    Some(after),
                )
            }
            _ => return Err(unpaired(instance, &row)),
        };
        events.push(event);
    }
    Ok(events)
}

/// Ordinal 1 is the lowest bit of the last byte.
pub fn is_column_changed(mask: &[u8], ordinal: u16) -> bool {
    let Some(bit) = ordinal.checked_sub(1) else {
        return false;
    };
    let byte_from_end = usize::from(bit / 8);
    if byte_from_end >= mask.len() {
        return false;
    }
    mask[mask.len() - 1 - byte_from_end] & (1 << (bit % 8)) != 0
}

/// Takes the value by move, so a decoded string becomes the JSON string without a copy.
pub fn column_value(data: ColumnData<'static>) -> Result<Value, ConversionError> {
    let value = match data {
        ColumnData::U8(value) => value.map(Value::from),
        ColumnData::I16(value) => value.map(Value::from),
        ColumnData::I32(value) => value.map(Value::from),
        ColumnData::I64(value) => value.map(Value::from),
        ColumnData::F32(value) => value.map(real).transpose()?,
        ColumnData::F64(value) => value.map(float).transpose()?,
        ColumnData::Bit(value) => value.map(Value::Bool),
        ColumnData::String(value) => value.map(|value| Value::String(value.into_owned())),
        ColumnData::Guid(value) => value.map(|value| Value::String(value.to_string())),
        ColumnData::Binary(value) => value.map(|value| Value::String(BASE64.encode(value))),
        ColumnData::Numeric(value) => {
            value.map(|value| Value::String(format_numeric(value.value(), value.scale())))
        }
        ColumnData::Xml(value) => {
            value.map(|value| Value::String(value.into_owned().into_string()))
        }
        // datetime ticks are 1/300 s. SQL Server shows them rounded to milliseconds.
        data @ ColumnData::DateTime(_) => from_sql::<NaiveDateTime>(&data, "datetime")?
            .map(|value| Value::String(format_datetime(value.round_subsecs(3)))),
        data @ ColumnData::SmallDateTime(_) => from_sql::<NaiveDateTime>(&data, "smalldatetime")?
            .map(|value| Value::String(format_datetime(value))),
        data @ ColumnData::DateTime2(_) => from_sql::<NaiveDateTime>(&data, "datetime2")?
            .map(|value| Value::String(format_datetime(value))),
        data @ ColumnData::Date(_) => from_sql::<NaiveDate>(&data, "date")?
            .map(|value| Value::String(value.format("%Y-%m-%d").to_string())),
        data @ ColumnData::Time(_) => from_sql::<NaiveTime>(&data, "time")?.map(|value| {
            let mut text = String::with_capacity(TIME_TEXT_CAPACITY);
            let _written = write!(text, "{}", value.format("%H:%M:%S"));
            push_fraction(&mut text, value.nanosecond());
            Value::String(text)
        }),
        data @ ColumnData::DateTimeOffset(_) => {
            from_sql::<DateTime<FixedOffset>>(&data, "datetimeoffset")?.map(|value| {
                let mut text = format_datetime(value.naive_local());
                let _written = write!(text, "{}", value.format("%:z"));
                Value::String(text)
            })
        }
    };
    Ok(value.unwrap_or(Value::Null))
}

/// The first 16 bytes of a BLAKE3 hash, never 0, because 0 tells the server to assign an id.
/// It hashes the table's `object_id`, not its name, so a change replayed after a rename keeps its id.
/// The recovery fork tells a restored copy of the database apart: both can record different
/// changes at the same LSN.
pub fn message_id(
    database: &str,
    recovery_fork_guid: Uuid,
    source_object_id: i32,
    position: Position,
    operation: u8,
) -> u128 {
    let mut hasher = blake3::Hasher::new();
    let _: &mut blake3::Hasher = hasher
        .update(database.as_bytes())
        .update(&[0])
        .update(recovery_fork_guid.as_bytes())
        .update(&source_object_id.to_be_bytes())
        .update(position.start_lsn.as_bytes())
        .update(&position.command_id.to_be_bytes())
        .update(position.seqval.as_bytes())
        .update(&[operation]);
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    u128::from_be_bytes(bytes).max(1)
}

/// The fields of the row that names an event: the after row of an update, else the row itself.
#[derive(Debug, Clone, Copy)]
struct Identity {
    position: Position,
    operation: u8,
    commit_time: Option<DateTime<FixedOffset>>,
}

impl From<&ChangeRow> for Identity {
    fn from(row: &ChangeRow) -> Self {
        Self {
            position: row.position,
            operation: row.operation,
            commit_time: row.commit_time,
        }
    }
}

fn build_event<'a>(
    database: &'a str,
    recovery_fork_guid: Uuid,
    instance: &'a CaptureInstance,
    identity: Identity,
    before: Option<ChangeRow>,
    after: Option<ChangeRow>,
) -> EncodedEvent<'a> {
    let op = match (before.is_some(), after.is_some()) {
        (true, true) => "update",
        (true, false) => "delete",
        _ => "insert",
    };
    let is_update = after.is_some();
    let rows = usize::from(before.is_some()) + usize::from(after.is_some());
    let mut unavailable_columns = Vec::new();
    let before = before.map(|row| {
        let mut image = BTreeMap::new();
        for (column, value) in instance.columns.iter().zip(row.values) {
            let unchanged_lob =
                is_update && column.is_lob && !is_column_changed(&row.update_mask, column.ordinal);
            if column.is_legacy_lob || unchanged_lob {
                unavailable_columns.push(column.name.as_str());
                continue;
            }
            let _: Option<Value> = image.insert(column.name.as_str(), value);
        }
        image
    });
    let after = after.map(|row| image(instance, row));
    EncodedEvent {
        id: message_id(
            database,
            recovery_fork_guid,
            instance.source_object_id,
            identity.position,
            identity.operation,
        ),
        table: &instance.table,
        position: identity.position,
        rows,
        event: ChangeEvent {
            source: SourceInfo {
                database,
                schema: &instance.table.schema,
                table: &instance.table.table,
            },
            op,
            lsn: identity.position.start_lsn,
            command_id: identity.position.command_id,
            seqval: identity.position.seqval,
            commit_time: identity
                .commit_time
                .map(|time| time.to_rfc3339_opts(SecondsFormat::Millis, false)),
            before,
            after,
            unavailable_columns,
        },
    }
}

fn image(instance: &CaptureInstance, row: ChangeRow) -> BTreeMap<&str, Value> {
    instance
        .columns
        .iter()
        .zip(row.values)
        .map(|(column, value)| (column.name.as_str(), value))
        .collect()
}

fn unpaired(instance: &CaptureInstance, row: &ChangeRow) -> MssqlError {
    MssqlError::Conversion {
        table: instance.table.to_string(),
        column: "__$operation".to_string(),
        position: row.position,
        reason: ConversionError::UnpairedUpdate {
            operation: row.operation,
        },
    }
}

/// Widening f32 to f64 adds digits (3.4e38 becomes 3.399999952144364e38), so go through the shortest f32 text.
fn real(value: f32) -> Result<Value, ConversionError> {
    let widened = value
        .to_string()
        .parse::<f64>()
        .map_err(|_| ConversionError::InvalidNumeric)?;
    float(widened)
}

/// `YYYY-MM-DDTHH:MM:SS` plus the fraction, without an offset.
fn format_datetime(value: NaiveDateTime) -> String {
    let mut text = String::with_capacity(DATETIME_TEXT_CAPACITY);
    // Writing to a String cannot fail.
    let _written = write!(text, "{}", value.format("%Y-%m-%dT%H:%M:%S"));
    push_fraction(&mut text, value.nanosecond());
    text
}

/// SQL Server keeps at most 100 ns, so at most 7 digits, trimmed to no fewer than 3.
fn push_fraction(text: &mut String, nanos: u32) {
    if nanos == 0 {
        return;
    }
    let mut ticks = nanos / 100;
    let mut digits = 7;
    while digits > 3 && ticks.is_multiple_of(10) {
        ticks /= 10;
        digits -= 1;
    }
    let _written = write!(text, ".{ticks:0digits$}");
}

fn float(value: f64) -> Result<Value, ConversionError> {
    Number::from_f64(value)
        .map(Value::Number)
        .ok_or(ConversionError::InvalidNumeric)
}

fn from_sql<'a, T: FromSql<'a>>(
    data: &'a ColumnData<'static>,
    expected: &'static str,
) -> Result<Option<T>, ConversionError> {
    T::from_sql(data).map_err(|_| ConversionError::UnexpectedVariant { expected })
}

/// Writes every digit of the scale. tiberius `Display` writes `5.0` for a `decimal(18,0)` of 5.
fn format_numeric(value: i128, scale: u8) -> String {
    let magnitude = value.unsigned_abs();
    // Past 10^38 the divisor overflows, and every u128 is below it, so all digits are fraction.
    let (integer, fraction) = 10u128
        .checked_pow(u32::from(scale))
        .map_or((0, magnitude), |divisor| {
            (magnitude / divisor, magnitude % divisor)
        });
    let mut text = String::with_capacity(NUMERIC_TEXT_CAPACITY);
    if value < 0 {
        text.push('-');
    }
    let _written = write!(text, "{integer}");
    if scale > 0 {
        let _fraction_written = write!(text, ".{fraction:0width$}", width = usize::from(scale));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::CapturedColumn;
    use crate::lsn::test_support::position;
    use serde_json::json;
    use std::borrow::Cow;
    use tiberius::IntoSql;
    use tiberius::numeric::Numeric;
    use tiberius::xml::XmlData;

    const USERS_OBJECT_ID: i32 = 7;
    const FORK: Uuid = Uuid::from_u128(1);
    const OTHER_FORK: Uuid = Uuid::from_u128(2);

    /// The batch of `keys` at `limit`, and whether keys were left for a later batch.
    fn cut(mut keys: Vec<ChangeKey>, limit: usize) -> (Cut, bool) {
        let all = keys.len();
        let _: Option<Position> = keep_first_batch(&mut keys, limit);
        (group(&keys), keys.len() < all)
    }

    fn key(start_lsn: u8, seqval: u8, instance: usize) -> ChangeKey {
        ChangeKey {
            position: position(start_lsn, i32::from(seqval), seqval),
            instance,
        }
    }

    fn column(name: &str, ordinal: u16, sql_type: &str, max_length: i16) -> CapturedColumn {
        CapturedColumn::new(name.to_string(), ordinal, sql_type.to_string(), max_length)
    }

    fn instance(table: &str, columns: Vec<CapturedColumn>) -> CaptureInstance {
        CaptureInstance {
            name: format!("dbo_{table}"),
            key: format!("dbo.{table}"),
            table: TableName::new("dbo", table),
            source_object_id: USERS_OBJECT_ID,
            columns,
            select_list: String::new(),
        }
    }

    fn users() -> CaptureInstance {
        instance(
            "users",
            vec![
                column("id", 1, "int", 4),
                column("balance", 2, "decimal", 9),
                column("note", 3, "nvarchar", -1),
            ],
        )
    }

    fn row(
        start_lsn: u8,
        seqval: u8,
        operation: u8,
        mask: u8,
        values: Vec<Value>,
        instance: usize,
    ) -> ChangeRow {
        ChangeRow {
            position: position(start_lsn, i32::from(seqval), seqval),
            operation,
            update_mask: vec![mask],
            commit_time: None,
            values,
            instance,
        }
    }

    /// A delete or insert of `users` with an explicit command id, as a deferred update logs them.
    fn command_row(command_id: i32, seqval: u8, operation: u8, id: i64) -> ChangeRow {
        ChangeRow {
            position: position(5, command_id, seqval),
            operation,
            update_mask: vec![0x07],
            commit_time: None,
            values: vec![json!(id), json!("1.00"), json!("a")],
            instance: 0,
        }
    }

    #[test]
    fn given_interleaved_transactions_cut_should_order_by_start_lsn() {
        let keys = vec![key(9, 1, 0), key(5, 7, 0)];

        let (result, left_behind) = cut(keys, 1);

        assert_eq!(result.last, Some(position(5, 7, 7)));
        assert!(left_behind);
    }

    #[test]
    fn given_cross_table_transaction_cut_should_include_both_instances() {
        let keys = vec![key(5, 1, 0), key(5, 2, 1), key(6, 1, 0)];

        let (result, left_behind) = cut(keys, 2);

        assert_eq!(
            result.instances,
            BTreeMap::from([
                (
                    0,
                    InstanceRows {
                        count: 1,
                        first: position(5, 1, 1)
                    }
                ),
                (
                    1,
                    InstanceRows {
                        count: 1,
                        first: position(5, 2, 2)
                    }
                ),
            ])
        );
        assert_eq!(result.last, Some(position(5, 2, 2)));
        assert!(left_behind);
    }

    #[test]
    fn given_limit_one_cut_should_keep_update_pair_together() {
        let keys = vec![key(5, 1, 0), key(5, 1, 0), key(6, 1, 0)];

        let (result, left_behind) = cut(keys, 1);

        assert_eq!(result.last, Some(position(5, 1, 1)));
        assert_eq!(
            result.instances,
            BTreeMap::from([(
                0,
                InstanceRows {
                    count: 2,
                    first: position(5, 1, 1)
                }
            )])
        );
        assert!(left_behind);
    }

    #[test]
    fn given_limit_one_cut_should_keep_single_row_primary_key_update_together() {
        let keys = vec![key(5, 1, 0), key(5, 1, 0)];

        let (result, left_behind) = cut(keys, 1);

        assert_eq!(result.last, Some(position(5, 1, 1)));
        assert!(!left_behind);
    }

    #[test]
    fn given_multi_row_primary_key_update_cut_should_split_between_rows() {
        let keys = (1..=6).map(|seqval| key(5, seqval, 0)).collect();

        let (result, left_behind) = cut(keys, 5);

        assert_eq!(result.last, Some(position(5, 5, 5)));
        assert!(left_behind);
    }

    #[test]
    fn given_cut_between_command_ids_at_one_seqval_should_end_on_lower_command_id() {
        let at = |command_id, seqval| ChangeKey {
            position: position(5, command_id, seqval),
            instance: 0,
        };
        // A deferred update: deletes 1 and 2 come before inserts 3 and 4, interleaved by seqval.
        let keys = vec![at(3, 3), at(1, 3), at(4, 4), at(2, 4)];

        let (result, left_behind) = cut(keys, 2);

        assert_eq!(result.last, Some(position(5, 2, 4)));
        assert!(left_behind);
    }

    // Below the limit the keys are never sorted: they arrive one table after another.
    #[test]
    fn given_unsorted_keys_group_should_find_the_last_position_and_each_first() {
        let keys = [key(9, 1, 0), key(7, 1, 0), key(8, 1, 1), key(5, 1, 1)];

        let result = group(&keys);

        assert_eq!(result.last, Some(position(9, 1, 1)));
        assert_eq!(
            result.instances,
            BTreeMap::from([
                (
                    0,
                    InstanceRows {
                        count: 2,
                        first: position(7, 1, 1)
                    }
                ),
                (
                    1,
                    InstanceRows {
                        count: 2,
                        first: position(5, 1, 1)
                    }
                ),
            ])
        );
    }

    #[test]
    fn given_no_keys_cut_should_be_empty() {
        let (result, left_behind) = cut(Vec::new(), 5);

        assert_eq!(result.last, None);
        assert!(result.instances.is_empty());
        assert!(!left_behind);
    }

    #[test]
    fn given_fewer_keys_than_limit_keep_first_batch_should_keep_them_all() {
        let mut keys = vec![key(9, 1, 0), key(5, 1, 1)];

        assert_eq!(keep_first_batch(&mut keys, 3), None);
        assert_eq!(keys.len(), 2);
    }

    #[test]
    fn given_more_keys_than_limit_keep_first_batch_should_keep_batch_and_its_ties() {
        // Two keys share position (6, 2), the last one inside a batch of three.
        let mut keys = vec![
            key(9, 1, 0),
            key(6, 2, 1),
            key(5, 1, 0),
            key(6, 2, 0),
            key(6, 1, 1),
            key(7, 1, 2),
        ];

        let last = keep_first_batch(&mut keys, 3);

        assert_eq!(last, Some(position(6, 2, 2)));
        assert_eq!(
            keys.iter().map(|key| key.position).collect::<Vec<_>>(),
            [
                position(5, 1, 1),
                position(6, 1, 1),
                position(6, 2, 2),
                position(6, 2, 2)
            ]
        );
    }

    #[test]
    fn given_keep_first_batch_after_each_table_should_cut_like_all_keys_at_once() {
        let tables = [
            vec![key(5, 1, 0), key(8, 1, 0), key(9, 1, 0)],
            vec![key(4, 1, 1), key(6, 1, 1), key(6, 2, 1)],
            vec![key(6, 2, 2), key(7, 1, 2), key(3, 1, 2)],
        ];
        for limit in 1..=9 {
            let all: Vec<ChangeKey> = tables.iter().flatten().copied().collect();
            let mut trimmed = Vec::new();
            let mut full = false;
            for table in &tables {
                trimmed.extend(table.iter().copied());
                full |= keep_first_batch(&mut trimmed, limit).is_some();
            }

            let (expected, left_behind) = cut(all, limit);
            let result = group(&trimmed);

            assert_eq!(result.instances, expected.instances, "limit {limit}");
            assert_eq!(result.last, expected.last, "limit {limit}");
            // The dropped keys are behind the checkpoint only if the caller knows the batch was full.
            assert!(!left_behind || full, "limit {limit}");
        }
    }

    #[test]
    fn given_exactly_limit_keys_keep_first_batch_should_drop_nothing_and_report_last() {
        let mut keys = vec![key(6, 1, 0), key(5, 1, 1)];

        assert_eq!(keep_first_batch(&mut keys, 2), Some(position(6, 1, 1)));
        assert_eq!(keys.len(), 2);
    }

    #[test]
    fn given_ordinals_across_bytes_should_read_update_mask() {
        let mask = [0b1000_0000, 0b1000_0001];

        assert!(is_column_changed(&mask, 1));
        assert!(is_column_changed(&mask, 8));
        assert!(!is_column_changed(&mask, 9));
        assert!(is_column_changed(&mask, 16));
        assert!(!is_column_changed(&mask, 17));
        assert!(!is_column_changed(&mask, 0));
    }

    #[test]
    fn given_single_byte_masks_should_mark_their_ordinals() {
        assert!(is_column_changed(&[0x04], 3));
        assert!(is_column_changed(&[0x08], 4));
        assert!(!is_column_changed(&[0x08], 3));
    }

    #[test]
    fn given_insert_delete_and_update_should_build_events() {
        let instances = [users()];
        let rows = vec![
            row(5, 1, 2, 0x07, vec![json!(1), json!("10.50"), json!("a")], 0),
            row(
                6,
                1,
                3,
                0x02,
                vec![json!(1), json!("10.50"), Value::Null],
                0,
            ),
            row(6, 1, 4, 0x02, vec![json!(1), json!("11.00"), json!("a")], 0),
            row(7, 1, 1, 0x07, vec![json!(1), json!("11.00"), json!("a")], 0),
        ];

        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let ops: Vec<_> = events.iter().map(|event| event.event.op).collect();
        assert_eq!(ops, ["insert", "update", "delete"]);
        let rows_per_event: Vec<_> = events.iter().map(|event| event.rows).collect();
        assert_eq!(rows_per_event, [1, 2, 1]);
        // Indexing a missing key also reads as null, so check the key is there.
        let insert = serde_json::to_value(&events[0].event).expect("json");
        assert_eq!(insert.get("before"), Some(&Value::Null));
        assert_eq!(insert.get("commit_time"), Some(&Value::Null));
        let update = serde_json::to_value(&events[1].event).expect("json");
        assert_eq!(update["before"], json!({"id": 1, "balance": "10.50"}));
        assert_eq!(
            update["after"],
            json!({"id": 1, "balance": "11.00", "note": "a"})
        );
        assert_eq!(update["unavailable_columns"], json!(["note"]));
        assert_eq!(
            update["source"],
            json!({"database": "shop", "schema": "dbo", "table": "users"})
        );
        assert_eq!(
            events[1].id,
            message_id("shop", FORK, USERS_OBJECT_ID, position(6, 1, 1), 4)
        );
    }

    #[test]
    fn given_deferred_update_rows_should_emit_deletes_before_inserts() {
        let instances = [users()];
        // Seqval order is delete, insert, delete, insert. Replaying that breaks a unique column.
        let rows = vec![
            command_row(1, 3, 1, 2),
            command_row(3, 3, 2, 2),
            command_row(2, 4, 1, 3),
            command_row(4, 4, 2, 3),
        ];

        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let ops: Vec<_> = events.iter().map(|event| event.event.op).collect();
        assert_eq!(ops, ["delete", "delete", "insert", "insert"]);
        let first = serde_json::to_value(&events[0].event).expect("json");
        assert_eq!(first["command_id"], json!(1));
    }

    #[test]
    fn given_changed_lob_should_keep_it_in_before_image() {
        let instances = [users()];
        let rows = vec![
            row(6, 1, 3, 0x04, vec![json!(1), json!("1"), json!("old")], 0),
            row(6, 1, 4, 0x04, vec![json!(1), json!("1"), json!("new")], 0),
        ];

        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let update = serde_json::to_value(&events[0].event).expect("json");
        assert_eq!(update["before"]["note"], json!("old"));
        assert_eq!(update["unavailable_columns"], json!([]));
    }

    #[test]
    fn given_unchanged_hierarchyid_should_stay_in_before_image() {
        let instances = [instance(
            "tree",
            vec![
                column("id", 1, "int", 4),
                column("node", 2, "hierarchyid", 892),
            ],
        )];
        let rows = vec![
            row(6, 1, 3, 0x01, vec![json!(1), json!("W0A=")], 0),
            row(6, 1, 4, 0x01, vec![json!(2), json!("W0A=")], 0),
        ];

        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let update = serde_json::to_value(&events[0].event).expect("json");
        assert_eq!(update["before"]["node"], json!("W0A="));
    }

    #[test]
    fn given_delete_with_text_column_should_list_it_unavailable() {
        let instances = [instance(
            "legacy",
            vec![column("id", 1, "int", 4), column("body", 2, "text", 16)],
        )];
        let rows = vec![row(7, 1, 1, 0x03, vec![json!(1), Value::Null], 0)];

        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let delete = serde_json::to_value(&events[0].event).expect("json");
        assert_eq!(delete["before"], json!({"id": 1}));
        assert_eq!(delete.get("after"), Some(&Value::Null));
        assert_eq!(delete["unavailable_columns"], json!(["body"]));
    }

    #[test]
    fn given_single_row_primary_key_update_should_give_two_events_with_two_ids() {
        let instances = [users()];
        let rows = vec![
            row(6, 1, 2, 0x07, vec![json!(2), json!("1"), json!("a")], 0),
            row(6, 1, 1, 0x07, vec![json!(1), json!("1"), json!("a")], 0),
        ];

        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let ops: Vec<_> = events.iter().map(|event| event.event.op).collect();
        assert_eq!(ops, ["delete", "insert"]);
        assert_ne!(events[0].id, events[1].id);
    }

    #[test]
    fn given_same_rows_read_again_after_nack_should_give_same_ids() {
        let instances = [users()];
        let rows = vec![
            row(5, 1, 2, 0x07, vec![json!(1), json!("1"), json!("a")], 0),
            row(6, 1, 1, 0x07, vec![json!(1), json!("1"), json!("a")], 0),
        ];

        let first: Vec<_> = to_events(rows.clone(), &instances, "shop", FORK)
            .expect("events")
            .iter()
            .map(|event| event.id)
            .collect();
        let second: Vec<_> = to_events(rows, &instances, "shop", FORK)
            .expect("events")
            .iter()
            .map(|event| event.id)
            .collect();

        assert_eq!(first, second);
    }

    // Sorted by operation alone, both before images would come first and neither would find its
    // after image next to it. Two change tables did not share a position on SQL Server 2022, so
    // this guards the sort key and not a state seen there. The order of the two tables at one
    // position is not part of the contract.
    #[test]
    fn given_update_pairs_of_two_tables_at_one_position_should_pair_each_within_its_table() {
        const ORDERS_OBJECT_ID: i32 = 8;
        let mut orders = instance("orders", vec![column("id", 1, "int", 4)]);
        orders.source_object_id = ORDERS_OBJECT_ID;
        let instances = [users(), orders];
        let rows = vec![
            row(5, 1, OPERATION_UPDATE_AFTER, 0x01, vec![json!(20)], 1),
            row(
                5,
                1,
                OPERATION_UPDATE_AFTER,
                0x02,
                vec![json!(1), json!("2.00"), json!("a")],
                0,
            ),
            row(5, 1, OPERATION_UPDATE_BEFORE, 0x01, vec![json!(10)], 1),
            row(
                5,
                1,
                OPERATION_UPDATE_BEFORE,
                0x02,
                vec![json!(1), json!("1.00"), json!("a")],
                0,
            ),
        ];

        let events = to_events(rows, &instances, "shop", FORK).expect("both updates pair");

        let update_of = |table: &str, column: &str| -> Value {
            let event = events
                .iter()
                .find(|event| event.table.table == table)
                .unwrap_or_else(|| panic!("no event of {table}"));
            let payload = serde_json::to_value(&event.event).expect("event as JSON");
            json!([
                payload["op"],
                payload["before"][column],
                payload["after"][column]
            ])
        };
        assert_eq!(events.len(), 2);
        assert_eq!(
            update_of("users", "balance"),
            json!(["update", "1.00", "2.00"])
        );
        assert_eq!(update_of("orders", "id"), json!(["update", 10, 20]));
        assert!(events.iter().all(|event| event.rows == 2));
        let id_of = |table: &str| {
            events
                .iter()
                .find(|event| event.table.table == table)
                .map(|event| event.id)
        };
        let at = position(5, 1, 1);
        assert_eq!(
            id_of("users"),
            Some(message_id(
                "shop",
                FORK,
                USERS_OBJECT_ID,
                at,
                OPERATION_UPDATE_AFTER
            ))
        );
        assert_eq!(
            id_of("orders"),
            Some(message_id(
                "shop",
                FORK,
                ORDERS_OBJECT_ID,
                at,
                OPERATION_UPDATE_AFTER
            ))
        );
        assert_ne!(id_of("users"), id_of("orders"));
    }

    #[test]
    fn given_unpaired_update_row_should_fail_conversion() {
        let instances = [users()];
        let rows = vec![row(
            6,
            1,
            3,
            0x02,
            vec![json!(1), json!("1"), Value::Null],
            0,
        )];

        let error = to_events(rows, &instances, "shop", FORK).expect_err("unpaired");

        assert!(matches!(
            error,
            MssqlError::Conversion {
                reason: ConversionError::UnpairedUpdate { operation: 3 },
                ..
            }
        ));
    }

    #[test]
    fn given_update_after_row_without_before_row_should_fail_conversion() {
        let instances = [users()];
        let rows = vec![row(
            6,
            1,
            4,
            0x02,
            vec![json!(1), json!("1"), json!("a")],
            0,
        )];

        let error = to_events(rows, &instances, "shop", FORK).expect_err("unpaired");

        assert!(matches!(
            error,
            MssqlError::Conversion {
                reason: ConversionError::UnpairedUpdate { operation: 4 },
                ..
            }
        ));
    }

    #[test]
    fn given_integer_float_and_bit_variants_should_convert() {
        assert_eq!(column_value(ColumnData::U8(Some(7))), Ok(json!(7)));
        assert_eq!(column_value(ColumnData::I16(Some(-7))), Ok(json!(-7)));
        assert_eq!(column_value(ColumnData::I32(Some(70000))), Ok(json!(70000)));
        assert_eq!(
            column_value(ColumnData::I64(Some(i64::MAX))),
            Ok(json!(i64::MAX))
        );
        assert_eq!(column_value(ColumnData::F32(Some(1.5))), Ok(json!(1.5)));
        assert_eq!(column_value(ColumnData::F64(Some(-2.25))), Ok(json!(-2.25)));
        assert_eq!(column_value(ColumnData::Bit(Some(true))), Ok(json!(true)));
    }

    #[test]
    fn given_string_guid_binary_and_xml_variants_should_convert() {
        assert_eq!(
            column_value(ColumnData::String(Some(Cow::from("tag_1   ")))),
            Ok(json!("tag_1   "))
        );
        let guid = Uuid::parse_str("6F9619FF-8B86-D011-B42D-00C04FC964FF").expect("uuid");
        assert_eq!(
            column_value(ColumnData::Guid(Some(guid))),
            Ok(json!("6f9619ff-8b86-d011-b42d-00c04fc964ff"))
        );
        assert_eq!(
            column_value(ColumnData::Binary(Some(Cow::from(vec![0x5B, 0x40])))),
            Ok(json!("W0A="))
        );
        assert_eq!(
            column_value(ColumnData::Xml(Some(Cow::Owned(XmlData::new("<a/>"))))),
            Ok(json!("<a/>"))
        );
    }

    #[test]
    fn given_null_should_convert_to_json_null() {
        assert_eq!(column_value(ColumnData::I32(None)), Ok(Value::Null));
        assert_eq!(column_value(ColumnData::String(None)), Ok(Value::Null));
        assert_eq!(column_value(ColumnData::DateTime2(None)), Ok(Value::Null));
    }

    #[test]
    fn given_numeric_should_keep_full_scale() {
        let numeric =
            |value, scale| ColumnData::Numeric(Some(Numeric::new_with_scale(value, scale)));

        assert_eq!(column_value(numeric(5, 0)), Ok(json!("5")));
        assert_eq!(column_value(numeric(1050, 2)), Ok(json!("10.50")));
        assert_eq!(column_value(numeric(-5, 2)), Ok(json!("-0.05")));
        assert_eq!(column_value(numeric(-1250, 3)), Ok(json!("-1.250")));
    }

    #[test]
    fn given_largest_numerics_should_keep_every_digit() {
        let max_precision = 10i128.pow(38) - 1;

        assert_eq!(format_numeric(max_precision, 0), "9".repeat(38));
        assert_eq!(
            format_numeric(-max_precision, 38),
            format!("-0.{}", "9".repeat(38))
        );
        assert_eq!(format_numeric(5, 39), format!("0.{}5", "0".repeat(38)));
    }

    #[test]
    fn given_date_and_time_variants_should_convert_to_iso_8601() {
        let datetime2 = NaiveDate::from_ymd_opt(2026, 10, 20)
            .and_then(|date| date.and_hms_milli_opt(22, 42, 52, 530))
            .expect("datetime");
        let date = datetime2.date();
        let time = datetime2.time();
        let offset = DateTime::parse_from_rfc3339("2026-10-20T22:42:52.530+02:00").expect("offset");

        assert_eq!(
            column_value(datetime2.into_sql()),
            Ok(json!("2026-10-20T22:42:52.530"))
        );
        assert_eq!(column_value(date.into_sql()), Ok(json!("2026-10-20")));
        assert_eq!(column_value(time.into_sql()), Ok(json!("22:42:52.530")));
        assert_eq!(
            column_value(offset.into_sql()),
            Ok(json!("2026-10-20T22:42:52.530+02:00"))
        );
    }

    #[test]
    fn given_datetime_ticks_should_round_to_milliseconds() {
        let epoch = NaiveDate::from_ymd_opt(1900, 1, 1).expect("epoch");
        let date = NaiveDate::from_ymd_opt(2026, 10, 20).expect("date");
        let days = i32::try_from((date - epoch).num_days()).expect("days");
        let ten_o_clock_plus_299_ticks = 10 * 3600 * 300 + 299;
        let datetime = ColumnData::DateTime(Some(tiberius::time::DateTime::new(
            days,
            ten_o_clock_plus_299_ticks,
        )));

        assert_eq!(column_value(datetime), Ok(json!("2026-10-20T10:00:00.997")));
    }

    #[test]
    fn given_real_should_keep_its_shortest_decimal_form() {
        assert_eq!(
            column_value(ColumnData::F32(Some(3.4e38))),
            Ok(json!(3.4e38))
        );
        assert_eq!(column_value(ColumnData::F32(Some(0.1))), Ok(json!(0.1)));
    }

    #[test]
    fn given_time_7_should_keep_seven_fraction_digits() {
        let last_tick = ColumnData::Time(Some(tiberius::time::Time::new(863_999_999_999, 7)));

        assert_eq!(column_value(last_tick), Ok(json!("23:59:59.9999999")));
    }

    #[test]
    fn given_fraction_should_trim_to_no_fewer_than_three_digits() {
        let fraction = |nanos| {
            let mut text = String::new();
            push_fraction(&mut text, nanos);
            text
        };

        assert_eq!(fraction(0), "");
        assert_eq!(fraction(530_000_000), ".530");
        assert_eq!(fraction(123_456_700), ".1234567");
        assert_eq!(fraction(100), ".0000001");
    }

    #[test]
    fn given_owned_string_should_move_into_json_without_copy() {
        let text = String::from("a long nvarchar(max) value");
        let buffer = text.as_ptr();

        let value = column_value(ColumnData::String(Some(Cow::Owned(text)))).expect("value");

        let Value::String(json) = value else {
            panic!("expected a JSON string, got {value:?}");
        };
        assert_eq!(json.as_ptr(), buffer);
    }

    #[test]
    fn given_same_change_should_hash_to_same_message_id() {
        assert_eq!(
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2),
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2)
        );
        assert_ne!(
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2),
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 1)
        );
    }

    #[test]
    fn given_same_seqval_and_operation_with_different_command_id_should_hash_to_different_ids() {
        assert_ne!(
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 3), 2),
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 2, 3), 2)
        );
    }

    #[test]
    fn given_two_tables_with_same_position_should_hash_to_different_ids() {
        assert_ne!(
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2),
            message_id("shop", FORK, USERS_OBJECT_ID + 1, position(5, 1, 1), 2)
        );
    }

    #[test]
    fn given_same_position_on_two_recovery_forks_should_hash_to_different_ids() {
        assert_ne!(
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2),
            message_id("shop", OTHER_FORK, USERS_OBJECT_ID, position(5, 1, 1), 2)
        );
    }

    #[test]
    fn given_same_rows_on_two_recovery_forks_should_build_events_with_different_ids() {
        let instances = [users()];
        let rows = || {
            vec![row(
                5,
                1,
                2,
                0x07,
                vec![json!(1), json!("1.00"), json!("a")],
                0,
            )]
        };

        let original = to_events(rows(), &instances, "shop", FORK).expect("events");
        let restored = to_events(rows(), &instances, "shop", OTHER_FORK).expect("events");

        assert_ne!(original[0].id, restored[0].id);
    }

    #[test]
    fn given_renamed_table_should_keep_message_id() {
        let mut customers = users();
        customers.table = TableName::new("dbo", "customers");
        let rows = || {
            vec![row(
                5,
                1,
                2,
                0x07,
                vec![json!(1), json!("1.00"), json!("a")],
                0,
            )]
        };
        let (before_rename, after_rename) = ([users()], [customers]);

        let before = to_events(rows(), &before_rename, "shop", FORK).expect("events");
        let after = to_events(rows(), &after_rename, "shop", FORK).expect("events");

        assert_eq!(after[0].event.source.table, "customers");
        assert_eq!(before[0].id, after[0].id);
    }

    #[test]
    fn given_two_databases_with_same_lsn_should_hash_to_different_ids() {
        assert_ne!(
            message_id("shop", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2),
            message_id("billing", FORK, USERS_OBJECT_ID, position(5, 1, 1), 2)
        );
    }
}
