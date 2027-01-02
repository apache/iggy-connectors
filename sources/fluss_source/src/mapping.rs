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

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use fluss::metadata::{ArrayType, DataField, DataType, MapType, RowType};
use fluss::row::{
    ArrayView, ColumnarRow, DataGetters, InternalArray, InternalMap, InternalRow, MapView, RowView,
};
use iggy_connector_sdk::Error;
use serde::ser::{Error as _, SerializeMap};
use serde::{Serialize, Serializer};
use std::borrow::Cow;
use std::collections::HashMap;

const MILLIS_PER_SECOND: i64 = 1_000;
const NANOS_PER_MILLI: i64 = 1_000_000;

/// One row written as a JSON object straight into the payload, with the `metadata` entries
/// after the columns. Names and values are written from the schema and the Arrow batch as
/// they are read, without building a `serde_json::Value` or copying a column name per row.
///
/// Temporal values are formatted with their full fractional precision, the way the
/// PostgreSQL source formats them. A number of milliseconds would drop the microseconds of
/// the default `TIMESTAMP(6)`. `TIMESTAMP` carries no timezone and is written without one,
/// while `TIMESTAMP_LTZ` is an instant and is written in UTC.
pub struct JsonRow<'a, R: InternalRow> {
    row: &'a R,
    columns: &'a [Column],
    metadata: &'a [(&'a str, i64)],
}

impl<'a, R: InternalRow> JsonRow<'a, R> {
    pub(crate) const fn new(
        row: &'a R,
        columns: &'a [Column],
        metadata: &'a [(&'a str, i64)],
    ) -> Self {
        Self {
            row,
            columns,
            metadata,
        }
    }
}

/// One change of a primary-key table, in the shape the MSSQL source writes. A side that the
/// change does not have, or whose content is not known, is written as `null`.
#[derive(Serialize)]
pub struct ChangeEvent<'a> {
    pub(crate) source: ChangeSource<'a>,
    pub(crate) op: Operation,
    pub(crate) before: Option<JsonRow<'a, ColumnarRow>>,
    pub(crate) after: Option<JsonRow<'a, ColumnarRow>>,
}

/// Where a change comes from.
#[derive(Serialize)]
pub struct ChangeSource<'a> {
    pub(crate) database: &'a str,
    pub(crate) table: &'a str,
    #[serde(flatten)]
    pub(crate) position: Option<ChangePosition>,
}

/// The record a change was read from, written only while `include_metadata` is on.
#[derive(Serialize)]
pub struct ChangePosition {
    pub(crate) bucket: i32,
    pub(crate) offset: i64,
    pub(crate) timestamp: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Operation {
    Insert,
    Update,
    Delete,
}

/// A column written into the payload, with its position in the rows the scanner hands over.
/// The scanner reads every column of the table, so a projected column keeps its table
/// position rather than its place in the projection.
pub struct Column {
    pub(crate) position: usize,
    pub(crate) field: DataField,
}

impl<R: InternalRow> Serialize for JsonRow<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut object =
            serializer.serialize_map(Some(self.columns.len() + self.metadata.len()))?;
        for column in self.columns {
            let value = JsonValue {
                getters: self.row,
                position: column.position,
                data_type: column.field.data_type(),
                column: column.field.name(),
            };
            object.serialize_entry(column.field.name(), &value)?;
        }
        for (name, value) in self.metadata {
            object.serialize_entry(name, value)?;
        }
        object.end()
    }
}

/// Up to this many keys, a map finds its repeated keys with a scan, which needs no allocation
/// and no hashing. A larger map builds a table, since the scan grows with the square of the size.
const MAX_SCANNED_KEYS: usize = 32;

/// fluss-rs 1.0 reads a `TIME` value as milliseconds of the day. Rows written through the row
/// API hold nothing finer, but an appended Arrow batch can, and those digits would be dropped.
const MAX_TIME_PRECISION: u32 = 3;

/// Rejects column types that cannot be written in full, so a table with such a column fails at
/// startup instead of losing digits, or map entries whose keys share one text, without an error.
pub fn ensure_supported_types<'a>(
    fields: impl IntoIterator<Item = &'a DataField>,
) -> Result<(), Error> {
    for field in fields {
        if let Some((part, reason)) = unsupported_part(field.data_type()) {
            let data_type = field.data_type();
            let found = if part == data_type {
                format!("has type {part}")
            } else {
                format!("of type {data_type} holds a {part}")
            };
            return Err(Error::SchemaMismatch(format!(
                "column '{}' {found}, {reason}. Leave it out of columns to read the others",
                field.name()
            )));
        }
    }
    Ok(())
}

/// Why a primary key cannot hold a column of this type, if it cannot. Fluss keeps a row for each
/// of `NaN`, `Infinity` and `-Infinity`, which all become `null`, and for each of `0.0` and
/// `-0.0`, which compare as equal.
pub fn unsupported_key_reason(data_type: &DataType) -> Option<&'static str> {
    if matches!(data_type, DataType::Float(_) | DataType::Double(_)) {
        return Some("some of whose values JSON cannot tell apart");
    }
    unsupported_part(data_type).map(|(_, reason)| reason)
}

/// The first part of a type that cannot be mapped, with the reason. Looks inside arrays, maps
/// and rows too, since a nested `TIME` loses the same digits as a column.
fn unsupported_part(data_type: &DataType) -> Option<(&DataType, &'static str)> {
    match data_type {
        DataType::Time(time) => (time.precision() > MAX_TIME_PRECISION).then_some((
            data_type,
            "whose digits below a millisecond the Apache Fluss source cannot read yet",
        )),
        DataType::Array(array) => unsupported_part(array.get_element_type()),
        DataType::Map(map)
            if matches!(
                map.key_type(),
                DataType::Array(_) | DataType::Map(_) | DataType::Row(_)
            ) =>
        {
            Some((
                data_type,
                "whose key the Apache Fluss source cannot write as a JSON name",
            ))
        }
        DataType::Map(map) if holds_whole_seconds(map.key_type()) => Some((
            data_type,
            "whose keys in whole seconds fluss-rs 1.0 can read as another key, which would lose \
             an entry",
        )),
        DataType::Map(map) => {
            unsupported_part(map.key_type()).or_else(|| unsupported_part(map.value_type()))
        }
        DataType::Row(row) => row
            .fields()
            .iter()
            .find_map(|field| unsupported_part(field.data_type())),
        DataType::Boolean(_)
        | DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::Int(_)
        | DataType::BigInt(_)
        | DataType::Float(_)
        | DataType::Double(_)
        | DataType::Char(_)
        | DataType::String(_)
        | DataType::Decimal(_)
        | DataType::Date(_)
        | DataType::Timestamp(_)
        | DataType::TimestampLTz(_)
        | DataType::Bytes(_)
        | DataType::Binary(_) => None,
    }
}

/// fluss-rs 1.0 turns whole seconds into milliseconds without an overflow check, so two
/// timestamps far apart can read as one instant. `TIME(0)` overflows the same way, but it is the
/// default `TIME`, and a time of day stays far below the overflow.
fn holds_whole_seconds(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(timestamp) if timestamp.precision() == 0)
        || matches!(data_type, DataType::TimestampLTz(timestamp) if timestamp.precision() == 0)
}

/// One value, read through `DataGetters`, so the same code reads a column of a row, an element
/// of an array, a key or value of a map and a field of a nested row.
struct JsonValue<'a, G: DataGetters + ?Sized> {
    getters: &'a G,
    position: usize,
    data_type: &'a DataType,
    /// The column the value belongs to, named in errors.
    column: &'a str,
}

impl<G: DataGetters + ?Sized> Serialize for JsonValue<'_, G> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let getters = self.getters;
        let position = self.position;
        let name = self.column;
        let data_type = self.data_type;
        let read_error = |error: fluss::error::Error| column_read_error::<S::Error>(name, &error);
        let out_of_range = || {
            S::Error::custom(format_args!(
                "column '{name}' holds a {data_type} value outside the range that can be \
                 formatted"
            ))
        };

        if getters.is_null_at(position).map_err(read_error)? {
            return serializer.serialize_none();
        }

        match data_type {
            DataType::Boolean(_) => {
                serializer.serialize_bool(getters.get_boolean(position).map_err(read_error)?)
            }
            DataType::TinyInt(_) => {
                serializer.serialize_i8(getters.get_byte(position).map_err(read_error)?)
            }
            DataType::SmallInt(_) => {
                serializer.serialize_i16(getters.get_short(position).map_err(read_error)?)
            }
            DataType::Int(_) => {
                serializer.serialize_i32(getters.get_int(position).map_err(read_error)?)
            }
            DataType::BigInt(_) => {
                serializer.serialize_i64(getters.get_long(position).map_err(read_error)?)
            }
            // serde_json writes NaN and infinity as null, since JSON has no encoding for them.
            // A `FLOAT` stays an `f32`, since widened to `f64` its 0.1 is written as
            // 0.10000000149011612.
            DataType::Float(_) => {
                serializer.serialize_f32(getters.get_float(position).map_err(read_error)?)
            }
            DataType::Double(_) => {
                serializer.serialize_f64(getters.get_double(position).map_err(read_error)?)
            }
            DataType::Char(_) | DataType::String(_) => {
                serializer.serialize_str(text_at(getters, position, data_type).map_err(read_error)?)
            }
            DataType::Decimal(inner) => {
                let decimal = getters
                    .get_decimal(position, inner.precision() as usize, inner.scale() as usize)
                    .map_err(read_error)?;
                // `BigDecimal`'s `Display` writes a value with more than five zeros after the
                // point, such as 0.00000012, as `1.2E-7`.
                serializer.serialize_str(&decimal.to_big_decimal().to_plain_string())
            }
            DataType::Date(_) => {
                let days = getters.get_date(position).map_err(read_error)?.get_inner();
                serializer.collect_str(&NaiveDate::from_epoch_days(days).ok_or_else(out_of_range)?)
            }
            DataType::Time(_) => {
                let millis = getters.get_time(position).map_err(read_error)?.get_inner();
                serializer.collect_str(&time_of_day(millis).ok_or_else(out_of_range)?)
            }
            DataType::Timestamp(inner) => {
                let timestamp = getters
                    .get_timestamp_ntz(position, inner.precision())
                    .map_err(read_error)?;
                let instant = instant(
                    timestamp.get_millisecond(),
                    timestamp.get_nano_of_millisecond(),
                )
                .ok_or_else(out_of_range)?;
                serializer.collect_str(&instant.naive_utc())
            }
            DataType::TimestampLTz(inner) => {
                let timestamp = getters
                    .get_timestamp_ltz(position, inner.precision())
                    .map_err(read_error)?;
                let instant = instant(
                    timestamp.get_epoch_millisecond(),
                    timestamp.get_nano_of_millisecond(),
                )
                .ok_or_else(out_of_range)?
                .naive_utc();
                // The output of `DateTime::<Utc>::to_rfc3339`, written in pieces because that
                // call and `format` both build a `String` first.
                serializer.collect_str(&format_args!("{}T{}+00:00", instant.date(), instant.time()))
            }
            DataType::Bytes(_) => serializer.collect_str(&Base64Display::new(
                getters.get_bytes(position).map_err(read_error)?,
                &BASE64,
            )),
            DataType::Binary(inner) => serializer.collect_str(&Base64Display::new(
                getters
                    .get_binary(position, inner.length())
                    .map_err(read_error)?,
                &BASE64,
            )),
            DataType::Array(array) => {
                let elements = getters.get_array(position).map_err(read_error)?;
                serialize_array(serializer, &elements, array, name)
            }
            DataType::Map(map) => {
                let entries = getters.get_map(position).map_err(read_error)?;
                serialize_map(serializer, &entries, map, name)
            }
            DataType::Row(row) => {
                let values = getters.get_row(position).map_err(read_error)?;
                serialize_row(serializer, &values, row, name)
            }
        }
    }
}

fn serialize_array<S: Serializer>(
    serializer: S,
    elements: &ArrayView<'_>,
    array: &ArrayType,
    column: &str,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq((0..InternalArray::size(elements)).map(|index| JsonValue {
        getters: elements,
        position: index,
        data_type: array.get_element_type(),
        column,
    }))
}

fn serialize_row<S: Serializer>(
    serializer: S,
    values: &RowView<'_>,
    row: &RowType,
    column: &str,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(row.fields().iter().enumerate().map(|(index, field)| {
        let value = JsonValue {
            getters: values,
            position: index,
            data_type: field.data_type(),
            column,
        };
        (field.name(), value)
    }))
}

/// A map becomes a JSON object, with each key as the text its value form has. Readers disagree
/// on an object that repeats a name, some keep the first value and some the last, so a repeated
/// key is written once with its last value. The runtime does the same to every payload, but a
/// value it would drop has to be written first, and one that cannot be formatted fails the row.
fn serialize_map<S: Serializer>(
    serializer: S,
    entries: &MapView<'_>,
    map: &MapType,
    column: &str,
) -> Result<S::Ok, S::Error> {
    let size = InternalMap::size(entries);
    let key_at = |index| key_text::<S::Error>(entries.key_array(), index, map.key_type(), column);
    let value_at = |index| JsonValue {
        getters: entries.value_array(),
        position: index,
        data_type: map.value_type(),
        column,
    };
    if size < 2 {
        let entry = (size == 1)
            .then(|| key_at(0).map(|key| (key, value_at(0))))
            .transpose()?;
        return serializer.collect_map(entry);
    }
    let mut keys = Vec::with_capacity(size);
    for index in 0..size {
        keys.push(key_at(index)?);
    }
    if size <= MAX_SCANNED_KEYS {
        let last_entries = keys
            .iter()
            .enumerate()
            .filter(|(index, key)| !keys[index + 1..].contains(key));
        return serializer.collect_map(last_entries.map(|(index, key)| (key, value_at(index))));
    }
    let mut last_index: HashMap<&str, usize> = HashMap::with_capacity(size);
    for (index, key) in keys.iter().enumerate() {
        let _: Option<usize> = last_index.insert(key.as_ref(), index);
    }
    let repeats = last_index.len() < size;
    let last_entries = keys
        .iter()
        .enumerate()
        .filter(|(index, key)| !repeats || last_index.get(key.as_ref()) == Some(index));
    serializer.collect_map(last_entries.map(|(index, key)| (key, value_at(index))))
}

/// The text of a map key. A key of any other type than text, an integer or a float is written as
/// a JSON value first, so it reads the same as that value does elsewhere. No such value holds a
/// character that JSON escapes, so the quotes are all there is to take off. A null key has no
/// text, and `null` would read as the key of that name.
fn key_text<'a, E: serde::ser::Error>(
    keys: &'a dyn InternalArray,
    position: usize,
    data_type: &DataType,
    column: &str,
) -> Result<Cow<'a, str>, E> {
    let read_error = |error: fluss::error::Error| column_read_error::<E>(column, &error);
    if keys.is_null_at(position).map_err(read_error)? {
        return Err(E::custom(format_args!(
            "column '{column}' holds a map with a null key"
        )));
    }
    if matches!(data_type, DataType::Char(_) | DataType::String(_)) {
        let text = text_at(keys, position, data_type).map_err(read_error)?;
        return Ok(Cow::Borrowed(text));
    }
    // Integers are written with `ToString`, since `serde_json::to_string` reserves 128 bytes and
    // the map holds every key until it is written.
    if matches!(data_type, DataType::TinyInt(_)) {
        return Ok(Cow::Owned(
            keys.get_byte(position).map_err(read_error)?.to_string(),
        ));
    }
    if matches!(data_type, DataType::SmallInt(_)) {
        return Ok(Cow::Owned(
            keys.get_short(position).map_err(read_error)?.to_string(),
        ));
    }
    if matches!(data_type, DataType::Int(_)) {
        return Ok(Cow::Owned(
            keys.get_int(position).map_err(read_error)?.to_string(),
        ));
    }
    if matches!(data_type, DataType::BigInt(_)) {
        return Ok(Cow::Owned(
            keys.get_long(position).map_err(read_error)?.to_string(),
        ));
    }
    if matches!(data_type, DataType::Float(_)) {
        return number_text(keys.get_float(position).map_err(read_error)?);
    }
    if matches!(data_type, DataType::Double(_)) {
        return number_text(keys.get_double(position).map_err(read_error)?);
    }
    let mut json = serde_json::to_string(&JsonValue {
        getters: keys,
        position,
        data_type,
        column,
    })
    .map_err(E::custom)?;
    json.retain(|character| character != '"');
    Ok(Cow::Owned(json))
}

/// The text of a `FLOAT` or `DOUBLE` key. As a value `NaN` and both infinities are `null`, since
/// JSON has no such number. As keys they would all share that one name, and only the last of them
/// would stay.
fn number_text<E: serde::ser::Error>(
    number: impl Copy + Into<f64> + Serialize,
) -> Result<Cow<'static, str>, E> {
    let wide: f64 = number.into();
    if wide.is_nan() {
        Ok(Cow::Borrowed("NaN"))
    } else if wide == f64::INFINITY {
        Ok(Cow::Borrowed("Infinity"))
    } else if wide == f64::NEG_INFINITY {
        Ok(Cow::Borrowed("-Infinity"))
    } else {
        // Written from `number`, since an `f32` widened to `f64` has more digits.
        serde_json::to_string(&number)
            .map(Cow::Owned)
            .map_err(E::custom)
    }
}

fn column_read_error<E: serde::ser::Error>(column: &str, error: &fluss::error::Error) -> E {
    E::custom(format_args!("failed to read column '{column}': {error}"))
}

fn text_at<'a, G: DataGetters + ?Sized>(
    getters: &'a G,
    position: usize,
    data_type: &DataType,
) -> fluss::error::Result<&'a str> {
    if let DataType::Char(inner) = data_type {
        getters.get_char(position, inner.length() as usize)
    } else {
        getters.get_string(position)
    }
}

/// Fluss keeps a timestamp as epoch milliseconds plus the nanoseconds within that
/// millisecond. Euclidean division keeps a pre-epoch value's fraction positive, so -1 ms is
/// 23:59:59.999 of the previous day rather than an invalid negative fraction.
fn instant(epoch_millis: i64, nano_of_millisecond: i32) -> Option<DateTime<Utc>> {
    let seconds = epoch_millis.div_euclid(MILLIS_PER_SECOND);
    let nanos = epoch_millis.rem_euclid(MILLIS_PER_SECOND) * NANOS_PER_MILLI
        + i64::from(nano_of_millisecond);
    DateTime::from_timestamp(seconds, u32::try_from(nanos).ok()?)
}

/// Fluss keeps `TIME` as milliseconds since midnight.
fn time_of_day(millis: i32) -> Option<NaiveTime> {
    let millis = i64::from(millis);
    NaiveTime::from_num_seconds_from_midnight_opt(
        u32::try_from(millis.div_euclid(MILLIS_PER_SECOND)).ok()?,
        u32::try_from(millis.rem_euclid(MILLIS_PER_SECOND) * NANOS_PER_MILLI).ok()?,
    )
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "The tests cut random 64-bit values down to the width of each column type"
)]
mod tests {
    use super::*;
    use crate::nested_values::{
        DEEPEST_MAP_LEVELS, deepest_map, deepest_map_type, fluss_map, int_array, student,
        student_type,
    };
    use crate::tests::arrow_reader;
    use base64::Engine;
    use fluss::metadata::DataTypes;
    use fluss::row::{
        Date, Datum, Decimal, FlussArrayWriter, GenericRow, Time, TimestampLtz, TimestampNtz,
    };
    use serde_json::Value;
    use std::ops::Range;
    use std::slice;
    use std::thread;

    fn field(name: &str, data_type: DataType) -> DataField {
        DataField::new(name, data_type, None)
    }

    /// Every field, at its own position.
    fn columns(fields: &[DataField]) -> Vec<Column> {
        fields
            .iter()
            .enumerate()
            .map(|(position, field)| Column {
                position,
                field: field.clone(),
            })
            .collect()
    }

    fn to_json(row: &GenericRow, fields: &[DataField]) -> Value {
        let payload = serde_json::to_vec(&JsonRow::new(row, &columns(fields), &[]))
            .expect("Failed to map row");
        serde_json::from_slice(&payload).expect("The payload should be JSON")
    }

    #[test]
    fn given_temporal_columns_when_mapped_should_keep_full_precision() {
        let fields = vec![
            field("date", DataTypes::date()),
            field("time", DataTypes::time_with_precision(3)),
            field("timestamp", DataTypes::timestamp()),
            field("timestamp_nanos", DataTypes::timestamp_with_precision(9)),
            field("timestamp_ltz", DataTypes::timestamp_ltz()),
        ];
        let mut row = GenericRow::new(5);
        row.set_field(0, Date::new(19_782));
        row.set_field(1, Time::new(45_296_789));
        row.set_field(
            2,
            TimestampNtz::from_millis_nanos(1_700_000_000_123, 456_000)
                .expect("Failed to build timestamp"),
        );
        row.set_field(
            3,
            TimestampNtz::from_millis_nanos(1_700_000_000_123, 456_789)
                .expect("Failed to build timestamp"),
        );
        row.set_field(
            4,
            TimestampLtz::from_millis_nanos(1_700_000_000_123, 456_000)
                .expect("Failed to build timestamp"),
        );

        let object = to_json(&row, &fields);

        assert_eq!(object["date"], Value::from("2024-02-29"));
        assert_eq!(object["time"], Value::from("12:34:56.789"));
        assert_eq!(
            object["timestamp"],
            Value::from("2023-11-14 22:13:20.123456")
        );
        assert_eq!(
            object["timestamp_nanos"],
            Value::from("2023-11-14 22:13:20.123456789")
        );
        assert_eq!(
            object["timestamp_ltz"],
            Value::from("2023-11-14T22:13:20.123456+00:00")
        );
    }

    #[test]
    fn given_timestamp_before_the_epoch_when_mapped_should_borrow_from_the_previous_second() {
        let fields = vec![field("timestamp", DataTypes::timestamp_with_precision(3))];
        let mut row = GenericRow::new(1);
        row.set_field(
            0,
            TimestampNtz::from_millis_nanos(-1, 0).expect("Failed to build timestamp"),
        );

        let object = to_json(&row, &fields);

        assert_eq!(object["timestamp"], Value::from("1969-12-31 23:59:59.999"));
    }

    #[test]
    fn given_date_beyond_what_can_be_formatted_should_fail_naming_the_column() {
        let fields = vec![field("shipped_on", DataTypes::date())];
        let mut row = GenericRow::new(1);
        row.set_field(0, Date::new(i32::MAX));

        let error = serde_json::to_vec(&JsonRow::new(&row, &columns(&fields), &[]))
            .expect_err("A date chrono cannot hold should fail");

        assert!(error.to_string().contains("'shipped_on'"), "{error}");
    }

    #[test]
    fn given_small_decimal_when_mapped_should_write_it_without_an_exponent() {
        let fields = vec![
            field("positive", DataTypes::decimal(10, 8)),
            field("negative", DataTypes::decimal(10, 8)),
        ];
        let mut row = GenericRow::new(2);
        row.set_field(
            0,
            Decimal::from_unscaled_long(12, 10, 8).expect("Failed to build decimal"),
        );
        row.set_field(
            1,
            Decimal::from_unscaled_long(-12, 10, 8).expect("Failed to build decimal"),
        );

        let object = to_json(&row, &fields);

        assert_eq!(object["positive"], Value::from("0.00000012"));
        assert_eq!(object["negative"], Value::from("-0.00000012"));
    }

    #[test]
    fn given_decimal_and_fixed_width_columns_when_mapped_should_produce_strings() {
        let fields = vec![
            field("amount", DataTypes::decimal(10, 2)),
            field("code", DataTypes::char(5)),
            field("digest", DataTypes::binary(3)),
        ];
        let mut row = GenericRow::new(3);
        row.set_field(
            0,
            Decimal::from_unscaled_long(12_345, 10, 2).expect("Failed to build decimal"),
        );
        row.set_field(1, "abcde");
        row.set_field(2, [4u8, 5, 6].as_slice());

        let object = to_json(&row, &fields);

        assert_eq!(object["amount"], Value::from("123.45"));
        assert_eq!(object["code"], Value::from("abcde"));
        assert_eq!(object["digest"], Value::from(BASE64.encode([4u8, 5, 6])));
    }

    #[test]
    fn given_scalar_columns_when_mapped_should_produce_json_object() {
        let fields = vec![
            field("id", DataTypes::int()),
            field("name", DataTypes::string()),
            field("active", DataTypes::boolean()),
            field("ratio", DataTypes::double()),
            field("total", DataTypes::bigint()),
        ];
        let mut row = GenericRow::new(5);
        row.set_field(0, 7i32);
        row.set_field(1, "alice");
        row.set_field(2, true);
        row.set_field(3, 1.5f64);
        row.set_field(4, 90i64);

        let object = to_json(&row, &fields);

        assert_eq!(object["id"], Value::from(7));
        assert_eq!(object["name"], Value::from("alice"));
        assert_eq!(object["active"], Value::from(true));
        assert_eq!(object["ratio"], Value::from(1.5));
        assert_eq!(object["total"], Value::from(90));
    }

    #[test]
    fn given_unset_column_when_mapped_should_produce_null() {
        let fields = vec![
            field("id", DataTypes::int()),
            field("name", DataTypes::string()),
        ];
        let mut row = GenericRow::new(2);
        row.set_field(0, 1i32);

        let object = to_json(&row, &fields);

        assert_eq!(object["id"], Value::from(1));
        assert_eq!(object["name"], Value::Null);
    }

    #[test]
    fn given_binary_column_when_mapped_should_produce_base64() {
        let fields = vec![field("blob", DataTypes::bytes())];
        let mut row = GenericRow::new(1);
        row.set_field(0, [1u8, 2, 3].as_slice());

        let object = to_json(&row, &fields);

        assert_eq!(object["blob"], Value::from(BASE64.encode([1u8, 2, 3])));
    }

    #[test]
    fn given_scalar_columns_when_validated_should_be_accepted() {
        let fields = vec![
            field("a", DataTypes::string()),
            field("b", DataTypes::timestamp()),
            field("c", DataTypes::decimal(10, 2)),
        ];

        assert!(ensure_supported_types(&fields).is_ok());
    }

    #[test]
    fn given_time_column_up_to_millisecond_precision_when_validated_should_be_accepted() {
        let fields = vec![
            field("a", DataTypes::time()),
            field("b", DataTypes::time_with_precision(MAX_TIME_PRECISION)),
        ];

        assert!(ensure_supported_types(&fields).is_ok());
    }

    #[test]
    fn given_nested_columns_when_validated_should_be_accepted() {
        let fields = vec![
            field("tags", DataTypes::array(DataTypes::string())),
            field(
                "attributes",
                DataTypes::map(DataTypes::string(), DataTypes::time()),
            ),
            field(
                "by_id",
                DataTypes::map(DataTypes::int(), DataTypes::string()),
            ),
            field(
                "by_day",
                DataTypes::map(DataTypes::date(), DataTypes::int()),
            ),
            field(
                "by_second_of_day",
                DataTypes::map(DataTypes::time(), DataTypes::int()),
            ),
            field(
                "by_tenth_of_second",
                DataTypes::map(DataTypes::timestamp_with_precision(1), DataTypes::int()),
            ),
            field(
                "by_zoned_tenth_of_second",
                DataTypes::map(DataTypes::timestamp_ltz_with_precision(1), DataTypes::int()),
            ),
            field("created", DataTypes::timestamp_with_precision(0)),
            field(
                "seen",
                DataTypes::array(DataTypes::timestamp_ltz_with_precision(0)),
            ),
            field(
                "created_by_name",
                DataTypes::map(DataTypes::string(), DataTypes::timestamp_with_precision(0)),
            ),
            field(
                "address",
                DataTypes::row(vec![field("city", DataTypes::string())]),
            ),
        ];

        assert!(ensure_supported_types(&fields).is_ok());
    }

    #[test]
    fn given_time_finer_than_a_millisecond_inside_a_nested_column_when_validated_should_be_rejected()
     {
        let fine = || DataTypes::time_with_precision(MAX_TIME_PRECISION + 1);
        for data_type in [
            DataTypes::array(fine()),
            DataTypes::map(fine(), DataTypes::int()),
            DataTypes::map(DataTypes::string(), fine()),
            DataTypes::row(vec![field("at", fine())]),
            DataTypes::array(DataTypes::row(vec![field("at", fine())])),
        ] {
            let fields = vec![field("id", DataTypes::int()), field("nested", data_type)];

            let error = ensure_supported_types(&fields)
                .expect_err("A nested time finer than a millisecond should be rejected");

            assert!(
                matches!(&error, Error::SchemaMismatch(message)
                    if message.contains("'nested'") && message.contains("holds a TIME(4)")),
                "{}: {error}",
                fields[1].data_type()
            );
        }
    }

    #[test]
    fn given_column_of_an_unsupported_type_when_rejected_should_name_the_type_once() {
        for data_type in [
            DataTypes::time_with_precision(MAX_TIME_PRECISION + 1),
            DataTypes::time_with_precision(9),
            DataTypes::map(DataTypes::array(DataTypes::int()), DataTypes::int()),
            DataTypes::map(DataTypes::timestamp_with_precision(0), DataTypes::int()),
        ] {
            let expected = format!("column 'at' has type {data_type}, whose ");

            let error = ensure_supported_types(&[field("at", data_type)])
                .expect_err("The type should be rejected");

            assert!(
                matches!(&error, Error::SchemaMismatch(message) if message.starts_with(&expected)),
                "{error}"
            );
        }
    }

    #[test]
    fn given_map_keyed_by_a_nested_type_when_validated_should_be_rejected() {
        let keyed_by = |key_type| DataTypes::map(key_type, DataTypes::int());
        for data_type in [
            keyed_by(DataTypes::array(DataTypes::int())),
            keyed_by(DataTypes::map(DataTypes::int(), DataTypes::int())),
            keyed_by(DataTypes::row(vec![field("id", DataTypes::int())])),
            DataTypes::array(keyed_by(DataTypes::array(DataTypes::int()))),
        ] {
            let fields = vec![field("id", DataTypes::int()), field("nested", data_type)];

            let error = ensure_supported_types(&fields)
                .expect_err("A map keyed by a nested type should be rejected");

            assert!(
                matches!(&error, Error::SchemaMismatch(message)
                    if message.contains("'nested'")
                        && message.contains("cannot write as a JSON name")),
                "{}: {error}",
                fields[1].data_type()
            );
        }
    }

    #[test]
    fn given_map_keyed_by_whole_seconds_when_validated_should_be_rejected() {
        let keyed_by = |key_type| DataTypes::map(key_type, DataTypes::int());
        for data_type in [
            keyed_by(DataTypes::timestamp_with_precision(0)),
            keyed_by(DataTypes::timestamp_ltz_with_precision(0)),
            DataTypes::array(keyed_by(DataTypes::timestamp_with_precision(0))),
            DataTypes::row(vec![field(
                "seen",
                keyed_by(DataTypes::timestamp_ltz_with_precision(0)),
            )]),
        ] {
            let fields = vec![field("id", DataTypes::int()), field("nested", data_type)];

            let error = ensure_supported_types(&fields)
                .expect_err("A map keyed by whole seconds should be rejected");

            assert!(
                matches!(&error, Error::SchemaMismatch(message)
                    if message.contains("'nested'") && message.contains("keys in whole seconds")),
                "{}: {error}",
                fields[1].data_type()
            );
        }
    }

    /// The payload of the row as the scanner hands it over. The arrays and maps of a
    /// `GenericRow` are binary, and a binary array cannot read a map or a row element through
    /// `DataGetters` in fluss-rs 1.0, while the Arrow views read every level.
    fn columnar_json(row: &GenericRow, fields: &[DataField]) -> serde_json::Result<String> {
        let columnar = arrow_reader(&RowType::new(fields.to_vec()), slice::from_ref(row)).read(0);
        serde_json::to_string(&JsonRow::new(&columnar, &columns(fields), &[]))
    }

    /// The payload of a row whose one column, `map`, holds these entries.
    fn map_json<'a>(
        key_type: &DataType,
        value_type: &DataType,
        entries: Vec<(Datum<'a>, Datum<'a>)>,
    ) -> serde_json::Result<String> {
        let map_type = DataTypes::map(key_type.clone(), value_type.clone());
        let mut row = GenericRow::new(1);
        row.set_field(
            0,
            fluss_map(key_type, value_type, entries).expect("Failed to build map"),
        );
        columnar_json(&row, &[field("map", map_type)])
    }

    #[test]
    fn given_array_map_and_row_columns_when_mapped_should_write_nested_json() {
        let address_type = DataTypes::row(vec![
            field("city", DataTypes::string()),
            field("zip", DataTypes::int()),
        ]);
        let fields = vec![
            field("tags", DataTypes::array(DataTypes::int())),
            field(
                "attributes",
                DataTypes::map(DataTypes::string(), DataTypes::int()),
            ),
            field("address", address_type),
            field("missing", DataTypes::array(DataTypes::int())),
        ];
        let mut address = GenericRow::new(2);
        address.set_field(0, "Seoul");
        let mut row = GenericRow::new(4);
        row.set_field(
            0,
            int_array(&[Some(1), None, Some(3)]).expect("Failed to build array"),
        );
        row.set_field(
            1,
            fluss_map(
                &DataTypes::string(),
                &DataTypes::int(),
                vec![("a".into(), 1i32.into()), ("b".into(), Datum::Null)],
            )
            .expect("Failed to build map"),
        );
        row.set_field(2, Datum::Row(Box::new(address)));

        let payload = columnar_json(&row, &fields).expect("Failed to map row");

        assert_eq!(
            payload,
            r#"{"tags":[1,null,3],"attributes":{"a":1,"b":null},"address":{"city":"Seoul","zip":null},"missing":null}"#
        );
    }

    #[test]
    fn given_empty_and_null_nested_columns_when_mapped_should_tell_them_apart() {
        let map_type = DataTypes::map(DataTypes::string(), DataTypes::int());
        let row_type = DataTypes::row(vec![
            field("city", DataTypes::string()),
            field("zip", DataTypes::int()),
        ]);
        let fields = vec![
            field("empty_array", DataTypes::array(DataTypes::int())),
            field("empty_map", map_type.clone()),
            field("null_map", map_type),
            field("null_row", row_type.clone()),
            field("row_of_nulls", row_type),
        ];
        let mut row = GenericRow::new(5);
        row.set_field(0, int_array(&[]).expect("Failed to build array"));
        row.set_field(
            1,
            fluss_map(&DataTypes::string(), &DataTypes::int(), vec![])
                .expect("Failed to build map"),
        );
        row.set_field(4, Datum::Row(Box::new(GenericRow::new(2))));

        let payload = columnar_json(&row, &fields).expect("Failed to map row");

        assert_eq!(
            payload,
            r#"{"empty_array":[],"empty_map":{},"null_map":null,"null_row":null,"row_of_nulls":{"city":null,"zip":null}}"#
        );
    }

    #[test]
    fn given_map_that_repeats_a_text_key_when_mapped_should_keep_the_last_value() {
        for key_type in [DataTypes::string(), DataTypes::char(1)] {
            let entries = vec![
                ("a".into(), 1i32.into()),
                ("b".into(), 2i32.into()),
                ("a".into(), 3i32.into()),
            ];

            let payload =
                map_json(&key_type, &DataTypes::int(), entries).expect("Failed to map row");

            assert_eq!(payload, r#"{"map":{"b":2,"a":3}}"#, "{key_type}");
        }
    }

    /// A map of more than `MAX_SCANNED_KEYS` keys finds its repeats through a table.
    #[test]
    fn given_large_map_that_repeats_a_key_when_mapped_should_keep_the_last_value() {
        let size = MAX_SCANNED_KEYS + 8;
        let mut entries: Vec<(Datum, Datum)> = (0..size - 1)
            .map(|index| {
                let key = i32::try_from(index).expect("Index should fit an INT");
                (Datum::from(key), Datum::from(1i32))
            })
            .collect();
        entries.push((Datum::from(5i32), Datum::from(2i32)));

        let payload =
            map_json(&DataTypes::int(), &DataTypes::int(), entries).expect("Failed to map row");

        let mut expected: Vec<String> = (0..size - 1)
            .filter(|index| *index != 5)
            .map(|index| format!(r#""{index}":1"#))
            .collect();
        expected.push(r#""5":2"#.to_owned());
        assert_eq!(payload, format!(r#"{{"map":{{{}}}}}"#, expected.join(",")));
    }

    /// The runtime keeps the last value of a repeated name too, but only after the row got
    /// through the mapping, where the value it drops would fail the row.
    #[test]
    fn given_repeated_key_whose_first_value_cannot_be_formatted_should_still_map_the_row() {
        let entries = vec![
            ("new year".into(), Date::new(i32::MAX).into()),
            ("new year".into(), Date::new(0).into()),
        ];

        let payload =
            map_json(&DataTypes::string(), &DataTypes::date(), entries).expect("Failed to map row");

        assert_eq!(payload, r#"{"map":{"new year":"1970-01-01"}}"#);
    }

    #[test]
    fn given_map_with_keys_that_are_not_text_when_mapped_should_write_them_as_text() {
        let decimal = Decimal::from_unscaled_long(12, 10, 8).expect("Failed to build decimal");
        let timestamp = TimestampNtz::from_millis_nanos(1_700_000_000_123, 456_000)
            .expect("Failed to build timestamp");
        let zoned = TimestampLtz::from_millis_nanos(1_700_000_000_123, 456_000)
            .expect("Failed to build timestamp");
        let bytes = [1u8, 2, 3];
        for (key_type, key, expected) in [
            (DataTypes::boolean(), Datum::from(true), "true"),
            (DataTypes::tinyint(), Datum::from(i8::MIN), "-128"),
            (DataTypes::smallint(), Datum::from(i16::MIN), "-32768"),
            (
                DataTypes::bigint(),
                Datum::from(i64::MIN),
                "-9223372036854775808",
            ),
            (DataTypes::float(), Datum::from(0.1f32), "0.1"),
            (
                DataTypes::decimal(10, 8),
                Datum::from(decimal),
                "0.00000012",
            ),
            (
                DataTypes::date(),
                Datum::from(Date::new(19_782)),
                "2024-02-29",
            ),
            (
                DataTypes::time(),
                Datum::from(Time::new(45_296_000)),
                "12:34:56",
            ),
            (
                DataTypes::timestamp(),
                Datum::from(timestamp),
                "2023-11-14 22:13:20.123456",
            ),
            (
                DataTypes::timestamp_ltz(),
                Datum::from(zoned),
                "2023-11-14T22:13:20.123456+00:00",
            ),
            (DataTypes::bytes(), Datum::from(bytes.as_slice()), "AQID"),
            (DataTypes::binary(3), Datum::from(bytes.as_slice()), "AQID"),
        ] {
            let payload = map_json(&key_type, &DataTypes::int(), vec![(key, 7i32.into())])
                .expect("Failed to map row");

            assert_eq!(
                payload,
                format!(r#"{{"map":{{"{expected}":7}}}}"#),
                "{key_type}"
            );
        }
    }

    /// As values these are all `null`, and one shared name would leave only the last entry.
    #[test]
    fn given_map_with_keys_that_are_not_finite_when_mapped_should_keep_every_entry() {
        let floats: [Datum; 4] = [
            f32::NAN.into(),
            f32::INFINITY.into(),
            f32::NEG_INFINITY.into(),
            0.5f32.into(),
        ];
        let doubles: [Datum; 4] = [
            f64::NAN.into(),
            f64::INFINITY.into(),
            f64::NEG_INFINITY.into(),
            0.5f64.into(),
        ];
        for (key_type, keys) in [(DataTypes::float(), floats), (DataTypes::double(), doubles)] {
            let entries = keys.into_iter().zip((1i32..).map(Datum::from)).collect();

            let payload =
                map_json(&key_type, &DataTypes::int(), entries).expect("Failed to map row");

            assert_eq!(
                payload, r#"{"map":{"NaN":1,"Infinity":2,"-Infinity":3,"0.5":4}}"#,
                "{key_type}"
            );
        }
    }

    #[test]
    fn given_text_key_that_needs_escaping_when_mapped_should_come_back_unchanged() {
        let key = "say \"hi\" \\ \n 한글";
        for key_type in [DataTypes::string(), DataTypes::char(15)] {
            let entries = vec![(key.into(), 1i32.into())];

            let payload =
                map_json(&key_type, &DataTypes::int(), entries).expect("Failed to map row");
            let object: Value = serde_json::from_str(&payload).expect("The payload should be JSON");

            assert_eq!(
                object["map"].get(key),
                Some(&Value::from(1)),
                "{key_type}: {payload}"
            );
        }
    }

    #[test]
    fn given_map_that_repeats_a_number_key_when_mapped_should_keep_the_last_value() {
        for (key_type, repeated, other, expected) in [
            (
                DataTypes::int(),
                Datum::from(1i32),
                Datum::from(2i32),
                r#"{"map":{"1":"b","2":null}}"#,
            ),
            (
                DataTypes::float(),
                Datum::from(f32::NAN),
                Datum::from(0.5f32),
                r#"{"map":{"NaN":"b","0.5":null}}"#,
            ),
            (
                DataTypes::double(),
                Datum::from(f64::NAN),
                Datum::from(0.5f64),
                r#"{"map":{"NaN":"b","0.5":null}}"#,
            ),
        ] {
            let entries = vec![
                (repeated.clone(), "a".into()),
                (repeated, "b".into()),
                (other, Datum::Null),
            ];

            let payload =
                map_json(&key_type, &DataTypes::string(), entries).expect("Failed to map row");

            assert_eq!(payload, expected, "{key_type}");
        }
    }

    #[test]
    fn given_map_key_that_cannot_be_formatted_should_fail_naming_the_column() {
        for (key_type, valid, invalid) in [
            (
                DataTypes::date(),
                Datum::from(Date::new(0)),
                Datum::from(Date::new(i32::MAX)),
            ),
            (
                DataTypes::time_with_precision(3),
                Datum::from(Time::new(0)),
                Datum::from(Time::new(i32::MAX)),
            ),
            (
                DataTypes::timestamp_with_precision(3),
                Datum::from(TimestampNtz::new(0)),
                Datum::from(TimestampNtz::new(i64::MAX)),
            ),
            (
                DataTypes::timestamp_ltz_with_precision(3),
                Datum::from(TimestampLtz::new(0)),
                Datum::from(TimestampLtz::new(i64::MAX)),
            ),
        ] {
            for keys in [vec![invalid.clone()], vec![valid, invalid]] {
                let entries = keys.into_iter().map(|key| (key, 1i32.into())).collect();

                let error = map_json(&key_type, &DataTypes::int(), entries)
                    .expect_err("A key chrono cannot hold should fail")
                    .to_string();

                assert!(
                    error.contains("column 'map'") && error.contains("outside the range"),
                    "{key_type}: {error}"
                );
            }
        }
    }

    /// Neither the map writer nor the Arrow decoder of fluss-rs 1.0 lets a null key through, so
    /// the key is read from an array.
    #[test]
    fn given_null_map_key_should_fail_naming_the_column() {
        for key_type in [
            DataTypes::string(),
            DataTypes::char(3),
            DataTypes::int(),
            DataTypes::float(),
            DataTypes::double(),
        ] {
            let mut keys = FlussArrayWriter::new(1, &key_type);
            keys.set_null_at(0);
            let keys = keys.complete().expect("Failed to build array");

            let error = key_text::<serde_json::Error>(&keys, 0, &key_type, "by_id")
                .expect_err("A null key should fail");

            assert_eq!(
                error.to_string(),
                "column 'by_id' holds a map with a null key",
                "{key_type}"
            );
        }
    }

    #[test]
    fn given_deeply_nested_column_when_mapped_should_write_every_level() {
        let fields = vec![field("students", DataTypes::array(student_type()))];
        let mut students = FlussArrayWriter::new(2, &student_type());
        students
            .write_row(
                0,
                &student(7, &[10, i64::MAX]).expect("Failed to build row"),
            )
            .expect("Failed to write row");
        students.set_null_at(1);
        let mut row = GenericRow::new(1);
        row.set_field(0, students.complete().expect("Failed to build array"));

        let payload = columnar_json(&row, &fields).expect("Failed to map row");

        assert_eq!(
            payload,
            r#"{"students":[{"id":7,"scores":{"math":[10,9223372036854775807]}},null]}"#
        );
    }

    /// The stack of a tokio worker thread, where the SDK runs `poll`.
    const WORKER_STACK: usize = 2 * 1024 * 1024;

    #[test]
    fn given_map_at_the_deepest_level_fluss_rs_loads_when_mapped_should_fit_a_worker_stack() {
        // fluss-rs needs more stack than the mapping to write a value this deep and to decode it,
        // so the row is built and decoded on a larger stack, as the source does for the decode.
        let (row, fields) = stacker::grow(16 * WORKER_STACK, || {
            let mut row = GenericRow::new(1);
            row.set_field(0, deepest_map().expect("Failed to build map"));
            let fields = vec![field("deep", deepest_map_type())];
            let reader = arrow_reader(&RowType::new(fields.clone()), slice::from_ref(&row));
            (reader.read(0), fields)
        });

        let payload = thread::Builder::new()
            .stack_size(WORKER_STACK)
            .spawn(move || serde_json::to_string(&JsonRow::new(&row, &columns(&fields), &[])))
            .expect("Failed to start a thread")
            .join()
            .expect("Mapping the row panicked")
            .expect("Failed to map row");

        assert_eq!(
            payload,
            format!(
                r#"{{"deep":{}7{}}}"#,
                r#"{"k":"#.repeat(DEEPEST_MAP_LEVELS),
                "}".repeat(DEEPEST_MAP_LEVELS)
            )
        );
    }

    #[test]
    fn given_maps_inside_an_array_and_a_map_when_mapped_should_write_them() {
        let inner_type = DataTypes::map(DataTypes::string(), DataTypes::int());
        let inner = fluss_map(
            &DataTypes::string(),
            &DataTypes::int(),
            vec![("a".into(), 1i32.into())],
        )
        .expect("Failed to build map");
        let mut list = FlussArrayWriter::new(2, &inner_type);
        list.write_map(0, &inner);
        list.set_null_at(1);
        let fields = vec![
            field("list", DataTypes::array(inner_type.clone())),
            field(
                "nested",
                DataTypes::map(DataTypes::string(), inner_type.clone()),
            ),
        ];
        let mut row = GenericRow::new(2);
        row.set_field(0, list.complete().expect("Failed to build array"));
        row.set_field(
            1,
            fluss_map(
                &DataTypes::string(),
                &inner_type,
                vec![("x".into(), inner.into()), ("y".into(), Datum::Null)],
            )
            .expect("Failed to build map"),
        );

        let payload = columnar_json(&row, &fields).expect("Failed to map row");

        assert_eq!(
            payload,
            r#"{"list":[{"a":1},null],"nested":{"x":{"a":1},"y":null}}"#
        );
    }

    #[test]
    fn given_nested_scalars_when_mapped_should_format_them_like_columns() {
        let fields = vec![
            field("times", DataTypes::array(DataTypes::time_with_precision(3))),
            field("amounts", DataTypes::array(DataTypes::decimal(10, 8))),
            field("blobs", DataTypes::array(DataTypes::bytes())),
            field("ratios", DataTypes::array(DataTypes::float())),
        ];
        let mut times = FlussArrayWriter::new(1, &DataTypes::time_with_precision(3));
        times.write_time(0, Time::new(45_296_789));
        let mut amounts = FlussArrayWriter::new(1, &DataTypes::decimal(10, 8));
        amounts.write_decimal(
            0,
            &Decimal::from_unscaled_long(12, 10, 8).expect("Failed to build decimal"),
            10,
        );
        let mut blobs = FlussArrayWriter::new(1, &DataTypes::bytes());
        blobs.write_binary_bytes(0, &[1u8, 2, 3]);
        let mut ratios = FlussArrayWriter::new(2, &DataTypes::float());
        ratios.write_float(0, 0.1);
        ratios.write_float(1, f32::NAN);
        let mut row = GenericRow::new(4);
        for (position, writer) in [times, amounts, blobs, ratios].into_iter().enumerate() {
            row.set_field(position, writer.complete().expect("Failed to build array"));
        }

        let payload = columnar_json(&row, &fields).expect("Failed to map row");

        assert_eq!(
            payload,
            format!(
                r#"{{"times":["12:34:56.789"],"amounts":["0.00000012"],"blobs":["{}"],"ratios":[0.1,null]}}"#,
                BASE64.encode([1u8, 2, 3])
            )
        );
    }

    #[test]
    fn given_nested_date_beyond_what_can_be_formatted_should_fail_naming_the_column() {
        let too_late = || Date::new(i32::MAX);
        let dates_by_name = |entries| {
            fluss_map(&DataTypes::string(), &DataTypes::date(), entries)
                .expect("Failed to build map")
        };
        let mut dates = FlussArrayWriter::new(1, &DataTypes::date());
        dates.write_date(0, too_late());
        let mut date_row = GenericRow::new(1);
        date_row.set_field(0, too_late());
        let map_type = DataTypes::map(DataTypes::string(), DataTypes::date());
        let cases: [(DataType, Datum); 4] = [
            (
                DataTypes::array(DataTypes::date()),
                dates.complete().expect("Failed to build array").into(),
            ),
            (
                map_type.clone(),
                dates_by_name(vec![("new year".into(), too_late().into())]).into(),
            ),
            (
                map_type,
                dates_by_name(vec![
                    ("new year".into(), Date::new(0).into()),
                    ("new year".into(), too_late().into()),
                ])
                .into(),
            ),
            (
                DataTypes::row(vec![field("new_year", DataTypes::date())]),
                Datum::Row(Box::new(date_row)),
            ),
        ];
        for (data_type, value) in cases {
            let fields = vec![field("holidays", data_type)];
            let mut row = GenericRow::new(1);
            row.set_field(0, value);

            let error = columnar_json(&row, &fields)
                .expect_err("A nested date chrono cannot hold should fail");

            assert!(
                error.to_string().contains("'holidays'"),
                "{}: {error}",
                fields[0].data_type()
            );
        }
    }

    #[test]
    fn given_projected_columns_should_read_their_table_positions_in_the_requested_order() {
        let mut row = GenericRow::new(3);
        row.set_field(0, 7i32);
        row.set_field(1, "left out");
        row.set_field(2, "kept");
        let projected = vec![
            Column {
                position: 2,
                field: field("payload", DataTypes::string()),
            },
            Column {
                position: 0,
                field: field("id", DataTypes::int()),
            },
        ];

        let payload =
            serde_json::to_string(&JsonRow::new(&row, &projected, &[])).expect("Failed to map row");

        assert_eq!(payload, r#"{"payload":"kept","id":7}"#);
    }

    #[test]
    fn given_non_finite_floats_should_map_to_null() {
        let fields = vec![
            field("nan", DataTypes::double()),
            field("infinite", DataTypes::float()),
            field("finite", DataTypes::double()),
        ];
        let mut row = GenericRow::new(3);
        row.set_field(0, f64::NAN);
        row.set_field(1, f32::INFINITY);
        row.set_field(2, 2.5f64);

        let object = to_json(&row, &fields);

        assert_eq!(object["nan"], Value::Null);
        assert_eq!(object["infinite"], Value::Null);
        assert_eq!(object["finite"], Value::from(2.5));
    }

    #[test]
    fn given_float_column_when_mapped_should_write_its_shortest_form() {
        let fields = vec![field("ratio", DataTypes::float())];
        let mut row = GenericRow::new(1);
        row.set_field(0, 0.1f32);

        let payload = serde_json::to_string(&JsonRow::new(&row, &columns(&fields), &[]))
            .expect("Failed to map row");

        assert_eq!(payload, r#"{"ratio":0.1}"#);
    }

    #[test]
    fn given_integer_extremes_when_mapped_should_keep_every_digit() {
        let fields = vec![
            field("tiny_min", DataTypes::tinyint()),
            field("tiny_max", DataTypes::tinyint()),
            field("small_min", DataTypes::smallint()),
            field("small_max", DataTypes::smallint()),
            field("int_min", DataTypes::int()),
            field("int_max", DataTypes::int()),
            field("big_min", DataTypes::bigint()),
            field("big_max", DataTypes::bigint()),
        ];
        let mut row = GenericRow::new(8);
        row.set_field(0, i8::MIN);
        row.set_field(1, i8::MAX);
        row.set_field(2, i16::MIN);
        row.set_field(3, i16::MAX);
        row.set_field(4, i32::MIN);
        row.set_field(5, i32::MAX);
        row.set_field(6, i64::MIN);
        row.set_field(7, i64::MAX);

        let payload = serde_json::to_string(&JsonRow::new(&row, &columns(&fields), &[]))
            .expect("Failed to map row");

        assert_eq!(
            payload,
            r#"{"tiny_min":-128,"tiny_max":127,"small_min":-32768,"small_max":32767,"int_min":-2147483648,"int_max":2147483647,"big_min":-9223372036854775808,"big_max":9223372036854775807}"#
        );
    }

    #[test]
    fn given_text_that_needs_escaping_when_mapped_should_come_back_unchanged() {
        let values = [
            "",
            "quote \" and backslash \\",
            "line\nbreak\ttab\rreturn",
            "\u{0001}\u{001f}\u{007f}",
            "한글 🚀 é",
            "</script>",
        ];
        let mut fields: Vec<DataField> = (0..values.len())
            .map(|index| field(&format!("text_{index}"), DataTypes::string()))
            .collect();
        fields.push(field("quo\"ted\\name", DataTypes::string()));
        let mut row = GenericRow::new(fields.len());
        for (index, value) in values.iter().enumerate() {
            row.set_field(index, *value);
        }
        row.set_field(values.len(), "under an escaped name");

        let object = to_json(&row, &fields);

        for (index, value) in values.iter().enumerate() {
            assert_eq!(object[format!("text_{index}")], Value::from(*value));
        }
        assert_eq!(
            object["quo\"ted\\name"],
            Value::from("under an escaped name")
        );
    }

    #[test]
    fn given_empty_bytes_when_mapped_should_produce_an_empty_string() {
        let fields = vec![field("blob", DataTypes::bytes())];
        let mut row = GenericRow::new(1);
        row.set_field(0, [0u8; 0].as_slice());

        let object = to_json(&row, &fields);

        assert_eq!(object["blob"], Value::from(""));
    }

    #[test]
    fn given_decimals_at_the_edges_when_mapped_should_write_every_digit() {
        // 38 digits do not fit an i64, so these take the client's unscaled-bytes form.
        let wide: i128 = 12_345_678_901_234_567_890_123_456_789_123_456_789;
        let fields = vec![
            field("zero", DataTypes::decimal(10, 2)),
            field("negative", DataTypes::decimal(10, 2)),
            field("whole", DataTypes::decimal(10, 0)),
            field("trailing_zeros", DataTypes::decimal(10, 2)),
            field("wide", DataTypes::decimal(38, 9)),
            field("wide_negative", DataTypes::decimal(38, 9)),
        ];
        let compact = |unscaled, scale| {
            Decimal::from_unscaled_long(unscaled, 10, scale).expect("Failed to build decimal")
        };
        let mut row = GenericRow::new(6);
        row.set_field(0, compact(0, 2));
        row.set_field(1, compact(-12_345, 2));
        row.set_field(2, compact(42, 0));
        row.set_field(3, compact(100, 2));
        row.set_field(
            4,
            Decimal::from_unscaled_bytes(&wide.to_be_bytes(), 38, 9)
                .expect("Failed to build decimal"),
        );
        row.set_field(
            5,
            Decimal::from_unscaled_bytes(&(-wide).to_be_bytes(), 38, 9)
                .expect("Failed to build decimal"),
        );

        let object = to_json(&row, &fields);

        assert_eq!(object["zero"], Value::from("0.00"));
        assert_eq!(object["negative"], Value::from("-123.45"));
        assert_eq!(object["whole"], Value::from("42"));
        assert_eq!(object["trailing_zeros"], Value::from("1.00"));
        assert_eq!(
            object["wide"],
            Value::from("12345678901234567890123456789.123456789")
        );
        assert_eq!(
            object["wide_negative"],
            Value::from("-12345678901234567890123456789.123456789")
        );
    }

    #[test]
    fn given_temporal_values_at_the_edges_when_mapped_should_format_them() {
        let fields = vec![
            field("epoch_day", DataTypes::date()),
            field("day_before_epoch", DataTypes::date()),
            field("midnight", DataTypes::time_with_precision(3)),
            field("last_millisecond", DataTypes::time_with_precision(3)),
            field("whole_second", DataTypes::timestamp_with_precision(0)),
            field(
                "ltz_before_epoch",
                DataTypes::timestamp_ltz_with_precision(3),
            ),
            field("ltz_whole_second", DataTypes::timestamp_ltz()),
        ];
        let mut row = GenericRow::new(7);
        row.set_field(0, Date::new(0));
        row.set_field(1, Date::new(-1));
        row.set_field(2, Time::new(0));
        row.set_field(3, Time::new(86_399_999));
        row.set_field(4, TimestampNtz::new(1_700_000_000_000));
        row.set_field(5, TimestampLtz::new(-1));
        row.set_field(6, TimestampLtz::new(1_700_000_000_000));

        let object = to_json(&row, &fields);

        assert_eq!(object["epoch_day"], Value::from("1970-01-01"));
        assert_eq!(object["day_before_epoch"], Value::from("1969-12-31"));
        assert_eq!(object["midnight"], Value::from("00:00:00"));
        assert_eq!(object["last_millisecond"], Value::from("23:59:59.999"));
        assert_eq!(object["whole_second"], Value::from("2023-11-14 22:13:20"));
        assert_eq!(
            object["ltz_before_epoch"],
            Value::from("1969-12-31T23:59:59.999+00:00")
        );
        assert_eq!(
            object["ltz_whole_second"],
            Value::from("2023-11-14T22:13:20+00:00")
        );
    }

    #[test]
    fn given_time_outside_a_day_should_fail_naming_the_column() {
        let fields = vec![field("opened_at", DataTypes::time_with_precision(3))];

        for millis in [-1, 86_400_000, i32::MAX, i32::MIN] {
            let mut row = GenericRow::new(1);
            row.set_field(0, Time::new(millis));

            let error = serde_json::to_vec(&JsonRow::new(&row, &columns(&fields), &[]))
                .expect_err("A time outside a day should fail");

            assert!(
                error.to_string().contains("'opened_at'"),
                "{millis}: {error}"
            );
        }
    }

    #[test]
    fn given_timestamp_beyond_what_can_be_formatted_should_fail_naming_the_column() {
        let fields = vec![
            field("created_at", DataTypes::timestamp()),
            field("seen_at", DataTypes::timestamp_ltz()),
        ];

        for millis in [i64::MAX, i64::MIN] {
            let mut local = GenericRow::new(2);
            local.set_field(0, TimestampNtz::new(millis));
            local.set_field(1, TimestampLtz::new(0));
            let local_error = serde_json::to_vec(&JsonRow::new(&local, &columns(&fields), &[]))
                .expect_err("A timestamp chrono cannot hold should fail");
            assert!(
                local_error.to_string().contains("'created_at'"),
                "{millis}: {local_error}"
            );

            let mut instant = GenericRow::new(2);
            instant.set_field(0, TimestampNtz::new(0));
            instant.set_field(1, TimestampLtz::new(millis));
            let instant_error = serde_json::to_vec(&JsonRow::new(&instant, &columns(&fields), &[]))
                .expect_err("A timestamp chrono cannot hold should fail");
            assert!(
                instant_error.to_string().contains("'seen_at'"),
                "{millis}: {instant_error}"
            );
        }
    }

    /// Repeats exactly and needs no dependency.
    struct Xorshift(u64);

    impl Xorshift {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        /// One value in sixteen comes from the whole range of the type, the rest from `sane`.
        fn pick(&mut self, sane: Range<i64>) -> i64 {
            let raw = self.next() as i64;
            if self.next().is_multiple_of(16) {
                raw
            } else {
                sane.start + raw.rem_euclid(sane.end - sane.start)
            }
        }

        fn text(&mut self) -> String {
            let length = self.next() % 12;
            (0..length)
                .filter_map(|_| char::from_u32((self.next() % 0x3000) as u32))
                .collect()
        }
    }

    /// The zoned timestamp is written in pieces, so each one is compared with what chrono's
    /// `format` writes for the same instant, years outside 0 to 9999 included.
    #[test]
    fn given_zoned_timestamps_when_mapped_should_match_the_rfc_3339_format() {
        const INSTANTS: usize = 20_000;
        const RFC3339_UTC: &str = "%Y-%m-%dT%H:%M:%S%.f+00:00";
        let fields = vec![field("at", DataTypes::timestamp_ltz_with_precision(9))];
        let columns = columns(&fields);
        let mut random = Xorshift(0x2545_F491_4F6C_DD1D);
        let edges = [
            (0, 0),
            (-1, 0),
            (-1, 999_999),
            (1_700_000_000_123, 456_000),
            (1_700_000_000_000, 1),
            (253_402_300_799_999, 999_999),
            (253_402_300_800_000, 0),
            (-62_167_219_200_000, 0),
            (-62_167_219_200_001, 0),
        ];
        let sampled = (0..INSTANTS).map(|_| {
            let millis = random.pick(-70_000_000_000_000..260_000_000_000_000);
            let nanos = match random.next() % 3 {
                0 => 0,
                1 => (random.next() % 1_000) as i32 * 1_000,
                _ => (random.next() % 1_000_000) as i32,
            };
            (millis, nanos)
        });
        let mut compared = 0;

        for (millis, nanos) in edges.into_iter().chain(sampled) {
            let Some(expected) = instant(millis, nanos) else {
                continue;
            };
            let mut row = GenericRow::new(1);
            row.set_field(
                0,
                TimestampLtz::from_millis_nanos(millis, nanos).expect("Failed to build timestamp"),
            );

            let payload = serde_json::to_string(&JsonRow::new(&row, &columns, &[]))
                .expect("Failed to map row");

            assert_eq!(
                payload,
                format!(r#"{{"at":"{}"}}"#, expected.naive_utc().format(RFC3339_UTC)),
                "{millis} ms, {nanos} ns"
            );
            compared += 1;
        }
        assert!(compared > INSTANTS / 2, "only {compared} instants compared");
    }

    /// A row either maps to one JSON object holding every column, or fails on a temporal value
    /// chrono cannot hold. It never panics and never writes something that is not JSON.
    #[test]
    fn given_arbitrary_scalar_values_when_mapped_should_produce_an_object_or_a_range_error() {
        const ROWS: usize = 20_000;
        let fields = vec![
            field("bool_col", DataTypes::boolean()),
            field("tinyint_col", DataTypes::tinyint()),
            field("smallint_col", DataTypes::smallint()),
            field("int_col", DataTypes::int()),
            field("bigint_col", DataTypes::bigint()),
            field("float_col", DataTypes::float()),
            field("double_col", DataTypes::double()),
            field("string_col", DataTypes::string()),
            field("bytes_col", DataTypes::bytes()),
            field("decimal_col", DataTypes::decimal(18, 4)),
            field("date_col", DataTypes::date()),
            field("time_col", DataTypes::time_with_precision(3)),
            field("timestamp_col", DataTypes::timestamp()),
            field("timestamp_ltz_col", DataTypes::timestamp_ltz()),
        ];
        let columns = columns(&fields);
        let mut random = Xorshift(0x9E37_79B9_7F4A_7C15);
        let (mut mapped, mut out_of_range) = (0, 0);

        for _ in 0..ROWS {
            let text = random.text();
            let bytes = random.next().to_le_bytes();
            let mut row = GenericRow::new(fields.len());
            row.set_field(0, random.next().is_multiple_of(2));
            row.set_field(1, random.next() as i8);
            row.set_field(2, random.next() as i16);
            row.set_field(3, random.next() as i32);
            row.set_field(4, random.next() as i64);
            row.set_field(5, f32::from_bits(random.next() as u32));
            row.set_field(6, f64::from_bits(random.next()));
            row.set_field(7, text.as_str());
            row.set_field(8, &bytes[..(random.next() % 9) as usize]);
            row.set_field(
                9,
                Decimal::from_unscaled_long(
                    (random.next() as i64) % 1_000_000_000_000_000_000,
                    18,
                    4,
                )
                .expect("Failed to build decimal"),
            );
            row.set_field(10, Date::new(random.pick(-800_000..800_000) as i32));
            row.set_field(11, Time::new(random.pick(0..86_400_000) as i32));
            row.set_field(
                12,
                TimestampNtz::new(random.pick(-60_000_000_000_000..250_000_000_000_000)),
            );
            row.set_field(
                13,
                TimestampLtz::new(random.pick(-60_000_000_000_000..250_000_000_000_000)),
            );
            // A null in a random column, in about half of the rows.
            let null_at = (random.next() % (fields.len() as u64 * 2)) as usize;
            if null_at < fields.len() {
                row.set_field(null_at, Datum::Null);
            }

            match serde_json::to_vec(&JsonRow::new(&row, &columns, &[])) {
                Ok(payload) => {
                    let object: Value =
                        serde_json::from_slice(&payload).expect("The payload should be JSON");
                    let object = object.as_object().expect("The payload should be an object");
                    assert_eq!(object.len(), fields.len());
                    mapped += 1;
                }
                Err(error) => {
                    assert!(
                        error.to_string().contains("outside the range"),
                        "unexpected mapping error: {error}"
                    );
                    out_of_range += 1;
                }
            }
        }

        assert_eq!(mapped + out_of_range, ROWS);
        assert!(mapped > ROWS / 2, "only {mapped} rows mapped");
        assert!(out_of_range > 0, "no row reached the range check");
    }
}
