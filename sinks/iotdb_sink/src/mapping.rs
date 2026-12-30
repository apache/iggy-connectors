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

use std::collections::BTreeMap;

use chrono::NaiveDate;
use iggy_connector_sdk::{ConsumedMessage, Error, Payload};
use serde_json::{Number, Value as JsonValue};
use simd_json::{OwnedValue, StaticNode};

use crate::precision::ServerPrecision;
use crate::schema::{ColumnCategory, ColumnDataType, TableLayout};

#[derive(Debug)]
pub struct MappedRow {
    pub(crate) timestamp: i64,
    pub(crate) values: Vec<Option<JsonValue>>,
}

#[derive(Debug)]
pub struct Tablet {
    pub(crate) column_names: Vec<String>,
    pub(crate) column_categories: Vec<&'static str>,
    pub(crate) data_types: Vec<&'static str>,
    pub(crate) timestamps: Vec<i64>,
    pub(crate) values: Vec<Vec<JsonValue>>,
}

pub fn map_messages(
    messages: Vec<ConsumedMessage>,
    layout: &TableLayout,
    precision: ServerPrecision,
) -> Result<Vec<MappedRow>, Error> {
    let mut rows = Vec::with_capacity(messages.len());
    for message in messages {
        let offset = message.offset;
        let row = map_message(&message, layout, precision).map_err(|reason| {
            Error::InvalidRecordValue(format!("message offset {offset}: {reason}"))
        })?;
        rows.push(row);
    }
    Ok(rows)
}

pub fn build_tablets(layout: &TableLayout, rows: Vec<MappedRow>, batch_size: usize) -> Vec<Tablet> {
    let chunk_size = batch_size.max(1);
    let attribute_indices: Vec<usize> = layout
        .columns
        .iter()
        .enumerate()
        .filter(|&(_, column)| column.category == ColumnCategory::Attribute)
        .map(|(index, _)| index)
        .collect();

    let mut groups: BTreeMap<Vec<usize>, Vec<MappedRow>> = BTreeMap::new();
    for row in rows {
        let present_attributes: Vec<usize> = attribute_indices
            .iter()
            .copied()
            .filter(|index| row.values[*index].is_some())
            .collect();
        groups.entry(present_attributes).or_default().push(row);
    }

    let mut tablets = Vec::new();
    for (present_attributes, mut group_rows) in groups {
        group_rows.sort_by_key(|row| row.timestamp);
        let selected_columns: Vec<usize> = layout
            .columns
            .iter()
            .enumerate()
            .filter(|&(index, column)| {
                column.category != ColumnCategory::Attribute || present_attributes.contains(&index)
            })
            .map(|(index, _)| index)
            .collect();
        let column_names: Vec<String> = selected_columns
            .iter()
            .map(|index| layout.columns[*index].name.clone())
            .collect();
        let column_categories: Vec<&'static str> = selected_columns
            .iter()
            .map(|index| layout.columns[*index].category.as_wire())
            .collect();
        let data_types: Vec<&'static str> = selected_columns
            .iter()
            .map(|index| layout.columns[*index].data_type.as_wire())
            .collect();

        let mut group_rows = group_rows.into_iter();
        while let Some(first) = group_rows.next() {
            let mut chunk = Vec::with_capacity(chunk_size);
            chunk.push(first);
            chunk.extend(group_rows.by_ref().take(chunk_size - 1));
            let timestamps = chunk.iter().map(|row| row.timestamp).collect::<Vec<_>>();
            let values = chunk
                .into_iter()
                .map(|row| {
                    let mut row_values = row.values;
                    selected_columns
                        .iter()
                        .map(|index| row_values[*index].take().unwrap_or(JsonValue::Null))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            tablets.push(Tablet {
                column_names: column_names.clone(),
                column_categories: column_categories.clone(),
                data_types: data_types.clone(),
                timestamps,
                values,
            });
        }
    }
    tablets
}

fn map_message(
    message: &ConsumedMessage,
    layout: &TableLayout,
    precision: ServerPrecision,
) -> Result<MappedRow, String> {
    let fields = match &message.payload {
        Payload::Json(OwnedValue::Object(fields)) => fields,
        Payload::Json(_) => return Err("payload must be a JSON object".to_owned()),
        Payload::Raw(_)
        | Payload::Text(_)
        | Payload::Proto(_)
        | Payload::FlatBuffer(_)
        | Payload::Avro(_) => {
            return Err(
                "payload must be JSON; configure the stream with schema = \"json\"".to_owned(),
            );
        }
    };
    let timestamp = precision.to_ticks(message.timestamp)?;
    let mut values = Vec::with_capacity(layout.columns.len());
    let mut has_field = false;
    for column in &layout.columns {
        let raw = fields.get(column.source.as_str());
        let value = match raw {
            None | Some(OwnedValue::Static(StaticNode::Null)) => None,
            Some(value) => Some(value),
        };
        let converted = match (value, column.category) {
            (None, ColumnCategory::Tag) => {
                return Err(format!(
                    "missing non-null TAG column '{}' (JSON field '{}')",
                    column.name, column.source
                ));
            }
            (None, ColumnCategory::Attribute | ColumnCategory::Field) => None,
            (
                Some(value),
                ColumnCategory::Tag | ColumnCategory::Attribute | ColumnCategory::Field,
            ) => Some(convert_value(value, column.data_type, &column.name)?),
        };
        if converted.is_some() && column.category == ColumnCategory::Field {
            has_field = true;
        }
        values.push(converted);
    }
    if !has_field {
        return Err("message has no non-null FIELD value".to_owned());
    }
    Ok(MappedRow { timestamp, values })
}

fn convert_value(
    value: &OwnedValue,
    data_type: ColumnDataType,
    column: &str,
) -> Result<JsonValue, String> {
    match data_type {
        ColumnDataType::Boolean => {
            if let OwnedValue::Static(StaticNode::Bool(value)) = value {
                return Ok(JsonValue::Bool(*value));
            }
            Err(type_error(column, "a boolean"))
        }
        ColumnDataType::Int32 => {
            let number = integer_value(value).ok_or_else(|| type_error(column, "an integer"))?;
            let number = i32::try_from(number).map_err(|_| range_error(column, "INT32"))?;
            Ok(JsonValue::Number(Number::from(number)))
        }
        ColumnDataType::Int64 => {
            let number = integer_value(value).ok_or_else(|| type_error(column, "an integer"))?;
            let number = i64::try_from(number).map_err(|_| range_error(column, "INT64"))?;
            Ok(JsonValue::Number(Number::from(number)))
        }
        ColumnDataType::Float => {
            let number = numeric_value(value).ok_or_else(|| type_error(column, "a number"))?;
            if !number.is_finite() || !(f64::from(f32::MIN)..=f64::from(f32::MAX)).contains(&number)
            {
                return Err(range_error(column, "FLOAT"));
            }
            float_value(number, column, "FLOAT")
        }
        ColumnDataType::Double => {
            let number = numeric_value(value).ok_or_else(|| type_error(column, "a number"))?;
            if !number.is_finite() {
                return Err(range_error(column, "DOUBLE"));
            }
            float_value(number, column, "DOUBLE")
        }
        ColumnDataType::Text | ColumnDataType::String => {
            if let OwnedValue::String(value) = value {
                return Ok(JsonValue::String(value.clone()));
            }
            Err(type_error(column, "a string"))
        }
        ColumnDataType::Timestamp => {
            let number = integer_value(value).ok_or_else(|| type_error(column, "an integer"))?;
            let number = i64::try_from(number).map_err(|_| range_error(column, "TIMESTAMP"))?;
            Ok(JsonValue::Number(Number::from(number)))
        }
        ColumnDataType::Date => convert_date(value, column),
        ColumnDataType::Blob | ColumnDataType::Vector | ColumnDataType::Unknown => {
            Err(format!("column '{column}' has an unsupported data type"))
        }
    }
}

fn convert_date(value: &OwnedValue, column: &str) -> Result<JsonValue, String> {
    if let OwnedValue::String(text) = value {
        let date = NaiveDate::parse_from_str(text, "%Y-%m-%d")
            .map_err(|_| format!("column '{column}' expects a YYYY-MM-DD date"))?;
        let numeric = date
            .format("%Y%m%d")
            .to_string()
            .parse::<i32>()
            .map_err(|_| format!("column '{column}' date is out of range"))?;
        return Ok(JsonValue::Number(Number::from(numeric)));
    }
    if let Some(number) = integer_value(value) {
        let number = i32::try_from(number).map_err(|_| range_error(column, "DATE"))?;
        let year = number / 10_000;
        let month = (number / 100) % 100;
        let day = number % 100;
        let valid_date = u32::try_from(month)
            .ok()
            .zip(u32::try_from(day).ok())
            .and_then(|(month, day)| NaiveDate::from_ymd_opt(year, month, day))
            .is_some();
        if !valid_date {
            return Err(format!(
                "column '{column}' expects an integer YYYYMMDD date"
            ));
        }
        return Ok(JsonValue::Number(Number::from(number)));
    }
    Err(type_error(column, "a YYYY-MM-DD string or an integer"))
}

fn float_value(number: f64, column: &str, data_type: &str) -> Result<JsonValue, String> {
    Number::from_f64(number)
        .map(JsonValue::Number)
        .ok_or_else(|| range_error(column, data_type))
}

fn integer_value(value: &OwnedValue) -> Option<i128> {
    let OwnedValue::Static(node) = value else {
        return None;
    };
    match node {
        StaticNode::I64(number) => Some(i128::from(*number)),
        StaticNode::U64(number) => Some(i128::from(*number)),
        StaticNode::F64(_) | StaticNode::Bool(_) | StaticNode::Null => None,
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "IoTDB FLOAT and DOUBLE columns take JSON numbers, so integer inputs become the target float type"
)]
const fn numeric_value(value: &OwnedValue) -> Option<f64> {
    let OwnedValue::Static(node) = value else {
        return None;
    };
    match node {
        StaticNode::I64(number) => Some(*number as f64),
        StaticNode::U64(number) => Some(*number as f64),
        StaticNode::F64(number) => Some(*number),
        StaticNode::Bool(_) | StaticNode::Null => None,
    }
}

fn type_error(column: &str, expected: &str) -> String {
    format!("column '{column}' expects {expected}")
}

fn range_error(column: &str, data_type: &str) -> String {
    format!("column '{column}' value is out of range for {data_type}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::TableSchema;
    use serde_json::json;

    fn layout(describe: &[(&str, &str, &str)], requested: &[&str]) -> TableLayout {
        let schema =
            TableSchema::from_describe(describe.iter().map(|(name, data_type, category)| {
                (
                    (*name).to_owned(),
                    (*data_type).to_owned(),
                    (*category).to_owned(),
                )
            }))
            .expect("valid schema");
        let requested: Vec<String> = requested.iter().map(|name| (*name).to_owned()).collect();
        schema.layout("readings", &requested).expect("valid layout")
    }

    fn message(payload: Payload, timestamp: u64) -> ConsumedMessage {
        ConsumedMessage {
            id: 1,
            offset: 7,
            checksum: 0,
            timestamp,
            origin_timestamp: timestamp,
            headers: None,
            payload,
        }
    }

    fn simple_layout() -> TableLayout {
        layout(
            &[
                ("device_id", "STRING", "TAG"),
                ("temperature", "DOUBLE", "FIELD"),
            ],
            &["device_id", "temperature"],
        )
    }

    #[test]
    fn given_all_supported_types_when_mapped_should_produce_typed_values() {
        let layout = layout(
            &[
                ("device_id", "STRING", "TAG"),
                ("flag", "BOOLEAN", "FIELD"),
                ("small", "INT32", "FIELD"),
                ("large", "INT64", "FIELD"),
                ("single", "FLOAT", "FIELD"),
                ("double", "DOUBLE", "FIELD"),
                ("label", "TEXT", "FIELD"),
                ("code", "STRING", "FIELD"),
                ("stamp", "TIMESTAMP", "FIELD"),
                ("day", "DATE", "FIELD"),
            ],
            &[
                "device_id",
                "flag",
                "small",
                "large",
                "single",
                "double",
                "label",
                "code",
                "stamp",
                "day",
            ],
        );
        let payload = Payload::Json(simd_json::json!({
            "device_id": "device-1",
            "flag": true,
            "small": 7,
            "large": 4_000_000_000_i64,
            "single": 1.5,
            "double": 2.5,
            "label": "hello",
            "code": "c1",
            "stamp": 123_456_789_i64,
            "day": "2026-01-02",
        }));
        let rows = map_messages(
            vec![message(payload, 1_700_000_000_123_456)],
            &layout,
            ServerPrecision::Millisecond,
        )
        .expect("mapped rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].timestamp, 1_700_000_000_123);
        assert_eq!(
            rows[0].values,
            vec![
                Some(json!("device-1")),
                Some(json!(true)),
                Some(json!(7)),
                Some(json!(4_000_000_000_i64)),
                Some(json!(1.5)),
                Some(json!(2.5)),
                Some(json!("hello")),
                Some(json!("c1")),
                Some(json!(123_456_789_i64)),
                Some(json!(20_260_102)),
            ]
        );
    }

    #[test]
    fn given_missing_tag_when_mapped_should_fail() {
        let payload = Payload::Json(simd_json::json!({"temperature": 21.5}));
        let error = map_messages(
            vec![message(payload, 1_000_000)],
            &simple_layout(),
            ServerPrecision::Microsecond,
        )
        .expect_err("missing tag");
        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }

    #[test]
    fn given_message_without_fields_when_mapped_should_fail() {
        let payload = Payload::Json(simd_json::json!({"device_id": "device-1"}));
        let error = map_messages(
            vec![message(payload, 1_000_000)],
            &simple_layout(),
            ServerPrecision::Microsecond,
        )
        .expect_err("missing field");
        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }

    #[test]
    fn given_wrong_type_when_mapped_should_fail() {
        let payload = Payload::Json(simd_json::json!({
            "device_id": "device-1",
            "temperature": "hot"
        }));
        assert!(
            map_messages(
                vec![message(payload, 1_000_000)],
                &simple_layout(),
                ServerPrecision::Microsecond,
            )
            .is_err()
        );
    }

    #[test]
    fn given_null_field_when_mapped_should_produce_json_null() {
        let layout = layout(
            &[
                ("device_id", "STRING", "TAG"),
                ("temperature", "DOUBLE", "FIELD"),
                ("humidity", "DOUBLE", "FIELD"),
            ],
            &["device_id", "temperature", "humidity"],
        );
        let payload = Payload::Json(simd_json::json!({
            "device_id": "device-1",
            "temperature": 21.5,
            "humidity": null
        }));
        let rows = map_messages(
            vec![message(payload, 1_000_000)],
            &layout,
            ServerPrecision::Microsecond,
        )
        .expect("mapped rows");
        assert_eq!(rows[0].values[2], None);
        let tablets = build_tablets(&layout, rows, 10);
        assert_eq!(tablets.len(), 1);
        assert_eq!(
            tablets[0].values,
            vec![vec![json!("device-1"), json!(21.5), JsonValue::Null]]
        );
    }

    #[test]
    fn given_invalid_date_when_mapped_should_fail() {
        let layout = layout(
            &[("device_id", "STRING", "TAG"), ("day", "DATE", "FIELD")],
            &["device_id", "day"],
        );
        let payload = Payload::Json(simd_json::json!({
            "device_id": "device-1",
            "day": "2026-13-40"
        }));
        assert!(
            map_messages(
                vec![message(payload, 1_000_000)],
                &layout,
                ServerPrecision::Microsecond,
            )
            .is_err()
        );
    }

    #[test]
    fn given_invalid_integer_date_when_mapped_should_fail() {
        let layout = layout(
            &[("device_id", "STRING", "TAG"), ("day", "DATE", "FIELD")],
            &["device_id", "day"],
        );
        let payload = Payload::Json(simd_json::json!({
            "device_id": "device-1",
            "day": 20456
        }));
        assert!(
            map_messages(
                vec![message(payload, 1_000_000)],
                &layout,
                ServerPrecision::Microsecond,
            )
            .is_err()
        );
    }

    #[test]
    fn given_integer_date_when_mapped_should_produce_yyyymmdd() {
        let layout = layout(
            &[("device_id", "STRING", "TAG"), ("day", "DATE", "FIELD")],
            &["device_id", "day"],
        );
        let payload = Payload::Json(simd_json::json!({
            "device_id": "device-1",
            "day": 20_260_102
        }));
        let rows = map_messages(
            vec![message(payload, 1_000_000)],
            &layout,
            ServerPrecision::Microsecond,
        )
        .expect("mapped rows");
        assert_eq!(rows[0].values[1], Some(json!(20_260_102)));
    }

    #[test]
    fn given_non_json_payload_when_mapped_should_fail() {
        let payload = Payload::Text("not json".into());
        assert!(
            map_messages(
                vec![message(payload, 1_000_000)],
                &simple_layout(),
                ServerPrecision::Microsecond,
            )
            .is_err()
        );
    }

    #[test]
    fn given_attributes_when_building_tablets_should_group_rows_by_present_attributes() {
        let layout = layout(
            &[
                ("device_id", "STRING", "TAG"),
                ("model", "STRING", "ATTRIBUTE"),
                ("temperature", "DOUBLE", "FIELD"),
            ],
            &["device_id", "model", "temperature"],
        );
        let rows = map_messages(
            vec![
                message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d1",
                        "model": "m1",
                        "temperature": 21.5
                    })),
                    1_000_000,
                ),
                message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d1",
                        "temperature": 22.5
                    })),
                    2_000_000,
                ),
                message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d2",
                        "temperature": 23.5
                    })),
                    1_500_000,
                ),
            ],
            &layout,
            ServerPrecision::Microsecond,
        )
        .expect("mapped rows");
        let tablets = build_tablets(&layout, rows, 10);
        assert_eq!(tablets.len(), 2);
        let with_attribute = tablets
            .iter()
            .find(|tablet| tablet.column_names.iter().any(|name| name == "model"))
            .expect("attribute group");
        assert_eq!(
            with_attribute.column_names,
            ["device_id", "model", "temperature"]
        );
        assert_eq!(with_attribute.timestamps, [1_000_000]);
        assert_eq!(
            with_attribute.values,
            vec![vec![json!("d1"), json!("m1"), json!(21.5)]]
        );
        let without_attribute = tablets
            .iter()
            .find(|tablet| !tablet.column_names.iter().any(|name| name == "model"))
            .expect("group without the attribute");
        assert_eq!(without_attribute.column_names, ["device_id", "temperature"]);
        assert_eq!(without_attribute.timestamps, [1_500_000, 2_000_000]);
        assert_eq!(
            without_attribute.values,
            vec![
                vec![json!("d2"), json!(23.5)],
                vec![json!("d1"), json!(22.5)],
            ]
        );
    }

    #[test]
    fn given_batch_size_when_building_tablets_should_split_rows() {
        let layout = simple_layout();
        let rows = map_messages(
            vec![
                message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d1",
                        "temperature": 21.5
                    })),
                    1_000_000,
                ),
                message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d2",
                        "temperature": 22.5
                    })),
                    2_000_000,
                ),
                message(
                    Payload::Json(simd_json::json!({
                        "device_id": "d3",
                        "temperature": 23.5
                    })),
                    3_000_000,
                ),
            ],
            &layout,
            ServerPrecision::Microsecond,
        )
        .expect("mapped rows");
        let tablets = build_tablets(&layout, rows, 2);
        assert_eq!(tablets.len(), 2);
        assert_eq!(tablets[0].timestamps.len(), 2);
        assert_eq!(tablets[1].timestamps.len(), 1);
        assert_eq!(tablets[0].column_names, ["device_id", "temperature"]);
        assert_eq!(
            tablets[0].column_categories,
            [
                ColumnCategory::Tag.as_wire(),
                ColumnCategory::Field.as_wire()
            ]
        );
        assert_eq!(tablets[0].data_types, ["STRING", "DOUBLE"]);
    }
}
