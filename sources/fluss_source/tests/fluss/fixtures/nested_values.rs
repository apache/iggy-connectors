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

//! Nested values for the rows of the unit tests and of the integration tests. The unit tests
//! include this file through a `#[path]` attribute in `src/lib.rs`.

use fluss::metadata::{DataField, DataType, DataTypes};
use fluss::row::{Datum, FlussArray, FlussArrayWriter, FlussMap, FlussMapWriter, GenericRow};

/// An `ARRAY<INT>` with these elements, where `None` is a null element.
pub fn int_array(values: &[Option<i32>]) -> fluss::error::Result<FlussArray> {
    let mut writer = FlussArrayWriter::new(values.len(), &DataTypes::int());
    for (index, value) in values.iter().enumerate() {
        match value {
            Some(value) => writer.write_int(index, *value),
            None => writer.set_null_at(index),
        }
    }
    writer.complete()
}

/// A map with these entries in this order. The writer's capacity has to be the number of entries.
pub fn fluss_map<'a>(
    key_type: &DataType,
    value_type: &DataType,
    entries: Vec<(Datum<'a>, Datum<'a>)>,
) -> fluss::error::Result<FlussMap> {
    let mut writer = FlussMapWriter::new(entries.len(), key_type, value_type);
    writer.extend(entries)?;
    writer.complete()
}

/// fluss-rs 1.0 parses the table metadata with `serde_json`, which stops at 128 levels, so a
/// column holds at most 122 levels of `MAP`, the nested type that takes the most stack.
pub const DEEPEST_MAP_LEVELS: usize = 122;

pub fn deepest_map_type() -> DataType {
    (0..DEEPEST_MAP_LEVELS).fold(DataTypes::int(), |value_type, _| {
        DataTypes::map(DataTypes::string(), value_type)
    })
}

/// Maps with the one key `k` inside each other, and 7 in the innermost one.
pub fn deepest_map() -> fluss::error::Result<Datum<'static>> {
    let mut value_type = DataTypes::int();
    let mut value: Datum<'static> = 7i32.into();
    for _ in 0..DEEPEST_MAP_LEVELS {
        let entries = vec![("k".into(), value)];
        value = fluss_map(&DataTypes::string(), &value_type, entries)?.into();
        value_type = DataTypes::map(DataTypes::string(), value_type);
    }
    Ok(value)
}

/// `ROW<id INT, scores MAP<STRING, ARRAY<BIGINT>>>`, so an array of it nests four levels.
pub fn student_type() -> DataType {
    DataTypes::row(vec![
        DataField::new("id", DataTypes::int(), None),
        DataField::new(
            "scores",
            DataTypes::map(DataTypes::string(), DataTypes::array(DataTypes::bigint())),
            None,
        ),
    ])
}

/// A student with this id and these marks in math.
pub fn student(id: i32, marks: &[i64]) -> fluss::error::Result<GenericRow<'static>> {
    let mut writer = FlussArrayWriter::new(marks.len(), &DataTypes::bigint());
    for (index, mark) in marks.iter().enumerate() {
        writer.write_long(index, *mark);
    }
    let mut student = GenericRow::new(2);
    student.set_field(0, id);
    student.set_field(
        1,
        fluss_map(
            &DataTypes::string(),
            &DataTypes::array(DataTypes::bigint()),
            vec![("math".into(), writer.complete()?.into())],
        )?,
    );
    Ok(student)
}
