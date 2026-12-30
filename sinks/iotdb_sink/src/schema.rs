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

use std::collections::BTreeSet;

use iggy_connector_sdk::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnCategory {
    Tag,
    Attribute,
    Field,
}

impl ColumnCategory {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "TAG" => Some(Self::Tag),
            "ATTRIBUTE" => Some(Self::Attribute),
            "FIELD" => Some(Self::Field),
            _ => None,
        }
    }

    pub(crate) const fn as_wire(self) -> &'static str {
        match self {
            Self::Tag => "TAG",
            Self::Attribute => "ATTRIBUTE",
            Self::Field => "FIELD",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnDataType {
    Boolean,
    Int32,
    Int64,
    Float,
    Double,
    Text,
    String,
    Timestamp,
    Date,
    Blob,
    Vector,
    Unknown,
}

impl ColumnDataType {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "BOOLEAN" => Some(Self::Boolean),
            "INT32" => Some(Self::Int32),
            "INT64" => Some(Self::Int64),
            "FLOAT" => Some(Self::Float),
            "DOUBLE" => Some(Self::Double),
            "TEXT" => Some(Self::Text),
            "STRING" => Some(Self::String),
            "TIMESTAMP" => Some(Self::Timestamp),
            "DATE" => Some(Self::Date),
            "BLOB" => Some(Self::Blob),
            "VECTOR" => Some(Self::Vector),
            "UNKNOWN" => Some(Self::Unknown),
            _ => None,
        }
    }

    pub(crate) const fn as_wire(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Int32 => "INT32",
            Self::Int64 => "INT64",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::Text => "TEXT",
            Self::String => "STRING",
            Self::Timestamp => "TIMESTAMP",
            Self::Date => "DATE",
            Self::Blob => "BLOB",
            Self::Vector => "VECTOR",
            Self::Unknown => "UNKNOWN",
        }
    }
}

#[derive(Debug, Clone)]
pub struct TableSchema {
    columns: Vec<TableColumn>,
}

#[derive(Debug, Clone)]
struct TableColumn {
    name: String,
    data_type: ColumnDataType,
    category: ColumnCategory,
}

#[derive(Debug, Clone)]
pub struct TableLayout {
    pub(crate) table: String,
    pub(crate) columns: Vec<WriteColumn>,
}

#[derive(Debug, Clone)]
pub struct WriteColumn {
    pub(crate) name: String,
    pub(crate) source: String,
    pub(crate) data_type: ColumnDataType,
    pub(crate) category: ColumnCategory,
}

impl TableSchema {
    pub(crate) fn from_describe(
        rows: impl IntoIterator<Item = (String, String, String)>,
    ) -> Result<Self, Error> {
        let mut columns = Vec::new();
        for (name, data_type, category) in rows {
            let category_name = category.trim().to_ascii_uppercase();
            if category_name == "TIME" {
                continue;
            }
            let Some(parsed_category) = ColumnCategory::parse(&category_name) else {
                return Err(Error::SchemaMismatch(format!(
                    "column '{name}' has unsupported category '{category_name}'"
                )));
            };
            let data_type_name = data_type.trim().to_ascii_uppercase();
            let Some(parsed_type) = ColumnDataType::parse(&data_type_name) else {
                return Err(Error::SchemaMismatch(format!(
                    "column '{name}' has unsupported data type '{data_type_name}'"
                )));
            };
            columns.push(TableColumn {
                name,
                data_type: parsed_type,
                category: parsed_category,
            });
        }
        if columns.is_empty() {
            return Err(Error::SchemaMismatch(
                "table has no writable columns".into(),
            ));
        }
        Ok(Self { columns })
    }

    pub(crate) fn layout(&self, table: &str, requested: &[String]) -> Result<TableLayout, Error> {
        let mut columns = Vec::with_capacity(requested.len());
        let mut selected = BTreeSet::new();
        for source in requested {
            let column = self.resolve(source)?;
            // The table REST writer stores UTF-8 text for BLOB columns, so raw
            // bytes cannot reach them through this endpoint.
            if matches!(
                column.data_type,
                ColumnDataType::Blob | ColumnDataType::Vector | ColumnDataType::Unknown
            ) {
                return Err(Error::SchemaMismatch(format!(
                    "column '{}' has unsupported data type '{}'",
                    column.name,
                    column.data_type.as_wire()
                )));
            }
            if !selected.insert(column.name.to_lowercase()) {
                return Err(Error::SchemaMismatch(format!(
                    "column '{}' is selected more than once",
                    column.name
                )));
            }
            columns.push(WriteColumn {
                name: column.name.clone(),
                source: source.clone(),
                data_type: column.data_type,
                category: column.category,
            });
        }

        let missing_tags: Vec<&str> = self
            .columns
            .iter()
            .filter(|column| column.category == ColumnCategory::Tag)
            .filter(|column| !selected.contains(&column.name.to_lowercase()))
            .map(|column| column.name.as_str())
            .collect();
        if !missing_tags.is_empty() {
            return Err(Error::SchemaMismatch(format!(
                "columns must include every TAG column; missing: {}",
                missing_tags.join(", ")
            )));
        }
        if !columns
            .iter()
            .any(|column| column.category == ColumnCategory::Field)
        {
            return Err(Error::SchemaMismatch(
                "columns must include at least one FIELD column".into(),
            ));
        }

        Ok(TableLayout {
            table: table.to_owned(),
            columns,
        })
    }

    fn resolve(&self, requested: &str) -> Result<&TableColumn, Error> {
        let exact: Vec<&TableColumn> = self
            .columns
            .iter()
            .filter(|column| column.name == requested)
            .collect();
        if exact.len() == 1 {
            return Ok(exact[0]);
        }
        if exact.len() > 1 {
            return Err(Error::SchemaMismatch(format!(
                "column name '{requested}' matches more than one table column"
            )));
        }
        let matches: Vec<&TableColumn> = self
            .columns
            .iter()
            .filter(|column| column.name.eq_ignore_ascii_case(requested))
            .collect();
        match matches.as_slice() {
            [column] => Ok(*column),
            [] => Err(Error::SchemaMismatch(format!(
                "table has no writable column named '{requested}'"
            ))),
            _ => Err(Error::SchemaMismatch(format!(
                "column name '{requested}' matches more than one table column"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(rows: &[(&str, &str, &str)]) -> TableSchema {
        TableSchema::from_describe(rows.iter().map(|(name, data_type, category)| {
            (
                (*name).to_owned(),
                (*data_type).to_owned(),
                (*category).to_owned(),
            )
        }))
        .expect("valid describe rows")
    }

    #[test]
    fn given_describe_rows_when_parsed_should_skip_time() {
        let table = schema(&[
            ("time", "TIMESTAMP", "TIME"),
            ("device_id", "STRING", "TAG"),
            ("temperature", "DOUBLE", "FIELD"),
        ]);
        assert_eq!(table.columns.len(), 2);
        assert_eq!(table.columns[0].name, "device_id");
        assert_eq!(table.columns[1].data_type, ColumnDataType::Double);
    }

    #[test]
    fn given_missing_tag_when_building_layout_should_reject() {
        let table = schema(&[
            ("device_id", "STRING", "TAG"),
            ("region", "STRING", "TAG"),
            ("temperature", "DOUBLE", "FIELD"),
        ]);
        let requested = vec!["device_id".to_owned(), "temperature".to_owned()];
        assert!(matches!(
            table.layout("readings", &requested),
            Err(Error::SchemaMismatch(_))
        ));
    }

    #[test]
    fn given_missing_field_when_building_layout_should_reject() {
        let table = schema(&[
            ("device_id", "STRING", "TAG"),
            ("model", "STRING", "ATTRIBUTE"),
        ]);
        let requested = vec!["device_id".to_owned(), "model".to_owned()];
        assert!(matches!(
            table.layout("readings", &requested),
            Err(Error::SchemaMismatch(_))
        ));
    }

    #[test]
    fn given_different_case_when_building_layout_should_use_server_name() {
        let table = schema(&[
            ("Device_ID", "STRING", "TAG"),
            ("Temperature", "DOUBLE", "FIELD"),
        ]);
        let requested = vec!["device_id".to_owned(), "temperature".to_owned()];
        let layout = table.layout("readings", &requested).expect("valid layout");
        assert_eq!(layout.columns[0].name, "Device_ID");
        assert_eq!(layout.columns[0].source, "device_id");
        assert_eq!(layout.columns[1].name, "Temperature");
    }

    #[test]
    fn given_unknown_column_when_building_layout_should_reject() {
        let table = schema(&[
            ("device_id", "STRING", "TAG"),
            ("temperature", "DOUBLE", "FIELD"),
        ]);
        let requested = vec!["device_id".to_owned(), "missing".to_owned()];
        assert!(matches!(
            table.layout("readings", &requested),
            Err(Error::SchemaMismatch(_))
        ));
    }

    #[test]
    fn given_unsupported_type_when_building_layout_should_reject() {
        let table = schema(&[
            ("device_id", "STRING", "TAG"),
            ("embedding", "VECTOR", "FIELD"),
        ]);
        let requested = vec!["device_id".to_owned(), "embedding".to_owned()];
        assert!(matches!(
            table.layout("readings", &requested),
            Err(Error::SchemaMismatch(_))
        ));
    }

    #[test]
    fn given_blob_column_when_building_layout_should_reject() {
        let table = schema(&[("device_id", "STRING", "TAG"), ("payload", "BLOB", "FIELD")]);
        let requested = vec!["device_id".to_owned(), "payload".to_owned()];
        assert!(matches!(
            table.layout("readings", &requested),
            Err(Error::SchemaMismatch(_))
        ));
    }

    #[test]
    fn given_unsupported_describe_values_when_parsed_should_fail() {
        assert!(
            TableSchema::from_describe([(
                "temperature".to_owned(),
                "DECIMAL".to_owned(),
                "FIELD".to_owned(),
            )])
            .is_err()
        );
        assert!(
            TableSchema::from_describe([(
                "temperature".to_owned(),
                "DOUBLE".to_owned(),
                "MEASUREMENT".to_owned(),
            )])
            .is_err()
        );
    }
}
