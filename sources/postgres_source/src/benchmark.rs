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

use super::{PayloadFormat, build_produced_message, to_snake_case};
use iggy_common::{DateTime, Utc};
use iggy_connector_sdk::{Error, ProducedMessage};

#[derive(Clone, Debug)]
pub struct SourceRowColumn {
    pub name: String,
    pub value: serde_json::Value,
}

#[derive(Clone, Debug)]
pub struct SourceRow {
    pub columns: Vec<SourceRowColumn>,
    pub extracted_payload: Option<Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct SourceRowConversionConfig {
    pub table_name: String,
    pub payload_column: Option<String>,
    pub payload_format: PayloadFormat,
    pub snake_case_columns: bool,
    pub include_metadata: bool,
}

pub fn convert_row_to_produced_message(
    row: &SourceRow,
    config: &SourceRowConversionConfig,
    now: DateTime<Utc>,
) -> Result<ProducedMessage, Error> {
    let mut data = serde_json::Map::new();
    for column in &row.columns {
        let column_name = if config.snake_case_columns {
            to_snake_case(&column.name)
        } else {
            column.name.clone()
        };
        data.insert(column_name, column.value.clone());
    }

    build_produced_message(
        &config.table_name,
        data,
        row.extracted_payload.clone(),
        config.payload_format,
        config.include_metadata,
        now,
    )
}