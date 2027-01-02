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

//! `ConsumedMessage`s to JSON rows, grouped into `InsertRecords` requests.
//!
//! Zerobus matches the fields of each JSON object to table columns by name
//! and by default rejects a row with a field the table does not have, so the
//! metadata and header fields are written only when the configuration asks for
//! them.

use std::vec;

use iggy_connector_sdk::{ConsumedMessage, JsonHeaders, MessagesMetadata, Payload, TopicMetadata};
use serde::ser::{Serialize, SerializeMap, Serializer};
use simd_json::OwnedValue;
use simd_json::owned::Object;

use crate::Settings;

pub const STREAM_COLUMN: &str = "iggy_stream";
pub const TOPIC_COLUMN: &str = "iggy_topic";
pub const PARTITION_COLUMN: &str = "iggy_partition_id";
pub const OFFSET_COLUMN: &str = "iggy_offset";
pub const TIMESTAMP_COLUMN: &str = "iggy_timestamp";
pub const ID_COLUMN: &str = "iggy_id";
pub const HEADERS_COLUMN: &str = "iggy_headers";
const METADATA_COLUMNS: [&str; 6] = [
    STREAM_COLUMN,
    TOPIC_COLUMN,
    PARTITION_COLUMN,
    OFFSET_COLUMN,
    TIMESTAMP_COLUMN,
    ID_COLUMN,
];

/// Everything `Chunks` needs besides the messages.
pub struct RowContext<'a> {
    pub topic: &'a TopicMetadata,
    pub messages: &'a MessagesMetadata,
    pub settings: &'a Settings,
    /// Stop at the first message that cannot become a row, so the chunks hold
    /// only the rows in front of it.
    pub stop_at_rejected: bool,
}

/// Rows for one `InsertRecords` call, in offset order.
#[derive(Debug)]
pub struct Chunk {
    pub rows: Vec<String>,
    pub first_offset: u64,
    pub last_offset: u64,
    /// Sum of the row lengths, without the brackets and commas.
    row_bytes: usize,
}

impl Chunk {
    fn starting_with(row: EncodedRow, capacity: usize) -> Self {
        let mut chunk = Self {
            rows: Vec::with_capacity(capacity),
            first_offset: row.offset,
            last_offset: row.offset,
            row_bytes: 0,
        };
        chunk.push(row);
        chunk
    }

    /// Whether the request body stays within the limit with `row` added.
    const fn has_room_for(&self, row: &EncodedRow, max_request_bytes: usize) -> bool {
        body_len(self.row_bytes + row.json.len(), self.rows.len() + 1) <= max_request_bytes
    }

    fn push(&mut self, row: EncodedRow) {
        self.row_bytes += row.json.len();
        self.last_offset = row.offset;
        self.rows.push(row.json);
    }
}

struct EncodedRow {
    offset: u64,
    json: String,
}

/// A message that cannot become a row.
#[derive(Debug, PartialEq, Eq)]
pub struct Rejected {
    pub offset: u64,
    pub reason: String,
}

/// The columns the table must have for the configured fields.
pub fn required_columns(settings: &Settings) -> Vec<&'static str> {
    let mut columns = Vec::with_capacity(METADATA_COLUMNS.len() + 1);
    if settings.include_metadata {
        columns.extend(METADATA_COLUMNS);
    }
    if settings.include_headers {
        columns.push(HEADERS_COLUMN);
    }
    columns
}

/// Turns messages into rows and groups them into chunks whose request body
/// stays within `max_request_bytes`.
///
/// Encodes a chunk only when it is asked for, so that a large batch does not
/// sit in memory as rows while its first request is on the way, and so that
/// the caller can leave the rest unencoded after a failed write.
pub struct Chunks<'a> {
    ctx: RowContext<'a>,
    messages: vec::IntoIter<ConsumedMessage>,
    /// The row that did not fit into the last chunk and starts the next one.
    carried: Option<EncodedRow>,
    rejected: Vec<Rejected>,
}

impl<'a> Chunks<'a> {
    pub fn new(ctx: RowContext<'a>, messages: Vec<ConsumedMessage>) -> Self {
        Self {
            ctx,
            messages: messages.into_iter(),
            carried: None,
            rejected: Vec::new(),
        }
    }

    /// The messages met so far that cannot become a row, or whose row alone is
    /// over the limit.
    pub fn into_rejected(self) -> Vec<Rejected> {
        self.rejected
    }

    fn next_row(&mut self) -> Option<EncodedRow> {
        if let Some(row) = self.carried.take() {
            return Some(row);
        }
        while let Some(message) = self.messages.next() {
            let offset = message.offset;
            match row(&self.ctx, message) {
                Ok(json) => return Some(EncodedRow { offset, json }),
                Err(reason) => {
                    self.rejected.push(Rejected { offset, reason });
                    if self.ctx.stop_at_rejected {
                        self.messages = Vec::new().into_iter();
                    }
                }
            }
        }
        None
    }
}

impl Iterator for Chunks<'_> {
    type Item = Chunk;

    fn next(&mut self) -> Option<Chunk> {
        let first = self.next_row()?;
        // Most batches fit one request, so a chunk gets room for all that is left.
        let mut chunk = Chunk::starting_with(first, self.messages.len() + 1);
        while let Some(row) = self.next_row() {
            if !chunk.has_room_for(&row, self.ctx.settings.max_request_bytes) {
                self.carried = Some(row);
                break;
            }
            chunk.push(row);
        }
        Some(chunk)
    }
}

/// Length of the JSON array body the SDK sends: the rows, a comma between
/// each two, and the brackets.
const fn body_len(row_bytes: usize, rows: usize) -> usize {
    row_bytes + rows + 1
}

/// The JSON text of one row, or the reason why the message cannot become one.
fn row(ctx: &RowContext<'_>, message: ConsumedMessage) -> Result<String, String> {
    let ConsumedMessage {
        id,
        offset,
        timestamp,
        headers,
        payload,
        ..
    } = message;
    let payload = json_object(payload)?;
    let headers = headers
        .filter(|headers| ctx.settings.include_headers && !headers.is_empty())
        .map(|headers| serde_json::to_string(&JsonHeaders(&headers)))
        .transpose()
        .map_err(|e| format!("cannot encode the headers: {e}"))?;
    let row = Row {
        ctx,
        payload: &payload,
        id,
        offset,
        timestamp,
        headers,
    };
    let json = simd_json::to_string(&row).map_err(|e| format!("cannot serialize the row: {e}"))?;
    let max_request_bytes = ctx.settings.max_request_bytes;
    if body_len(json.len(), 1) > max_request_bytes {
        return Err(format!(
            "row of {} bytes does not fit in max_request_bytes ({max_request_bytes})",
            json.len()
        ));
    }
    Ok(json)
}

/// Serializes one row from borrowed parts, so that a row copies neither the
/// column names nor the stream and topic.
struct Row<'a> {
    ctx: &'a RowContext<'a>,
    payload: &'a Object,
    id: u128,
    offset: u64,
    timestamp: u64,
    /// JSON text, or `None` for a message without headers.
    headers: Option<String>,
}

impl Row<'_> {
    /// Connector provenance wins over a payload field of the same name.
    fn overrides(&self, field: &str) -> bool {
        let settings = self.ctx.settings;
        (settings.include_metadata && METADATA_COLUMNS.contains(&field))
            || (settings.include_headers && field == HEADERS_COLUMN)
    }
}

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut row = serializer.serialize_map(None)?;
        for (field, value) in self.payload {
            if !self.overrides(field) {
                row.serialize_entry(field, value)?;
            }
        }
        if self.ctx.settings.include_metadata {
            row.serialize_entry(STREAM_COLUMN, &self.ctx.topic.stream)?;
            row.serialize_entry(TOPIC_COLUMN, &self.ctx.topic.topic)?;
            row.serialize_entry(PARTITION_COLUMN, &self.ctx.messages.partition_id)?;
            row.serialize_entry(OFFSET_COLUMN, &self.offset)?;
            // Zerobus takes TIMESTAMP columns as epoch microseconds, which is
            // what Iggy stores.
            row.serialize_entry(TIMESTAMP_COLUMN, &self.timestamp)?;
            row.serialize_entry(ID_COLUMN, &self.id.to_string())?;
        }
        if self.ctx.settings.include_headers {
            row.serialize_entry(HEADERS_COLUMN, &self.headers)?;
        }
        row.end()
    }
}

fn json_object(payload: Payload) -> Result<Box<Object>, String> {
    let value = match payload {
        Payload::Json(value) => value,
        // Proto text holds a JSON document when `proto_convert` had no
        // descriptor. Any other text is not a row.
        Payload::Text(text) | Payload::Proto(text) => {
            let mut bytes = text.into_bytes();
            iggy_connector_sdk::json::to_owned_value(&mut bytes)
                .map_err(|e| format!("payload text is not valid JSON: {e}"))?
        }
        other @ (Payload::Raw(_) | Payload::FlatBuffer(_) | Payload::Avro(_)) => {
            return Err(format!(
                "{} payload cannot be written as a table row",
                other.schema()
            ));
        }
    };
    match value {
        OwnedValue::Object(object) => Ok(object),
        OwnedValue::Static(_) | OwnedValue::String(_) | OwnedValue::Array(_) => {
            Err("payload is not a JSON object".to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use iggy_connector_sdk::Schema;
    use iggy_connector_testing::headers::{header_case_map, header_cases};
    use serde_json::Value;

    use super::*;
    use crate::test_support::settings;

    fn topic() -> TopicMetadata {
        TopicMetadata {
            stream: "orders".into(),
            topic: "created".into(),
        }
    }

    fn messages_metadata() -> MessagesMetadata {
        MessagesMetadata {
            partition_id: 7,
            current_offset: 100,
            schema: Schema::Json,
        }
    }

    fn message(offset: u64, payload: Payload) -> ConsumedMessage {
        ConsumedMessage {
            id: 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef,
            offset,
            checksum: 0,
            timestamp: 1_765_000_000_123_456,
            origin_timestamp: 1_765_000_000_000_000,
            headers: None,
            payload,
        }
    }

    fn json(text: &str) -> Payload {
        let mut bytes = text.as_bytes().to_vec();
        Payload::Json(iggy_connector_sdk::json::to_owned_value(&mut bytes).expect("valid json"))
    }

    struct Encoded {
        chunks: Vec<Chunk>,
        rejected: Vec<Rejected>,
    }

    fn encode_with(settings: &Settings, messages: Vec<ConsumedMessage>) -> Encoded {
        encode_stopping(settings, messages, false)
    }

    fn encode_stopping(
        settings: &Settings,
        messages: Vec<ConsumedMessage>,
        stop_at_rejected: bool,
    ) -> Encoded {
        let topic = topic();
        let metadata = messages_metadata();
        let ctx = RowContext {
            topic: &topic,
            messages: &metadata,
            settings,
            stop_at_rejected,
        };
        let mut chunks = Chunks::new(ctx, messages);
        Encoded {
            chunks: chunks.by_ref().collect(),
            rejected: chunks.into_rejected(),
        }
    }

    fn parse(row: &str) -> serde_json::Map<String, Value> {
        serde_json::from_str(row).expect("row is a JSON object")
    }

    #[test]
    fn given_json_payload_with_metadata_should_write_payload_and_metadata_fields() {
        let settings = settings(true, false);
        let encoded = encode_with(
            &settings,
            vec![message(42, json(r#"{"user":"ada","n":3}"#))],
        );

        assert_eq!(encoded.rejected, [] as [Rejected; 0]);
        let row = parse(&encoded.chunks[0].rows[0]);
        assert_eq!(row["user"], "ada");
        assert_eq!(row["n"], 3);
        assert_eq!(row["iggy_stream"], "orders");
        assert_eq!(row["iggy_topic"], "created");
        assert_eq!(row["iggy_partition_id"], 7);
        assert_eq!(row["iggy_offset"], 42);
        assert_eq!(row["iggy_timestamp"], 1_765_000_000_123_456_u64);
        assert_eq!(row["iggy_id"], "1512366075204170929049582354406559215");
        assert!(!row.contains_key("iggy_headers"));
    }

    #[test]
    fn given_metadata_disabled_should_write_only_payload_fields() {
        let settings = settings(false, false);
        let encoded = encode_with(&settings, vec![message(1, json(r#"{"user":"ada"}"#))]);
        let row = parse(&encoded.chunks[0].rows[0]);
        assert_eq!(row.len(), 1);
        assert_eq!(row["user"], "ada");
    }

    #[test]
    fn given_payload_field_named_like_metadata_should_keep_connector_value() {
        let settings = settings(true, false);
        let encoded = encode_with(&settings, vec![message(5, json(r#"{"iggy_offset":999}"#))]);
        let row = parse(&encoded.chunks[0].rows[0]);
        assert_eq!(row["iggy_offset"], 5);
    }

    #[test]
    fn given_payload_fields_named_like_every_iggy_column_should_write_each_column_once() {
        let settings = settings(true, true);
        let columns = required_columns(&settings);
        let fields: Vec<String> = columns
            .iter()
            .map(|column| format!(r#""{column}":"from the payload""#))
            .collect();
        let payload = format!(r#"{{"user":"ada",{}}}"#, fields.join(","));
        let encoded = encode_with(&settings, vec![message(5, json(&payload))]);

        let row = &encoded.chunks[0].rows[0];
        assert!(!row.contains("from the payload"), "{row}");
        // A parsed object hides a repeated key, so count them in the text.
        for column in &columns {
            assert_eq!(row.matches(&format!(r#""{column}":"#)).count(), 1, "{row}");
        }
        assert_eq!(parse(row).len(), columns.len() + 1);
    }

    #[test]
    fn given_metadata_and_headers_disabled_should_keep_payload_fields_named_like_them() {
        let settings = settings(false, false);
        let encoded = encode_with(
            &settings,
            vec![message(
                5,
                json(r#"{"iggy_offset":999,"iggy_headers":"mine"}"#),
            )],
        );
        let row = parse(&encoded.chunks[0].rows[0]);
        assert_eq!(row["iggy_offset"], 999);
        assert_eq!(row["iggy_headers"], "mine");
    }

    #[test]
    fn given_text_and_proto_json_payloads_should_parse_them() {
        let settings = settings(false, false);
        let encoded = encode_with(
            &settings,
            vec![
                message(1, Payload::Text(r#"{"a":1}"#.into())),
                message(2, Payload::Proto(r#"{"b":2}"#.into())),
            ],
        );
        assert_eq!(encoded.rejected, [] as [Rejected; 0]);
        assert_eq!(parse(&encoded.chunks[0].rows[0])["a"], 1);
        assert_eq!(parse(&encoded.chunks[0].rows[1])["b"], 2);
    }

    #[test]
    fn given_payloads_that_are_not_json_objects_should_reject_them() {
        let settings = settings(false, false);
        // One call each, because the runtime never mixes schemas in a call.
        for payload in [
            Payload::Raw(vec![1, 2, 3]),
            Payload::Text("plain text".into()),
            Payload::Proto("plain text".into()),
            Payload::Avro(vec![0]),
            Payload::FlatBuffer(vec![0]),
            json("[1,2]"),
            json("null"),
        ] {
            let name = format!("{payload:?}");
            let encoded = encode_with(&settings, vec![message(1, payload)]);
            assert_eq!(encoded.rejected.len(), 1, "{name}");
            assert!(encoded.chunks.is_empty(), "{name}");
        }
    }

    #[test]
    fn given_an_array_between_objects_should_reject_it_and_keep_the_others() {
        let settings = settings(false, false);
        let encoded = encode_with(
            &settings,
            vec![
                message(1, json(r#"{"a":1}"#)),
                message(2, json("[]")),
                message(3, json(r#"{"a":3}"#)),
            ],
        );
        let offsets: Vec<u64> = encoded.rejected.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![2]);
        assert_eq!(encoded.chunks.len(), 1);
        assert_eq!(encoded.chunks[0].rows, [r#"{"a":1}"#, r#"{"a":3}"#]);
    }

    #[test]
    fn given_stop_at_rejected_should_keep_only_the_rows_in_front_of_it() {
        let settings = settings(false, false);
        let encoded = encode_stopping(
            &settings,
            vec![
                message(1, json(r#"{"a":1}"#)),
                message(2, json(r#"{"a":2}"#)),
                message(3, json("[]")),
                message(4, json(r#"{"a":4}"#)),
                message(5, json("[]")),
            ],
            true,
        );
        let offsets: Vec<u64> = encoded.rejected.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![3]);
        assert_eq!(encoded.chunks.len(), 1);
        assert_eq!(encoded.chunks[0].rows.len(), 2);
        assert_eq!(encoded.chunks[0].last_offset, 2);
    }

    #[test]
    fn given_rejected_first_message_and_stop_at_rejected_should_encode_no_rows() {
        let settings = settings(false, false);
        let encoded = encode_stopping(
            &settings,
            vec![message(1, json("[]")), message(2, json(r#"{"a":2}"#))],
            true,
        );
        assert_eq!(encoded.rejected.len(), 1);
        assert!(encoded.chunks.is_empty());
    }

    #[test]
    fn given_rejected_message_after_a_full_chunk_should_keep_the_row_in_between() {
        let mut settings = settings(false, false);
        settings.max_request_bytes = r#"[{"a":1},{"a":1}]"#.len();
        let encoded = encode_stopping(
            &settings,
            vec![
                message(1, json(r#"{"a":1}"#)),
                message(2, json(r#"{"a":2}"#)),
                message(3, json(r#"{"a":3}"#)),
                message(4, json("[]")),
                message(5, json(r#"{"a":5}"#)),
            ],
            true,
        );
        let rows: Vec<&[String]> = encoded.chunks.iter().map(|c| c.rows.as_slice()).collect();
        assert_eq!(
            rows,
            [
                vec![r#"{"a":1}"#.to_owned(), r#"{"a":2}"#.to_owned()],
                vec![r#"{"a":3}"#.to_owned()]
            ]
        );
        let offsets: Vec<u64> = encoded.rejected.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![4]);
    }

    #[test]
    fn given_batch_over_the_budget_when_one_chunk_is_taken_should_not_encode_the_rest() {
        let mut settings = settings(false, false);
        settings.max_request_bytes = r#"[{"a":1},{"a":1}]"#.len();
        let topic = topic();
        let metadata = messages_metadata();
        let ctx = RowContext {
            topic: &topic,
            messages: &metadata,
            settings: &settings,
            stop_at_rejected: false,
        };
        let messages = (0..6)
            .map(|offset| message(offset, json(r#"{"a":1}"#)))
            .collect();
        let mut chunks = Chunks::new(ctx, messages);

        let chunk = chunks.next().expect("the batch has rows");

        assert_eq!((chunk.first_offset, chunk.last_offset), (0, 1));
        // Offset 2 had to be encoded to find out that it does not fit.
        let left: Vec<u64> = chunks
            .messages
            .as_slice()
            .iter()
            .map(|m| m.offset)
            .collect();
        assert_eq!(left, vec![3, 4, 5]);
    }

    #[test]
    fn given_headers_enabled_should_write_shared_header_cases_as_json_text() {
        let settings = settings(false, true);
        let mut with_headers = message(1, json(r#"{"a":1}"#));
        with_headers.headers = Some(header_case_map());
        let encoded = encode_with(&settings, vec![with_headers]);

        let row = parse(&encoded.chunks[0].rows[0]);
        let text = row["iggy_headers"].as_str().expect("headers are JSON text");
        let headers: serde_json::Map<String, Value> =
            serde_json::from_str(text).expect("headers text is a JSON object");
        let cases = header_cases();
        assert_eq!(headers.len(), cases.len());
        for case in &cases {
            assert_eq!(
                headers[&case.expected_name]["data"], case.label,
                "case {}",
                case.label
            );
        }
    }

    #[test]
    fn given_empty_or_missing_headers_should_write_null_headers() {
        let settings = settings(false, true);
        let mut empty = message(1, json(r#"{"a":1}"#));
        empty.headers = Some(BTreeMap::new());
        let spoofed = message(2, json(r#"{"a":2,"iggy_headers":"from the payload"}"#));
        let encoded = encode_with(
            &settings,
            vec![empty, spoofed, message(3, json(r#"{"a":3}"#))],
        );
        for row in &encoded.chunks[0].rows {
            assert!(parse(row)["iggy_headers"].is_null(), "{row}");
        }
    }

    #[test]
    fn given_rows_over_the_budget_should_split_into_chunks_that_fit() {
        let mut settings = settings(false, false);
        settings.max_request_bytes = 100;
        let messages = (0..10)
            .map(|offset| message(offset, json(r#"{"value":"0123456789"}"#)))
            .collect();
        let encoded = encode_with(&settings, messages);

        assert_eq!(encoded.rejected, [] as [Rejected; 0]);
        let rows: usize = encoded.chunks.iter().map(|chunk| chunk.rows.len()).sum();
        assert_eq!(rows, 10);
        assert!(encoded.chunks.len() > 1);
        let mut next_offset = 0;
        for chunk in &encoded.chunks {
            let body = format!("[{}]", chunk.rows.join(","));
            assert!(body.len() <= 100, "body of {} bytes", body.len());
            assert_eq!(chunk.first_offset, next_offset);
            next_offset = chunk.last_offset + 1;
        }
    }

    #[test]
    fn given_rows_that_fill_the_budget_should_split_when_it_is_one_byte_smaller() {
        let rows_per_chunk = |max_request_bytes: usize| -> Vec<usize> {
            let mut settings = settings(false, false);
            settings.max_request_bytes = max_request_bytes;
            let messages = (0..3)
                .map(|offset| message(offset, json(r#"{"v":1}"#)))
                .collect();
            let encoded = encode_with(&settings, messages);
            encoded
                .chunks
                .iter()
                .map(|chunk| chunk.rows.len())
                .collect()
        };
        let body = r#"[{"v":1},{"v":1},{"v":1}]"#;

        assert_eq!(rows_per_chunk(body.len()), [3]);
        assert_eq!(rows_per_chunk(body.len() - 1), [2, 1]);
    }

    #[test]
    fn given_row_that_fills_the_budget_should_reject_it_when_it_is_one_byte_smaller() {
        let rejected = |max_request_bytes: usize| -> usize {
            let mut settings = settings(false, false);
            settings.max_request_bytes = max_request_bytes;
            let encoded = encode_with(&settings, vec![message(1, json(r#"{"v":1}"#))]);
            assert_eq!(encoded.chunks.len() + encoded.rejected.len(), 1);
            encoded.rejected.len()
        };
        let body = r#"[{"v":1}]"#;

        assert_eq!(rejected(body.len()), 0);
        assert_eq!(rejected(body.len() - 1), 1);
    }

    #[test]
    fn given_single_row_over_the_budget_should_reject_it() {
        let mut settings = settings(false, false);
        settings.max_request_bytes = 20;
        let encoded = encode_with(
            &settings,
            vec![
                message(1, json(r#"{"value":"far too long for the budget"}"#)),
                message(2, json(r#"{"v":1}"#)),
            ],
        );
        assert_eq!(encoded.rejected.len(), 1);
        assert_eq!(encoded.rejected[0].offset, 1);
        assert_eq!(encoded.chunks[0].first_offset, 2);
    }

    #[test]
    fn given_settings_should_list_the_columns_the_table_needs() {
        assert_eq!(required_columns(&settings(false, false)), [] as [&str; 0]);
        assert_eq!(
            required_columns(&settings(false, true)),
            vec!["iggy_headers"]
        );
        assert_eq!(required_columns(&settings(true, false)).len(), 6);
        assert_eq!(required_columns(&settings(true, true)).len(), 7);
    }
}
