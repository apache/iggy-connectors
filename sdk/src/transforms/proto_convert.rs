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

use base64::Engine;
use iggy_common::IggyTimestamp;
use prost::Message;
use prost_types::field_descriptor_proto::Type;
use serde::{Deserialize, Serialize};
use simd_json::prelude::ValueAsScalar;
use std::collections::HashMap;
use std::path::PathBuf;
use tracing::error;

use super::{Transform, TransformType};
use crate::encoders::proto::ProtoStreamEncoder;
use crate::{DecodedMessage, Error, Payload, Schema, TopicMetadata, convert::apply_field_mappings};

/// Format conversion settings for protobuf.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtoConvertConfig {
    /// Expected input schema.
    pub source_format: Schema,
    /// Requested output schema.
    pub target_format: Schema,
    /// Path to the schema file.
    pub schema_path: Option<PathBuf>,
    /// Fully qualified protobuf message name.
    pub message_type: Option<String>,
    /// Field names keyed by their original names.
    pub field_mappings: Option<HashMap<String, String>>,
    /// Reserved URL for a remote schema registry.
    pub schema_registry_url: Option<String>,
    /// Precompiled protobuf file descriptors.
    pub descriptor_set: Option<Vec<u8>>,
    /// Directories to search for schema imports.
    pub include_paths: Vec<PathBuf>,
    /// Reserved for compatibility. This option has no effect.
    pub preserve_unknown_fields: bool,
    /// Options for the conversion.
    pub conversion_options: ConversionOptions,
}

/// Options for converting protobuf messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "These independent switches are part of the public serialized configuration"
)]
pub struct ConversionOptions {
    /// Reserved for compatibility. Invalid fields are handled the same way regardless of this
    /// value.
    pub validate_messages: bool,
    /// Preference for indented JSON output.
    pub pretty_json: bool,
    /// Request schema metadata in the output.
    pub include_metadata: bool,
    /// Reserved for compatibility. This option does not change `Any` type URLs.
    pub type_url_prefix: String,
    /// Reserved for compatibility. This option does not enable strict checks.
    pub strict_mode: bool,
}

impl Default for ProtoConvertConfig {
    fn default() -> Self {
        Self {
            source_format: Schema::Proto,
            target_format: Schema::Json,
            schema_path: None,
            message_type: None,
            field_mappings: None,
            schema_registry_url: None,
            descriptor_set: None,
            include_paths: vec![PathBuf::from(".")],
            preserve_unknown_fields: false,
            conversion_options: ConversionOptions::default(),
        }
    }
}

impl Default for ConversionOptions {
    fn default() -> Self {
        Self {
            validate_messages: true,
            pretty_json: false,
            include_metadata: false,
            type_url_prefix: "type.googleapis.com".to_string(),
            strict_mode: false,
        }
    }
}

/// Converts messages to or from protobuf.
pub struct ProtoConvert {
    config: ProtoConvertConfig,
    message_descriptor: Option<prost_types::DescriptorProto>,
}

impl ProtoConvert {
    /// Load the configured schema and log any loading failure.
    pub fn new(config: ProtoConvertConfig) -> Self {
        let mut converter = Self {
            config,
            message_descriptor: None,
        };

        if (converter.config.schema_path.is_some() || converter.config.descriptor_set.is_some())
            && let Err(e) = converter.load_schema()
        {
            tracing::error!("Failed to load schema during converter creation: {}", e);
        }

        converter
    }

    /// Use the default settings.
    #[must_use]
    pub fn new_default() -> Self {
        Self::new(ProtoConvertConfig::default())
    }

    /// Load the configured protobuf descriptors and resolve the message type.
    ///
    /// # Errors
    /// Returns an error if the schema cannot be compiled or the descriptors are invalid.
    pub fn load_schema(&mut self) -> Result<(), Error> {
        let descriptors = if let Some(path) = &self.config.schema_path {
            protox::compile([path], &self.config.include_paths).map_err(|error| {
                Error::InitError(format!("Failed to compile proto schema: {error}"))
            })?
        } else if let Some(bytes) = self.config.descriptor_set.as_deref() {
            prost_types::FileDescriptorSet::decode(bytes)
                .map_err(|_| Error::InvalidProtobufPayload)?
        } else {
            return Ok(());
        };

        self.message_descriptor = self.config.message_type.as_deref().and_then(|name| {
            ProtoStreamEncoder::find_message_descriptor_by_name(&descriptors, name)
        });
        Ok(())
    }

    fn encode_json_with_schema(
        json_value: &simd_json::OwnedValue,
        message_descriptor: &prost_types::DescriptorProto,
    ) -> Result<Vec<u8>, Error> {
        let simd_json::OwnedValue::Object(fields) = json_value else {
            return Err(Error::InvalidJsonPayload);
        };
        let mut buffer = Vec::new();
        for field in &message_descriptor.field {
            let Some(value) = fields.get(field.name()) else {
                continue;
            };
            if ProtoStreamEncoder::holds_packed_text(value, field) {
                error!(
                    "Failed to encode field {}: text in a repeated field of type {:?}",
                    field.name(),
                    field.r#type()
                );
                continue;
            }
            match Self::encode_field(&mut buffer, field, value) {
                Ok(()) => {}
                // A number that an integer, enum or float field cannot hold, or text that an
                // integer field cannot hold. Without the field, a reader sees its default, or
                // refuses the message when the field is required, so the message fails instead.
                Err(Error::Serialization(reason)) => {
                    return Err(Error::Serialization(format!(
                        "Field {}: {reason}",
                        field.name()
                    )));
                }
                Err(error) => error!("Failed to encode field {}: {error}", field.name()),
            }
        }
        Ok(buffer)
    }

    fn encode_field(
        buffer: &mut Vec<u8>,
        field: &prost_types::FieldDescriptorProto,
        value: &simd_json::OwnedValue,
    ) -> Result<(), Error> {
        const WIRE_FIXED64: u64 = 1;
        const WIRE_LENGTH_DELIMITED: u64 = 2;
        const WIRE_FIXED32: u64 = 5;

        // Validate before the tag so a skipped field leaves no partial bytes.
        let tag = i64::from(field.number()).cast_unsigned() << 3;
        let mut write_bytes = |wire_type: u64, bytes: &[u8]| {
            ProtoStreamEncoder::encode_varint(buffer, tag | wire_type);
            if wire_type == WIRE_LENGTH_DELIMITED {
                ProtoStreamEncoder::encode_varint(buffer, bytes.len() as u64);
            }
            buffer.extend_from_slice(bytes);
        };

        match field.r#type() {
            Type::String => {
                let text = value.as_str().ok_or(Error::InvalidJsonPayload)?;
                write_bytes(WIRE_LENGTH_DELIMITED, text.as_bytes());
            }
            Type::Bytes | Type::Message => {
                let bytes = ProtoStreamEncoder::extract_bytes_from_json(value)?;
                write_bytes(WIRE_LENGTH_DELIMITED, &bytes);
            }
            Type::Group => {
                let bytes = simd_json::to_vec(value).map_err(|_| Error::InvalidJsonPayload)?;
                write_bytes(WIRE_LENGTH_DELIMITED, &bytes);
            }
            Type::Fixed32 => write_bytes(
                WIRE_FIXED32,
                &ProtoStreamEncoder::extract_integer_from_json::<u32>(value)?.to_le_bytes(),
            ),
            Type::Fixed64 => write_bytes(
                WIRE_FIXED64,
                &ProtoStreamEncoder::extract_integer_from_json::<u64>(value)?.to_le_bytes(),
            ),
            Type::Sfixed32 => write_bytes(
                WIRE_FIXED32,
                &ProtoStreamEncoder::extract_integer_from_json::<i32>(value)?.to_le_bytes(),
            ),
            Type::Sfixed64 => write_bytes(
                WIRE_FIXED64,
                &ProtoStreamEncoder::extract_integer_from_json::<i64>(value)?.to_le_bytes(),
            ),
            Type::Float => {
                write_bytes(WIRE_FIXED32, &Self::single_from_json(value)?.to_le_bytes());
            }
            Type::Double => {
                let double = value.cast_f64().ok_or(Error::InvalidJsonPayload)?;
                write_bytes(WIRE_FIXED64, &double.to_le_bytes());
            }
            Type::Int32 => {
                let signed = ProtoStreamEncoder::extract_integer_from_json::<i32>(value)?;
                Self::encode_varint_field(buffer, tag, i64::from(signed).cast_unsigned());
            }
            // Text in an enum field is the name of a value, which is not resolved here, so
            // only a number is read.
            Type::Enum => {
                let number = ProtoStreamEncoder::integer_from_json_number::<i32>(value)?;
                Self::encode_varint_field(buffer, tag, i64::from(number).cast_unsigned());
            }
            Type::Int64 => {
                let signed = ProtoStreamEncoder::extract_integer_from_json::<i64>(value)?;
                Self::encode_varint_field(buffer, tag, signed.cast_unsigned());
            }
            Type::Sint32 => {
                let signed = ProtoStreamEncoder::extract_integer_from_json::<i32>(value)?;
                let zigzag = ((signed << 1) ^ (signed >> 31)).cast_unsigned();
                Self::encode_varint_field(buffer, tag, u64::from(zigzag));
            }
            Type::Sint64 => {
                let signed = ProtoStreamEncoder::extract_integer_from_json::<i64>(value)?;
                let zigzag = ((signed << 1) ^ (signed >> 63)).cast_unsigned();
                Self::encode_varint_field(buffer, tag, zigzag);
            }
            Type::Uint32 => {
                let unsigned = ProtoStreamEncoder::extract_integer_from_json::<u32>(value)?;
                Self::encode_varint_field(buffer, tag, u64::from(unsigned));
            }
            Type::Uint64 => {
                let unsigned = ProtoStreamEncoder::extract_integer_from_json::<u64>(value)?;
                Self::encode_varint_field(buffer, tag, unsigned);
            }
            Type::Bool => {
                let boolean = value.as_bool().ok_or(Error::InvalidJsonPayload)?;
                Self::encode_varint_field(buffer, tag, u64::from(boolean));
            }
        }
        Ok(())
    }

    /// Reads a float field. The cast rounds to single precision. A finite number that it
    /// rounds to infinity is an error here.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "A protobuf float field requires single precision"
    )]
    fn single_from_json(value: &simd_json::OwnedValue) -> Result<f32, Error> {
        let double = value.cast_f64().ok_or(Error::InvalidJsonPayload)?;
        let single = double as f32;
        if single.is_infinite() && double.is_finite() {
            return Err(Error::Serialization(format!(
                "JSON number {double:?} is out of range for a protobuf float"
            )));
        }
        Ok(single)
    }

    fn encode_varint_field(buffer: &mut Vec<u8>, tag: u64, value: u64) {
        ProtoStreamEncoder::encode_varint(buffer, tag);
        ProtoStreamEncoder::encode_varint(buffer, value);
    }

    fn apply_field_transformations(&self, payload: Payload) -> Payload {
        if let Some(mappings) = &self.config.field_mappings {
            apply_field_mappings(payload, |key| mappings.get(&key).cloned().unwrap_or(key))
        } else {
            payload
        }
    }

    fn convert_from_protobuf(&self, payload: Payload) -> Result<Payload, Error> {
        match self.config.target_format {
            Schema::Json => self.protobuf_to_json(payload),
            Schema::Text => Self::protobuf_to_text(payload),
            Schema::Raw => Self::protobuf_to_raw(payload),
            Schema::Proto => Ok(payload),
            Schema::FlatBuffer => {
                // Convert protobuf to raw bytes first, then wrap as FlatBuffer
                let raw_payload = Self::protobuf_to_raw(payload)?;
                if let Payload::Raw(data) = raw_payload {
                    Ok(Payload::FlatBuffer(data))
                } else {
                    Err(Error::InvalidPayloadType)
                }
            }
            Schema::Avro => {
                // Convert protobuf to raw bytes first, then wrap as Avro
                let raw_payload = Self::protobuf_to_raw(payload)?;
                if let Payload::Raw(data) = raw_payload {
                    Ok(Payload::Avro(data))
                } else {
                    Err(Error::InvalidPayloadType)
                }
            }
        }
    }

    fn convert_to_protobuf(&self, payload: Payload) -> Result<Payload, Error> {
        match self.config.source_format {
            Schema::Json => self.json_to_protobuf(payload),
            Schema::Text => self.text_to_protobuf(payload),
            Schema::Raw => Self::raw_to_protobuf(payload),
            Schema::Proto => Ok(payload),
            Schema::FlatBuffer => {
                // Convert FlatBuffer to raw bytes first, then to protobuf
                if let Payload::FlatBuffer(data) = payload {
                    Self::raw_to_protobuf(Payload::Raw(data))
                } else {
                    Err(Error::InvalidPayloadType)
                }
            }
            Schema::Avro => {
                // Convert Avro to raw bytes first, then to protobuf
                if let Payload::Avro(data) = payload {
                    Self::raw_to_protobuf(Payload::Raw(data))
                } else {
                    Err(Error::InvalidPayloadType)
                }
            }
        }
    }

    fn protobuf_to_json(&self, payload: Payload) -> Result<Payload, Error> {
        match payload {
            Payload::Proto(proto_text) => {
                let mut proto_bytes = proto_text.clone().into_bytes();
                crate::json::to_owned_value(&mut proto_bytes).map_or_else(|_| {
                    let json_value = simd_json::json!({
                        "proto_text": proto_text,
                        "format": "text"
                    });
                    Ok(Payload::Json(json_value))
                }, |json_value| if self.config.conversion_options.include_metadata {
                        let enriched_json = simd_json::json!({
                            "data": json_value,
                            "metadata": {
                                "converted_from": "protobuf",
                                "timestamp": IggyTimestamp::now().as_millis(),
                                "message_type": self.config.message_type.clone().unwrap_or_else(|| "unknown".to_string())
                            }
                        });
                        Ok(Payload::Json(enriched_json))
                    } else {
                        Ok(Payload::Json(json_value))
                    })
            }
            Payload::Raw(data) => {
                if let Ok(any) = prost_types::Any::decode(data.as_slice()) {
                    let json_value = if self.config.conversion_options.include_metadata {
                        simd_json::json!({
                            "type_url": any.type_url,
                            "value": base64::engine::general_purpose::STANDARD.encode(&any.value),
                            "metadata": {
                                "converted_from": "protobuf_any",
                                "timestamp": IggyTimestamp::now().as_millis()
                            }
                        })
                    } else {
                        simd_json::json!({
                            "type_url": any.type_url,
                            "value": base64::engine::general_purpose::STANDARD.encode(&any.value)
                        })
                    };
                    Ok(Payload::Json(json_value))
                } else {
                    let json_value = simd_json::json!({
                        "binary_data": base64::engine::general_purpose::STANDARD.encode(&data),
                        "format": "raw_binary"
                    });
                    Ok(Payload::Json(json_value))
                }
            }
            Payload::Json(_) | Payload::Text(_) | Payload::FlatBuffer(_) | Payload::Avro(_) => {
                Err(Error::InvalidPayloadType)
            }
        }
    }

    fn json_to_protobuf(&self, payload: Payload) -> Result<Payload, Error> {
        let Payload::Json(json_value) = payload else {
            return Err(Error::InvalidPayloadType);
        };
        if let Some(descriptor) = &self.message_descriptor {
            match Self::encode_json_with_schema(&json_value, descriptor) {
                Ok(bytes) => return Ok(Payload::Raw(bytes)),
                // The text would carry the same number to a reader that expects the message.
                Err(error @ Error::Serialization(_)) => return Err(error),
                Err(error) => {
                    error!("Schema-based conversion failed: {error}, falling back to proto text");
                }
            }
        }

        self.json_text(&json_value).map(Payload::Proto)
    }

    fn json_text(&self, value: &simd_json::OwnedValue) -> Result<String, Error> {
        if self.config.conversion_options.pretty_json {
            simd_json::to_string_pretty(value)
        } else {
            simd_json::to_string(value)
        }
        .map_err(|_| Error::InvalidJsonPayload)
    }

    fn protobuf_to_text(payload: Payload) -> Result<Payload, Error> {
        match payload {
            Payload::Proto(proto_text) => Ok(Payload::Text(proto_text)),
            Payload::Raw(data) => {
                if let Ok(any) = prost_types::Any::decode(data.as_slice()) {
                    let text = format!(
                        "Type: {}\nData: {} bytes\nBase64: {}",
                        any.type_url,
                        any.value.len(),
                        base64::engine::general_purpose::STANDARD.encode(&any.value)
                    );
                    Ok(Payload::Text(text))
                } else {
                    let text = format!(
                        "Binary protobuf data: {} bytes\nBase64: {}",
                        data.len(),
                        base64::engine::general_purpose::STANDARD.encode(&data)
                    );
                    Ok(Payload::Text(text))
                }
            }
            Payload::Json(_) | Payload::Text(_) | Payload::FlatBuffer(_) | Payload::Avro(_) => {
                Err(Error::InvalidPayloadType)
            }
        }
    }

    fn text_to_protobuf(&self, payload: Payload) -> Result<Payload, Error> {
        match payload {
            Payload::Text(text) => {
                let mut text_bytes = text.clone().into_bytes();
                crate::json::to_owned_value(&mut text_bytes).map_or_else(
                    |_| Ok(Payload::Proto(text)),
                    |json_value| self.json_to_protobuf(Payload::Json(json_value)),
                )
            }
            Payload::Json(_)
            | Payload::Raw(_)
            | Payload::Proto(_)
            | Payload::FlatBuffer(_)
            | Payload::Avro(_) => Err(Error::InvalidPayloadType),
        }
    }

    fn protobuf_to_raw(payload: Payload) -> Result<Payload, Error> {
        match payload {
            Payload::Proto(proto_text) => Ok(Payload::Raw(proto_text.into_bytes())),
            Payload::Raw(data) => Ok(Payload::Raw(data)),
            Payload::Json(_) | Payload::Text(_) | Payload::FlatBuffer(_) | Payload::Avro(_) => {
                Err(Error::InvalidPayloadType)
            }
        }
    }

    fn raw_to_protobuf(payload: Payload) -> Result<Payload, Error> {
        match payload {
            Payload::Raw(data) => String::from_utf8(data).map_or_else(
                |err| {
                    let base64_text =
                        base64::engine::general_purpose::STANDARD.encode(err.as_bytes());
                    Ok(Payload::Proto(format!("binary_data: \"{base64_text}\"")))
                },
                |text| Ok(Payload::Proto(text)),
            ),
            Payload::Json(_)
            | Payload::Text(_)
            | Payload::Proto(_)
            | Payload::FlatBuffer(_)
            | Payload::Avro(_) => Err(Error::InvalidPayloadType),
        }
    }
}

impl Transform for ProtoConvert {
    fn r#type(&self) -> TransformType {
        TransformType::ProtoConvert
    }

    fn transform(
        &self,
        _metadata: &TopicMetadata,
        mut message: DecodedMessage,
    ) -> Result<Option<DecodedMessage>, Error> {
        let transformed_payload = self.apply_field_transformations(message.payload);

        let converted_payload = match (self.config.source_format, self.config.target_format) {
            (Schema::Proto, _) => self.convert_from_protobuf(transformed_payload)?,

            (_, Schema::Proto) => self.convert_to_protobuf(transformed_payload)?,

            (Schema::Json, Schema::Text) => {
                if let Payload::Json(json_value) = transformed_payload {
                    Payload::Text(self.json_text(&json_value)?)
                } else {
                    return Err(Error::InvalidPayloadType);
                }
            }
            (Schema::Text, Schema::Json) => {
                if let Payload::Text(text) = transformed_payload {
                    let mut text_bytes = text.into_bytes();
                    let json_value = crate::json::to_owned_value(&mut text_bytes)
                        .map_err(|_| Error::InvalidJsonPayload)?;
                    Payload::Json(json_value)
                } else {
                    return Err(Error::InvalidPayloadType);
                }
            }
            (Schema::Json, Schema::Raw) => {
                if let Payload::Json(json_value) = transformed_payload {
                    let bytes =
                        simd_json::to_vec(&json_value).map_err(|_| Error::InvalidJsonPayload)?;
                    Payload::Raw(bytes)
                } else {
                    return Err(Error::InvalidPayloadType);
                }
            }
            (Schema::Raw, Schema::Json) => {
                if let Payload::Raw(mut data) = transformed_payload {
                    let json_value = crate::json::to_owned_value(&mut data)
                        .map_err(|_| Error::InvalidJsonPayload)?;
                    Payload::Json(json_value)
                } else {
                    return Err(Error::InvalidPayloadType);
                }
            }

            (source, target) if source == target => transformed_payload,

            _ => return Err(Error::InvalidPayloadType),
        };

        message.payload = converted_payload;
        Ok(Some(message))
    }
}

impl Default for ProtoConvert {
    fn default() -> Self {
        Self::new_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StreamDecoder;
    use crate::decoders::proto::{ProtoConfig, ProtoStreamDecoder};
    use crate::encoders::proto::integer_cases::{self, Integers, NUMBERS, TEXT};
    use crate::{DecodedMessage, TopicMetadata};
    use std::collections::HashMap;
    use std::path::PathBuf;

    #[derive(Clone, PartialEq, prost::Message)]
    struct MixedRecord {
        #[prost(string, tag = "1")]
        name: String,
        #[prost(int32, tag = "2")]
        count: i32,
        #[prost(bool, tag = "3")]
        active: bool,
    }

    #[test]
    fn given_invalid_field_when_converting_with_schema_should_keep_valid_wire_data() {
        let descriptor = protox_parse::parse(
            "record.proto",
            r#"syntax = "proto3";
            message MixedRecord {
                string name = 1;
                int32 count = 2;
                bool active = 3;
            }"#,
        )
        .expect("test schema must parse");
        let descriptor_set = prost_types::FileDescriptorSet {
            file: vec![descriptor],
        };
        let converter = ProtoConvert::new(ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Proto,
            message_type: Some("MixedRecord".to_string()),
            descriptor_set: Some(descriptor_set.encode_to_vec()),
            ..ProtoConvertConfig::default()
        });
        for (payload, name, count, active) in [
            (
                simd_json::json!({"name": 123, "count": -1, "active": true}),
                "",
                -1,
                true,
            ),
            (
                simd_json::json!({"name": "kept", "count": [1], "active": true}),
                "kept",
                0,
                true,
            ),
            (
                simd_json::json!({"name": "kept", "count": 300, "active": 123}),
                "kept",
                300,
                false,
            ),
        ] {
            let output = converter
                .transform(
                    &create_test_metadata(),
                    create_test_message(Payload::Json(payload)),
                )
                .expect("invalid fields are skipped")
                .expect("the valid sibling keeps the message");
            let Payload::Raw(bytes) = output.payload else {
                panic!("a loaded schema must produce binary protobuf");
            };
            let decoded = MixedRecord::decode(bytes.as_slice())
                .expect("skipping a field must not leave an incomplete protobuf tag");
            assert_eq!(decoded.name, name);
            assert_eq!(decoded.count, count);
            assert_eq!(decoded.active, active);
        }
    }

    #[test]
    fn given_one_configured_instance_when_objects_and_scalars_are_converted_should_emit_different_payload_variants()
     {
        // `encode_json_with_schema` only encodes a top-level object, so the
        // variant this transform returns turns on the message rather than on
        // the config. A batch carrying both shapes reaches the runtime as a mix
        // and has to be split into one FFI call per variant.
        let descriptor = protox_parse::parse(
            "record.proto",
            r#"syntax = "proto3";
            message StringRecord {
                string first = 1;
                string second = 2;
            }"#,
        )
        .expect("test schema must parse");
        let descriptor_set = prost_types::FileDescriptorSet {
            file: vec![descriptor],
        };
        let converter = ProtoConvert::new(ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Proto,
            message_type: Some("StringRecord".to_string()),
            descriptor_set: Some(descriptor_set.encode_to_vec()),
            ..ProtoConvertConfig::default()
        });

        for (payload, expected) in [
            (
                simd_json::json!({"first": "encoded", "second": "encoded"}),
                Schema::Raw,
            ),
            (simd_json::json!([1, 2, 3]), Schema::Proto),
        ] {
            let output = converter
                .transform(
                    &create_test_metadata(),
                    create_test_message(Payload::Json(payload)),
                )
                .expect("the conversion must not fail")
                .expect("the message must survive");

            assert_eq!(
                output.payload.schema(),
                expected,
                "one instance produced {} for a payload expected to be {expected}",
                output.payload.schema()
            );
        }
    }

    #[test]
    fn given_number_that_an_integer_field_holds_when_converting_should_encode_it() {
        let converter = integers_converter();
        for (fields, number, expected) in NUMBERS {
            let Some(expected) = expected else { continue };
            for field in *fields {
                let bytes = try_convert_integer(&converter, field, number)
                    .expect("the field holds the number");
                let message = Integers::decode(bytes.as_slice())
                    .expect("a loaded schema must produce binary protobuf");
                assert_eq!(message.value_of(field), *expected, "{field}: {number}");
            }
        }
    }

    #[test]
    fn given_number_that_an_integer_field_cannot_hold_when_converting_should_fail_the_message() {
        let converter = integers_converter();
        for (fields, number, _) in NUMBERS.iter().filter(|(_, _, held)| held.is_none()) {
            for field in *fields {
                let result = try_convert_integer(&converter, field, number);
                assert!(
                    matches!(result, Err(Error::Serialization(_))),
                    "{field}: {number} gave {result:?}"
                );
            }
        }
    }

    // Without the field, a reader that checks required fields refuses the whole message, and
    // the producer of the JSON has no way to learn that.
    #[test]
    fn given_number_that_a_required_integer_field_cannot_hold_when_converting_should_fail_the_message()
     {
        let descriptor = protox_parse::parse(
            "order.proto",
            r#"syntax = "proto2";
            message Order {
                required int32 quantity = 1;
                optional string note = 2;
            }"#,
        )
        .expect("test schema must parse");
        let descriptor_set = prost_types::FileDescriptorSet {
            file: vec![descriptor],
        };
        let converter = json_to_proto_converter("Order", descriptor_set.encode_to_vec());
        let convert = |quantity: i64| {
            let payload = Payload::Json(simd_json::json!({"quantity": quantity, "note": "kept"}));
            converter.transform(&create_test_metadata(), create_test_message(payload))
        };

        let held = convert(2_147_483_647).expect("the field holds the number");
        assert!(matches!(
            held.map(|message| message.payload),
            Some(Payload::Raw(_))
        ));

        for quantity in [2_147_483_648, 4_294_967_296] {
            let result = convert(quantity);
            assert!(
                matches!(result, Err(Error::Serialization(_))),
                "{quantity} gave {result:?}"
            );
        }
    }

    #[test]
    fn given_number_as_text_for_an_integer_field_when_converting_should_encode_it_only_in_range() {
        let converter = integers_converter();
        for (field, text, expected) in TEXT {
            let encoded = try_convert_integer(&converter, field, text).map(|bytes| {
                Integers::decode(bytes.as_slice())
                    .expect("a loaded schema must produce binary protobuf")
                    .value_of(field)
            });
            match expected {
                Some(expected) => assert_eq!(encoded, Ok(*expected), "{field}: {text}"),
                None => assert!(
                    matches!(encoded, Err(Error::Serialization(_))),
                    "{field}: {text} gave {encoded:?}"
                ),
            }
        }
    }

    // An enum number is an int32 on the wire, and the encoder does not write enum fields.
    #[test]
    fn given_enum_number_when_converting_should_encode_it_only_within_int32() {
        let converter = integers_converter();
        for (number, expected) in [
            ("2147483647", Some(2_147_483_647)),
            ("-2147483648", Some(-2_147_483_648)),
            ("2147483648", None),
            ("4294967296", None),
            ("1.5", None),
        ] {
            let encoded = try_convert_integer(&converter, "kind", number).map(|bytes| {
                Integers::decode(bytes.as_slice())
                    .expect("a loaded schema must produce binary protobuf")
                    .value_of("kind")
            });
            match expected {
                Some(expected) => assert_eq!(encoded, Ok(expected), "{number}"),
                None => assert!(
                    matches!(encoded, Err(Error::Serialization(_))),
                    "{number} gave {encoded:?}"
                ),
            }
        }
    }

    // A negative enum number is a ten-byte varint on the wire. The decoder has to read it as
    // the int32 that the transform accepts, or a message it decoded cannot be encoded again.
    #[test]
    fn given_negative_enum_number_when_decoding_then_converting_should_keep_the_wire_bytes() {
        let mut wire = Vec::new();
        prost::encoding::int32::encode(11, &-1, &mut wire);
        let decoder = ProtoStreamDecoder::new(ProtoConfig {
            descriptor_set: Some(integer_cases::descriptor_set()),
            message_type: Some(integer_cases::MESSAGE_TYPE.to_string()),
            use_any_wrapper: false,
            ..ProtoConfig::default()
        });

        let Ok(Payload::Json(json)) = decoder.decode(wire.clone()) else {
            panic!("the decoder reads the message as JSON");
        };
        assert_eq!(json, simd_json::json!({"kind": -1}));
        let converted = integers_converter()
            .transform(
                &create_test_metadata(),
                create_test_message(Payload::Json(json)),
            )
            .expect("the transform holds the number")
            .expect("the message is kept");

        let Payload::Raw(bytes) = converted.payload else {
            panic!("a loaded schema must produce binary protobuf");
        };
        assert_eq!(bytes, wire);
    }

    // The error is the only place that says which field failed, and the text is not repeated
    // in it, because it can be anything that a producer sent.
    #[test]
    fn given_value_that_an_integer_field_cannot_hold_when_converting_should_name_the_field() {
        let converter = integers_converter();
        let payload = Payload::Json(simd_json::json!({"int32": 1, "fixed64": "five"}));

        let result = converter.transform(&create_test_metadata(), create_test_message(payload));

        let Err(Error::Serialization(reason)) = result else {
            panic!("expected a serialization error, got {result:?}");
        };
        assert!(reason.contains("fixed64"), "{reason}");
        assert!(!reason.contains("five"), "{reason}");
    }

    // A name is not resolved to its number, and text is not read as a number. The field is
    // the only one here, so leaving it out writes nothing.
    #[test]
    fn given_text_for_an_enum_field_when_converting_should_omit_the_field() {
        let converter = integers_converter();
        for text in [r#""KIND_UNSPECIFIED""#, r#""1""#] {
            assert_eq!(
                try_convert_integer(&converter, "kind", text),
                Ok(Vec::new()),
                "{text}"
            );
        }
    }

    fn json_to_proto_converter(message_type: &str, descriptor_set: Vec<u8>) -> ProtoConvert {
        ProtoConvert::new(ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Proto,
            message_type: Some(message_type.to_string()),
            descriptor_set: Some(descriptor_set),
            ..ProtoConvertConfig::default()
        })
    }

    fn integers_converter() -> ProtoConvert {
        json_to_proto_converter(integer_cases::MESSAGE_TYPE, integer_cases::descriptor_set())
    }

    fn floats_converter() -> ProtoConvert {
        let file = protox_parse::parse(
            "floats.proto",
            r#"syntax = "proto3";
            message Floats {
                float single = 1;
            }"#,
        )
        .expect("test schema must parse");
        json_to_proto_converter(
            "Floats",
            prost_types::FileDescriptorSet { file: vec![file] }.encode_to_vec(),
        )
    }

    #[test]
    fn given_number_out_of_range_for_a_float_field_should_fail_the_message() {
        let converter = floats_converter();
        let convert = |number: &str| {
            let payload = Payload::Json(integer_cases::document("single", number));
            converter
                .transform(&create_test_metadata(), create_test_message(payload))
                .map(|message| message.expect("the message is kept").payload)
        };

        for number in ["1e39", "-1e39", "3.4028236692093846e38", "3.4028236e38"] {
            let Err(Error::Serialization(reason)) = convert(number) else {
                panic!("{number} would be delivered as infinity");
            };
            assert!(reason.starts_with("Field single: "), "{reason}");
        }
        assert_eq!(
            convert("1e300").err(),
            Some(Error::Serialization(
                "Field single: JSON number 1e300 is out of range for a protobuf float".to_owned()
            ))
        );
        // A number that rounds to a finite float is sent as that float. `3.4028235e38` is
        // above the largest float and rounds down to it.
        for (number, single) in [
            ("1.5", 1.5_f32),
            ("0.1", 0.1_f32),
            ("16777217", 16_777_216.0_f32),
            ("3.4028234663852886e38", f32::MAX),
            ("3.4028235e38", f32::MAX),
            ("-3.4028234663852886e38", f32::MIN),
        ] {
            let Ok(Payload::Raw(bytes)) = convert(number) else {
                panic!("a float field holds {number}");
            };
            let mut wire = Vec::new();
            prost::encoding::float::encode(1, &single, &mut wire);
            assert_eq!(bytes, wire, "{number}");
        }
    }

    // A float field never sees these numbers, because the parser refuses them first.
    #[test]
    fn given_text_with_a_number_the_parser_refuses_when_converting_should_pass_it_on() {
        let floats = floats_converter();
        let converter = ProtoConvert::new(ProtoConvertConfig {
            source_format: Schema::Text,
            ..floats.config
        });

        for text in [r#"{"single":18446744073709551616}"#, r#"{"single":1e400}"#] {
            let output = converter
                .transform(
                    &create_test_metadata(),
                    create_test_message(Payload::Text(text.to_owned())),
                )
                .expect("text that is not JSON is not an error")
                .expect("the message is kept");

            let Payload::Proto(passed_on) = output.payload else {
                panic!("the parser read {text} as JSON");
            };
            assert_eq!(passed_on, text);
        }
    }

    #[test]
    fn given_packed_field_from_the_decoder_when_converting_should_omit_it() {
        let file = protox_parse::parse(
            "packed.proto",
            r#"syntax = "proto3";
            message Packed {
                repeated int32 signed = 1;
                repeated uint32 unsigned = 2;
                int32 other = 3;
                repeated string names = 4;
            }"#,
        )
        .expect("test schema must parse");
        let descriptor_set = prost_types::FileDescriptorSet { file: vec![file] }.encode_to_vec();
        let mut wire = Vec::new();
        prost::encoding::int32::encode_packed(1, &[1, 2, 3], &mut wire);
        // The base64 of these bytes has digits only.
        prost::encoding::bytes::encode(2, &vec![0xd7, 0x6d, 0x38], &mut wire);
        let mut kept = Vec::new();
        prost::encoding::int32::encode(3, &7, &mut kept);
        prost::encoding::string::encode(4, &"ada".to_owned(), &mut kept);
        wire.extend_from_slice(&kept);
        let decoder = ProtoStreamDecoder::new(ProtoConfig {
            descriptor_set: Some(descriptor_set.clone()),
            message_type: Some("Packed".to_string()),
            use_any_wrapper: false,
            ..ProtoConfig::default()
        });
        let converter = json_to_proto_converter("Packed", descriptor_set);

        let Ok(Payload::Json(json)) = decoder.decode(wire) else {
            panic!("the decoder reads the message as JSON");
        };
        assert_eq!(
            json,
            simd_json::json!({"signed": "AQID", "unsigned": "1204", "other": 7, "names": "ada"})
        );
        let output = converter
            .transform(
                &create_test_metadata(),
                create_test_message(Payload::Json(json)),
            )
            .expect("base64 is not a number that a field cannot hold")
            .expect("the message is kept");

        let Payload::Raw(bytes) = output.payload else {
            panic!("a loaded schema must produce binary protobuf");
        };
        assert_eq!(bytes, kept, "base64 text is not read as a number");
    }

    fn try_convert_integer(
        converter: &ProtoConvert,
        field: &str,
        number: &str,
    ) -> Result<Vec<u8>, Error> {
        let payload = Payload::Json(integer_cases::document(field, number));
        let output = converter
            .transform(&create_test_metadata(), create_test_message(payload))?
            .expect("the message is kept");
        let Payload::Raw(bytes) = output.payload else {
            panic!("a loaded schema must produce binary protobuf");
        };
        Ok(bytes)
    }

    fn create_test_message(payload: Payload) -> DecodedMessage {
        DecodedMessage {
            id: Some(123),
            offset: Some(456),
            checksum: Some(789),
            timestamp: Some(1_234_567_890),
            origin_timestamp: Some(1_234_567_890),
            headers: None,
            payload,
        }
    }

    fn create_test_metadata() -> TopicMetadata {
        TopicMetadata {
            stream: "test_stream".to_string(),
            topic: "test_topic".to_string(),
        }
    }

    #[test]
    fn transform_should_convert_protobuf_to_json_successfully() {
        let config = ProtoConvertConfig {
            source_format: Schema::Proto,
            target_format: Schema::Json,
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let proto_payload = Payload::Proto(r#"{"name": "John", "age": 30}"#.to_string());
        let message = create_test_message(proto_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Json(json_value) = transformed_message.payload {
                if let simd_json::OwnedValue::Object(map) = json_value {
                    assert!(map.contains_key("name"));
                    assert!(map.contains_key("age"));
                } else {
                    panic!("Expected JSON object");
                }
            } else {
                panic!("Expected JSON payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_convert_json_to_protobuf_successfully() {
        let config = ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Proto,
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let json_payload = Payload::Json(simd_json::json!({
            "user_id": 123,
            "name": "John Doe",
            "email": "john@example.com"
        }));
        let message = create_test_message(json_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Proto(proto_text) = transformed_message.payload {
                assert!(proto_text.contains("user_id"));
                assert!(proto_text.contains("John Doe"));
                assert!(proto_text.contains("john@example.com"));
            } else {
                panic!("Expected Proto payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_apply_field_mappings_during_conversion() {
        let mut field_mappings = HashMap::new();
        let _: Option<_> = field_mappings.insert("user_id".to_string(), "id".to_string());
        let _: Option<_> = field_mappings.insert("full_name".to_string(), "name".to_string());

        let config = ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Json,
            field_mappings: Some(field_mappings),
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let json_payload = Payload::Json(simd_json::json!({
            "user_id": 123,
            "full_name": "John Doe",
            "email": "john@example.com"
        }));
        let message = create_test_message(json_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Json(json_value) = transformed_message.payload {
                if let simd_json::OwnedValue::Object(map) = json_value {
                    assert!(map.contains_key("id"));
                    assert!(map.contains_key("name"));
                    assert!(map.contains_key("email"));
                    assert!(!map.contains_key("user_id"));
                    assert!(!map.contains_key("full_name"));
                } else {
                    panic!("Expected JSON object");
                }
            } else {
                panic!("Expected JSON payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_include_metadata_when_configured() {
        let config = ProtoConvertConfig {
            source_format: Schema::Proto,
            target_format: Schema::Json,
            conversion_options: ConversionOptions {
                include_metadata: true,
                ..ConversionOptions::default()
            },
            message_type: Some("com.example.User".to_string()),
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let proto_payload = Payload::Proto(r#"{"name": "John"}"#.to_string());
        let message = create_test_message(proto_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Json(json_value) = transformed_message.payload {
                if let simd_json::OwnedValue::Object(map) = json_value {
                    assert!(map.contains_key("data"));
                    assert!(map.contains_key("metadata"));

                    if let Some(simd_json::OwnedValue::Object(details)) = map.get("metadata") {
                        assert!(details.contains_key("converted_from"));
                        assert!(details.contains_key("timestamp"));
                        assert!(details.contains_key("message_type"));
                    }
                } else {
                    panic!("Expected JSON object with metadata");
                }
            } else {
                panic!("Expected JSON payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_use_pretty_json_when_configured() {
        let config = ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Text,
            conversion_options: ConversionOptions {
                pretty_json: true,
                ..ConversionOptions::default()
            },
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let json_payload = Payload::Json(simd_json::json!({
            "name": "John",
            "age": 30
        }));
        let message = create_test_message(json_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Text(text) = transformed_message.payload {
                assert!(text.contains('\n'));
                assert!(text.contains("  "));
            } else {
                panic!("Expected Text payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_handle_raw_protobuf_any_message() {
        let config = ProtoConvertConfig {
            source_format: Schema::Proto,
            target_format: Schema::Json,
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let any = prost_types::Any {
            type_url: "type.googleapis.com/google.protobuf.StringValue".to_string(),
            value: b"Hello, World!".to_vec(),
        };
        let encoded_any = prost::Message::encode_to_vec(&any);

        let proto_payload = Payload::Raw(encoded_any);
        let message = create_test_message(proto_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Json(json_value) = transformed_message.payload {
                if let simd_json::OwnedValue::Object(map) = json_value {
                    assert_eq!(
                        map.get("type_url").and_then(|value| value.as_str()),
                        Some("type.googleapis.com/google.protobuf.StringValue")
                    );
                    assert_eq!(
                        map.get("value").and_then(|value| value.as_str()),
                        Some(
                            base64::engine::general_purpose::STANDARD
                                .encode(b"Hello, World!")
                                .as_str()
                        )
                    );
                } else {
                    panic!("Expected JSON object");
                }
            } else {
                panic!("Expected JSON payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_convert_between_json_and_text_directly() {
        let config = ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Text,
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let json_payload = Payload::Json(simd_json::json!({
            "message": "test",
            "number": 42
        }));
        let message = create_test_message(json_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Text(text) = transformed_message.payload {
                assert!(text.contains("message"));
                assert!(text.contains("test"));
                assert!(text.contains("42"));
            } else {
                panic!("Expected Text payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_convert_between_raw_and_json_directly() {
        let config = ProtoConvertConfig {
            source_format: Schema::Raw,
            target_format: Schema::Json,
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let json_string = r#"{"name": "John", "age": 30}"#;
        let raw_payload = Payload::Raw(json_string.as_bytes().to_vec());
        let message = create_test_message(raw_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Json(json_value) = transformed_message.payload {
                if let simd_json::OwnedValue::Object(map) = json_value {
                    assert!(map.contains_key("name"));
                    assert!(map.contains_key("age"));
                } else {
                    panic!("Expected JSON object");
                }
            } else {
                panic!("Expected JSON payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn transform_should_handle_same_format_conversion_gracefully() {
        let config = ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Json,
            ..ProtoConvertConfig::default()
        };
        let converter = ProtoConvert::new(config);
        let metadata = create_test_metadata();

        let json_payload = Payload::Json(simd_json::json!({"test": "data"}));
        let message = create_test_message(json_payload);

        let result = converter.transform(&metadata, message);

        assert!(result.is_ok());
        if let Ok(Some(transformed_message)) = result {
            if let Payload::Json(result_json) = transformed_message.payload {
                assert_eq!(result_json, simd_json::json!({"test": "data"}));
            } else {
                panic!("Expected JSON payload");
            }
        } else {
            panic!("Expected transformed message");
        }
    }

    #[test]
    fn load_schema_should_handle_missing_schema_path_gracefully() {
        let mut converter = ProtoConvert::new(ProtoConvertConfig {
            schema_path: None,
            message_type: None,
            ..ProtoConvertConfig::default()
        });

        let result = converter.load_schema();
        assert!(
            result.is_ok(),
            "Should handle missing schema path gracefully"
        );
    }

    #[test]
    fn given_missing_proto_file_when_loading_schema_should_return_error() {
        let mut converter = ProtoConvert::new(ProtoConvertConfig {
            schema_path: Some(PathBuf::from("test.proto")),
            message_type: Some("com.example.Test".to_string()),
            ..ProtoConvertConfig::default()
        });

        let result = converter.load_schema();

        assert!(matches!(result, Err(Error::InitError(_))), "{result:?}");
    }

    #[test]
    fn config_should_have_sensible_defaults() {
        let config = ProtoConvertConfig::default();

        assert_eq!(config.source_format, Schema::Proto);
        assert_eq!(config.target_format, Schema::Json);
        assert!(config.schema_path.is_none());
        assert!(config.message_type.is_none());
        assert!(config.field_mappings.is_none());
        assert!(config.schema_registry_url.is_none());
        assert!(config.descriptor_set.is_none());
        assert_eq!(config.include_paths, vec![PathBuf::from(".")]);
        assert!(!config.preserve_unknown_fields);

        let conv_opts = &config.conversion_options;
        assert!(conv_opts.validate_messages);
        assert!(!conv_opts.pretty_json);
        assert!(!conv_opts.include_metadata);
        assert_eq!(conv_opts.type_url_prefix, "type.googleapis.com");
        assert!(!conv_opts.strict_mode);
    }

    #[test]
    fn converter_should_be_creatable_with_custom_config() {
        let config = ProtoConvertConfig {
            source_format: Schema::Json,
            target_format: Schema::Proto,
            schema_path: Some(PathBuf::from("schemas/user.proto")),
            message_type: Some("com.example.User".to_string()),
            field_mappings: Some(HashMap::from([
                ("user_id".to_string(), "id".to_string()),
                ("full_name".to_string(), "name".to_string()),
            ])),
            schema_registry_url: Some("http://schema-registry:8081".to_string()),
            descriptor_set: None,
            include_paths: vec![PathBuf::from("."), PathBuf::from("schemas/common")],
            preserve_unknown_fields: true,
            conversion_options: ConversionOptions {
                validate_messages: false,
                pretty_json: true,
                include_metadata: true,
                type_url_prefix: "custom.example.com".to_string(),
                strict_mode: true,
            },
        };

        let converter = ProtoConvert::new(config.clone());

        assert_eq!(converter.config.source_format, config.source_format);
        assert_eq!(converter.config.target_format, config.target_format);
        assert_eq!(converter.config.schema_path, config.schema_path);
        assert_eq!(converter.config.message_type, config.message_type);
        assert_eq!(converter.config.field_mappings, config.field_mappings);
        assert_eq!(
            converter.config.schema_registry_url,
            config.schema_registry_url
        );
        assert_eq!(converter.config.include_paths, config.include_paths);
        assert_eq!(
            converter.config.preserve_unknown_fields,
            config.preserve_unknown_fields
        );
        assert_eq!(
            converter.config.conversion_options.validate_messages,
            config.conversion_options.validate_messages
        );
        assert_eq!(
            converter.config.conversion_options.pretty_json,
            config.conversion_options.pretty_json
        );
        assert_eq!(
            converter.config.conversion_options.include_metadata,
            config.conversion_options.include_metadata
        );
        assert_eq!(
            converter.config.conversion_options.type_url_prefix,
            config.conversion_options.type_url_prefix
        );
        assert_eq!(
            converter.config.conversion_options.strict_mode,
            config.conversion_options.strict_mode
        );
    }

    #[test]
    fn converter_should_return_correct_transform_type() {
        let converter = ProtoConvert::default();
        assert_eq!(converter.r#type(), TransformType::ProtoConvert);
    }
}
