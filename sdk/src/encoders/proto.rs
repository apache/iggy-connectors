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

use std::any::type_name;
use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;

use base64::{Engine as Base64Engine, engine::general_purpose};
use iggy_common::IggyTimestamp;
use prost::Message;
use prost_types::Any;
use prost_types::field_descriptor_proto::{Label, Type};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use tracing::{error, info};

use crate::{Error, Payload, Schema, StreamEncoder, convert::apply_field_mappings};

/// Encoding options for protobuf.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtoEncoderConfig {
    /// Path to the schema file.
    pub schema_path: Option<PathBuf>,
    /// Fully qualified protobuf message name.
    pub message_type: Option<String>,
    /// Use `google.protobuf.Any` when no message descriptor is available.
    pub use_any_wrapper: bool,
    /// JSON names keyed by protobuf field name. Encoding applies the inverse mapping.
    #[serde(default, deserialize_with = "deserialize_field_mappings")]
    pub field_mappings: Option<HashMap<String, String>>,
    /// Reserved URL for a remote schema registry.
    pub schema_registry_url: Option<String>,
    /// Precompiled protobuf file descriptors.
    pub descriptor_set: Option<Vec<u8>>,
    /// Directories to search for schema imports.
    pub include_paths: Vec<PathBuf>,
    /// Requested policy for fields absent from the schema.
    pub preserve_unknown_fields: bool,
    /// Wire encoding preferences.
    pub format_options: ProtoFormatOptions,
}

/// Wire format preferences for protobuf.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtoFormatOptions {
    /// Preference for compact wire encoding.
    pub compact_encoding: bool,
    /// Request validation against the message descriptor.
    pub validate_message: bool,
    /// Prefix for `Any` type URLs.
    pub type_url_prefix: String,
    /// Preference for stable field ordering.
    pub deterministic_encoding: bool,
}

impl Default for ProtoEncoderConfig {
    fn default() -> Self {
        Self {
            schema_path: None,
            message_type: None,
            use_any_wrapper: true,
            field_mappings: None,
            schema_registry_url: None,
            descriptor_set: None,
            include_paths: vec![PathBuf::from(".")],
            preserve_unknown_fields: false,
            format_options: ProtoFormatOptions::default(),
        }
    }
}

impl Default for ProtoFormatOptions {
    fn default() -> Self {
        Self {
            compact_encoding: true,
            validate_message: true,
            type_url_prefix: "type.googleapis.com".to_string(),
            deterministic_encoding: false,
        }
    }
}

fn deserialize_field_mappings<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let field_mappings = Option::<HashMap<String, String>>::deserialize(deserializer)?;
    validate_field_mappings(field_mappings.as_ref()).map_err(D::Error::custom)?;

    Ok(field_mappings)
}

fn validate_field_mappings(field_mappings: Option<&HashMap<String, String>>) -> Result<(), Error> {
    let Some(field_mappings) = field_mappings else {
        return Ok(());
    };

    let mut ordered_mappings = field_mappings.iter().collect::<Vec<_>>();
    ordered_mappings.sort_unstable_by_key(|(protobuf_name, _)| *protobuf_name);

    let mut protobuf_names_by_json_name = HashMap::with_capacity(field_mappings.len());
    for (protobuf_name, json_name) in ordered_mappings {
        if let Some(existing_protobuf_name) =
            protobuf_names_by_json_name.insert(json_name.as_str(), protobuf_name.as_str())
        {
            return Err(Error::InvalidConfigValue(format!(
                "protobuf fields '{existing_protobuf_name}' and '{protobuf_name}' both map to JSON field '{json_name}'"
            )));
        }
    }

    Ok(())
}

/// Encodes messages as protobuf.
pub struct ProtoStreamEncoder {
    config: ProtoEncoderConfig,
    message_descriptor: Option<prost_types::DescriptorProto>,
    file_descriptor_set: Option<prost_types::FileDescriptorSet>,
}

impl ProtoStreamEncoder {
    /// Create an encoder with the default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::new_with_config(ProtoEncoderConfig::default())
    }

    /// For fail-fast configuration and schema validation, use [`try_new`](Self::try_new).
    pub fn new_with_config(config: ProtoEncoderConfig) -> Self {
        let mut encoder = Self {
            config,
            message_descriptor: None,
            file_descriptor_set: None,
        };

        if let Err(error) = validate_field_mappings(encoder.config.field_mappings.as_ref()) {
            error!("Failed to validate protobuf encoder config during creation: {error}");
        } else if (encoder.config.schema_path.is_some() || encoder.config.descriptor_set.is_some())
            && let Err(error) = encoder.load_schema()
        {
            error!("Failed to load schema during encoder creation: {error}");
        }

        encoder
    }

    /// Build the codec and report configuration errors.
    ///
    /// # Errors
    /// Returns an error if the mappings or schema cannot be loaded.
    pub fn try_new(config: ProtoEncoderConfig) -> Result<Self, Error> {
        validate_field_mappings(config.field_mappings.as_ref())?;

        let mut encoder = Self {
            config,
            message_descriptor: None,
            file_descriptor_set: None,
        };
        encoder.load_schema()?;
        Ok(encoder)
    }

    /// Replace the codec settings.
    ///
    /// # Errors
    /// Returns an error if the new configuration or schema is invalid.
    pub fn update_config(
        &mut self,
        config: ProtoEncoderConfig,
        reload_schema: bool,
    ) -> Result<(), Error> {
        validate_field_mappings(config.field_mappings.as_ref())?;

        let old_config = std::mem::replace(&mut self.config, config);
        if reload_schema && let Err(error) = self.load_schema() {
            self.config = old_config;
            return Err(error);
        }
        Ok(())
    }

    /// Load the configured protobuf descriptors and resolve the message type.
    ///
    /// # Errors
    /// Returns an error if the schema cannot be compiled or the descriptors are invalid.
    pub fn load_schema(&mut self) -> Result<(), Error> {
        let schema_path = self.config.schema_path.clone();
        let descriptor_set = self.config.descriptor_set.clone();

        let old_message_descriptor = self.message_descriptor.take();
        let old_file_descriptor_set = self.file_descriptor_set.take();
        let result = if let Some(path) = schema_path {
            self.compile_schema_internal(&path)
        } else if let Some(descriptor_bytes) = descriptor_set {
            self.load_descriptor_set_internal(&descriptor_bytes)
        } else {
            Ok(())
        };
        if result.is_err() {
            self.message_descriptor = old_message_descriptor;
            self.file_descriptor_set = old_file_descriptor_set;
        }
        result
    }

    fn compile_schema_internal(&mut self, schema_path: &PathBuf) -> Result<(), Error> {
        use protox::file::GoogleFileResolver;
        use protox_parse::parse;
        use std::fs;

        info!(
            "Compiling protobuf schema for encoding from: {:?}",
            schema_path
        );

        let proto_content = fs::read_to_string(schema_path)
            .map_err(|error| Error::InitError(format!("Failed to read proto file: {error}")))?;

        let parsed_file = parse(&schema_path.to_string_lossy(), &proto_content)
            .map_err(|e| Error::InitError(format!("Failed to parse proto file: {e}")))?;

        info!(
            "Successfully parsed proto file with package: {:?}",
            parsed_file.package()
        );

        let _resolver = GoogleFileResolver::new();

        for include_path in &self.config.include_paths {
            if include_path.exists() {
                info!("Adding include path: {:?}", include_path);
            }
        }

        match protox::compile([schema_path], &self.config.include_paths) {
            Ok(file_descriptor_set) => {
                info!(
                    "Successfully compiled proto schema with {} files",
                    file_descriptor_set.file.len()
                );

                if let Some(message_type) = &self.config.message_type {
                    self.message_descriptor =
                        Self::find_message_descriptor_by_name(&file_descriptor_set, message_type);
                    info!(
                        "Found message descriptor for encoding type: {}",
                        message_type
                    );
                }

                self.file_descriptor_set = Some(file_descriptor_set);
                Ok(())
            }
            Err(error) => Err(Error::InitError(format!(
                "Failed to compile proto schema: {error}"
            ))),
        }
    }

    pub(crate) fn find_message_descriptor_by_name(
        file_descriptor_set: &prost_types::FileDescriptorSet,
        message_type: &str,
    ) -> Option<prost_types::DescriptorProto> {
        for file_desc in &file_descriptor_set.file {
            let package = file_desc.package.as_deref().unwrap_or("");

            for message_desc in &file_desc.message_type {
                let full_name = if package.is_empty() {
                    message_desc.name.as_deref().unwrap_or("").to_string()
                } else {
                    format!("{}.{}", package, message_desc.name.as_deref().unwrap_or(""))
                };

                if full_name == message_type {
                    info!("Found message descriptor for encoding: {}", full_name);
                    return Some(message_desc.clone());
                }

                if let Some(nested) = Self::find_nested_message(message_desc, message_type, package)
                {
                    return Some(nested);
                }
            }
        }

        error!(
            "Message type '{}' not found in schema for encoding",
            message_type
        );
        None
    }

    fn find_nested_message(
        parent_message: &prost_types::DescriptorProto,
        target_type: &str,
        package: &str,
    ) -> Option<prost_types::DescriptorProto> {
        let parent_name = parent_message.name.as_deref().unwrap_or("");
        let parent_prefix = if package.is_empty() {
            parent_name.to_string()
        } else {
            format!("{package}.{parent_name}")
        };

        for nested_message in &parent_message.nested_type {
            let nested_name = nested_message.name.as_deref().unwrap_or("");
            let full_name = format!("{parent_prefix}.{nested_name}");

            if full_name == target_type {
                info!(
                    "Found nested message descriptor for encoding: {}",
                    full_name
                );
                return Some(nested_message.clone());
            }

            if let Some(deeper) =
                Self::find_nested_message(nested_message, target_type, &parent_prefix)
            {
                return Some(deeper);
            }
        }

        None
    }

    fn load_descriptor_set_internal(&mut self, descriptor_bytes: &[u8]) -> Result<(), Error> {
        use prost::Message;

        let file_descriptor_set = prost_types::FileDescriptorSet::decode(descriptor_bytes)
            .map_err(|_| Error::InvalidProtobufPayload)?;

        if let Some(message_type) = &self.config.message_type {
            self.message_descriptor =
                Self::find_message_descriptor_by_name(&file_descriptor_set, message_type);
            if self.message_descriptor.is_some() {
                info!(
                    "Found message descriptor for encoding type: {}",
                    message_type
                );
            }
        }

        self.file_descriptor_set = Some(file_descriptor_set);

        Ok(())
    }

    fn apply_field_transformations(&self, payload: Payload) -> Payload {
        if let Some(mappings) = &self.config.field_mappings {
            apply_field_mappings(payload, |key| {
                mappings
                    .iter()
                    .find(|(_, json_name)| json_name.as_str() == key.as_str())
                    .map(|(proto_name, _)| proto_name.clone())
                    .unwrap_or(key)
            })
        } else {
            payload
        }
    }

    fn encode_with_schema(&self, payload: Payload) -> Result<Vec<u8>, Error> {
        if let (Some(message_descriptor), Some(file_descriptor_set)) =
            (&self.message_descriptor, &self.file_descriptor_set)
        {
            info!("Using schema-based protobuf encoding");

            match Self::encode_with_message_descriptor(
                payload,
                message_descriptor,
                file_descriptor_set,
            ) {
                Ok(encoded_bytes) => {
                    info!("Successfully encoded message using schema");
                    Ok(encoded_bytes)
                }
                Err(e) => {
                    error!("Schema-based encoding failed: {e}");

                    Err(e)
                }
            }
        } else if self.config.use_any_wrapper {
            self.encode_with_any_wrapper(payload)
        } else {
            payload.try_into_vec()
        }
    }

    fn encode_with_message_descriptor(
        payload: Payload,
        message_descriptor: &prost_types::DescriptorProto,
        _file_descriptor_set: &prost_types::FileDescriptorSet,
    ) -> Result<Vec<u8>, Error> {
        let json_value = match payload {
            Payload::Json(json) => json,
            Payload::Text(text) => crate::json::to_owned_value(&mut text.as_bytes().to_vec())
                .unwrap_or_else(|_| simd_json::json!({ "text": text })),
            Payload::Raw(data) => {
                crate::json::to_owned_value(&mut data.clone()).unwrap_or_else(|_| {
                    simd_json::json!({
                        "data": general_purpose::STANDARD.encode(&data)
                    })
                })
            }
            Payload::Proto(text) => simd_json::json!({ "proto_text": text }),
            Payload::FlatBuffer(data) => simd_json::json!({
                "flatbuffer_size": data.len(),
                "data": general_purpose::STANDARD.encode(&data)
            }),
            Payload::Avro(data) => simd_json::json!({
                "avro_size": data.len(),
                "data": general_purpose::STANDARD.encode(&data)
            }),
        };

        if let simd_json::OwnedValue::Object(json_map) = json_value {
            Self::encode_json_to_protobuf(&json_map, message_descriptor)
        } else {
            let mut wrapped_map = simd_json::owned::Object::new();
            let _: Option<_> = wrapped_map.insert("value".to_string(), json_value);
            Self::encode_json_to_protobuf(&wrapped_map, message_descriptor)
        }
    }

    fn encode_json_to_protobuf(
        json_map: &simd_json::owned::Object,
        message_descriptor: &prost_types::DescriptorProto,
    ) -> Result<Vec<u8>, Error> {
        let mut encoded_data = Vec::new();

        for field_desc in &message_descriptor.field {
            let field_name = field_desc.name.as_deref().unwrap_or("");
            let field_number = field_desc.number();

            if let Some(json_value) = json_map.get(field_name) {
                if Self::holds_packed_text(json_value, field_desc) {
                    return Err(Error::Serialization(format!(
                        "Field {field_name}: text in a repeated field of type {:?}",
                        field_desc.r#type()
                    )));
                }
                let field_bytes = match Self::encode_field_value(json_value, field_desc) {
                    Ok(bytes) => bytes,
                    Err(Error::Serialization(reason)) => {
                        return Err(Error::Serialization(format!(
                            "Field {field_name}: {reason}"
                        )));
                    }
                    Err(error) => return Err(error),
                };

                let wire_type = Self::get_wire_type_for_field(field_desc);
                let tag = (field_number.cast_unsigned() << 3) | u32::from(wire_type);

                Self::encode_varint(&mut encoded_data, u64::from(tag));

                encoded_data.extend_from_slice(&field_bytes);
            }
        }

        Ok(encoded_data)
    }

    fn encode_field_value(
        json_value: &simd_json::OwnedValue,
        field_desc: &prost_types::FieldDescriptorProto,
    ) -> Result<Vec<u8>, Error> {
        match field_desc.r#type() {
            Type::Bool => {
                let value = match json_value {
                    simd_json::OwnedValue::Static(simd_json::StaticNode::Bool(b)) => u64::from(*b),
                    simd_json::OwnedValue::String(s) => match s.as_str() {
                        "true" | "1" => 1,
                        _ => 0,
                    },
                    simd_json::OwnedValue::Static(_)
                    | simd_json::OwnedValue::Array(_)
                    | simd_json::OwnedValue::Object(_) => 0,
                };
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, value);
                Ok(bytes)
            }
            Type::Int32 => {
                let value =
                    i64::from(Self::extract_integer_from_json::<i32>(json_value)?).cast_unsigned();
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, value);
                Ok(bytes)
            }
            Type::Int64 => {
                let value = Self::extract_integer_from_json::<i64>(json_value)?.cast_unsigned();
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, value);
                Ok(bytes)
            }
            Type::Uint32 => {
                let value = u64::from(Self::extract_integer_from_json::<u32>(json_value)?);
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, value);
                Ok(bytes)
            }
            Type::Uint64 => {
                let value = Self::extract_integer_from_json::<u64>(json_value)?;
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, value);
                Ok(bytes)
            }
            Type::Sint32 => {
                let value = Self::extract_integer_from_json::<i32>(json_value)?;
                let zigzag = ((value << 1) ^ (value >> 31)).cast_unsigned();
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, u64::from(zigzag));
                Ok(bytes)
            }
            Type::Sint64 => {
                let value = Self::extract_integer_from_json::<i64>(json_value)?;
                let zigzag = ((value << 1) ^ (value >> 63)).cast_unsigned();
                let mut bytes = Vec::new();
                Self::encode_varint(&mut bytes, zigzag);
                Ok(bytes)
            }
            Type::Fixed32 => Ok(Self::extract_integer_from_json::<u32>(json_value)?
                .to_le_bytes()
                .to_vec()),
            Type::Fixed64 => Ok(Self::extract_integer_from_json::<u64>(json_value)?
                .to_le_bytes()
                .to_vec()),
            Type::Sfixed32 => Ok(Self::extract_integer_from_json::<i32>(json_value)?
                .to_le_bytes()
                .to_vec()),
            Type::Sfixed64 => Ok(Self::extract_integer_from_json::<i64>(json_value)?
                .to_le_bytes()
                .to_vec()),
            Type::String => {
                let text = match json_value {
                    simd_json::OwnedValue::String(s) => s.as_str(),
                    simd_json::OwnedValue::Static(_)
                    | simd_json::OwnedValue::Array(_)
                    | simd_json::OwnedValue::Object(_) => return Err(Error::InvalidJsonPayload),
                };
                let text_bytes = text.as_bytes();
                let mut result = Vec::new();

                Self::encode_varint(&mut result, text_bytes.len() as u64);
                result.extend_from_slice(text_bytes);
                Ok(result)
            }
            Type::Bytes | Type::Message => {
                let bytes = Self::extract_bytes_from_json(json_value)?;
                let mut result = Vec::new();
                Self::encode_varint(&mut result, bytes.len() as u64);
                result.extend_from_slice(&bytes);
                Ok(result)
            }
            Type::Double | Type::Float | Type::Group | Type::Enum => {
                error!("Unsupported field type: {:?}", field_desc.r#type());
                Err(Error::InvalidJsonPayload)
            }
        }
    }

    /// Text in a repeated numeric, bool or enum field is the base64 of a packed field, as
    /// the decoder gives it, and not a value that the field holds.
    ///
    /// A singular field is not checked, because text can hold its number. The decoder gives
    /// base64 there too, for a field that its writer declared as repeated, and base64 of
    /// digits only is read as that number.
    pub(crate) fn holds_packed_text(
        json_value: &simd_json::OwnedValue,
        field_desc: &prost_types::FieldDescriptorProto,
    ) -> bool {
        let length_delimited = matches!(
            field_desc.r#type(),
            Type::String | Type::Bytes | Type::Message | Type::Group
        );
        field_desc.label() == Label::Repeated
            && matches!(json_value, simd_json::OwnedValue::String(_))
            && !length_delimited
    }

    fn get_wire_type_for_field(field_desc: &prost_types::FieldDescriptorProto) -> u8 {
        match field_desc.r#type() {
            Type::Fixed64 | Type::Sfixed64 | Type::Double => 1,
            Type::String | Type::Bytes | Type::Message => 2,
            Type::Fixed32 | Type::Sfixed32 | Type::Float => 5,
            Type::Bool
            | Type::Int32
            | Type::Sint32
            | Type::Int64
            | Type::Sint64
            | Type::Uint32
            | Type::Uint64
            | Type::Group
            | Type::Enum => 0,
        }
    }

    pub(crate) fn encode_varint(buffer: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            buffer.push((value & 0x7F) as u8 | 0x80);
            value >>= 7;
        }
        buffer.push(value.to_le_bytes()[0]);
    }

    /// Reads an integer field from a JSON number, or from text that holds one.
    pub(crate) fn extract_integer_from_json<T>(
        json_value: &simd_json::OwnedValue,
    ) -> Result<T, Error>
    where
        T: TryFrom<i128> + FromStr,
    {
        let simd_json::OwnedValue::String(text) = json_value else {
            return Self::integer_from_json_number(json_value);
        };
        // The text is not in the message: it can be anything that a producer sent.
        text.parse().map_err(|_| {
            Error::Serialization(format!(
                "JSON text is not an integer that a protobuf integer ({}) can hold",
                type_name::<T>()
            ))
        })
    }

    /// Reads an integer field from a JSON number.
    ///
    /// A cast would wrap a number that `T` cannot hold and drop a fraction, and the message
    /// would be delivered with another number. Both are errors here. A float that holds an
    /// integer, such as `1.0` or `1e3`, is read as that integer.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the float has no fraction, so the cast keeps its value"
    )]
    pub(crate) fn integer_from_json_number<T>(
        json_value: &simd_json::OwnedValue,
    ) -> Result<T, Error>
    where
        T: TryFrom<i128>,
    {
        let integer = match json_value {
            simd_json::OwnedValue::Static(simd_json::StaticNode::I64(signed)) => {
                i128::from(*signed)
            }
            simd_json::OwnedValue::Static(simd_json::StaticNode::U64(unsigned)) => {
                i128::from(*unsigned)
            }
            // The cast stops at the ends of `i128`, which no protobuf integer reaches.
            simd_json::OwnedValue::Static(simd_json::StaticNode::F64(float))
                if float.fract() == 0.0 =>
            {
                *float as i128
            }
            simd_json::OwnedValue::Static(simd_json::StaticNode::F64(float)) => {
                return Err(Error::Serialization(format!(
                    "JSON number {float:?} has a fraction, which a protobuf integer ({}) cannot hold",
                    type_name::<T>()
                )));
            }
            simd_json::OwnedValue::Static(_)
            | simd_json::OwnedValue::String(_)
            | simd_json::OwnedValue::Array(_)
            | simd_json::OwnedValue::Object(_) => return Err(Error::InvalidJsonPayload),
        };
        T::try_from(integer).map_err(|_| {
            // `Display` writes every digit of a float, 301 of them for `1e300`.
            let number = if let simd_json::OwnedValue::Static(simd_json::StaticNode::F64(float)) =
                json_value
            {
                format!("{float:?}")
            } else {
                json_value.to_string()
            };
            Error::Serialization(format!(
                "JSON number {number} is out of range for a protobuf integer ({})",
                type_name::<T>()
            ))
        })
    }

    pub(crate) fn extract_bytes_from_json(
        json_value: &simd_json::OwnedValue,
    ) -> Result<Vec<u8>, Error> {
        let simd_json::OwnedValue::String(value) = json_value else {
            return Err(Error::InvalidJsonPayload);
        };
        general_purpose::STANDARD
            .decode(value)
            .map_err(|_| Error::InvalidJsonPayload)
    }

    fn encode_with_any_wrapper(&self, payload: Payload) -> Result<Vec<u8>, Error> {
        let (type_url, value_bytes) = match payload {
            Payload::Json(json_value) => {
                let json_string =
                    simd_json::to_string(&json_value).map_err(|_| Error::InvalidJsonPayload)?;
                (
                    format!(
                        "{}/google.protobuf.StringValue",
                        self.config.format_options.type_url_prefix
                    ),
                    json_string.encode_to_vec(),
                )
            }
            Payload::Text(text) => {
                let json_value = simd_json::json!({
                    "text": text,
                    "timestamp": IggyTimestamp::now().as_millis(),
                    "encoding": "utf-8"
                });
                let json_string =
                    simd_json::to_string(&json_value).map_err(|_| Error::InvalidJsonPayload)?;
                (
                    format!(
                        "{}/google.protobuf.StringValue",
                        self.config.format_options.type_url_prefix
                    ),
                    json_string.encode_to_vec(),
                )
            }
            Payload::Raw(data) | Payload::FlatBuffer(data) | Payload::Avro(data) => (
                format!(
                    "{}/google.protobuf.BytesValue",
                    self.config.format_options.type_url_prefix
                ),
                data.encode_to_vec(),
            ),
            Payload::Proto(text) => (
                format!(
                    "{}/google.protobuf.StringValue",
                    self.config.format_options.type_url_prefix
                ),
                text.encode_to_vec(),
            ),
        };

        let any = Any {
            type_url,
            value: value_bytes,
        };

        Ok(any.encode_to_vec())
    }

    /// Convert supported format pairs and return the input unchanged for other pairs.
    ///
    /// # Errors
    /// Returns an error if JSON serialization, JSON parsing or UTF-8 decoding fails.
    pub fn convert_format(
        &self,
        payload: Payload,
        target_format: Schema,
    ) -> Result<Payload, Error> {
        match (payload, target_format) {
            (Payload::Json(json), Schema::Text) => {
                let text =
                    simd_json::to_string_pretty(&json).map_err(|_| Error::InvalidJsonPayload)?;
                Ok(Payload::Text(text))
            }
            (Payload::Json(json), Schema::Raw) => {
                let bytes = simd_json::to_vec(&json).map_err(|_| Error::InvalidJsonPayload)?;
                Ok(Payload::Raw(bytes))
            }

            (Payload::Text(text) | Payload::Proto(text), Schema::Json) => {
                Payload::try_from_schema(Schema::Json, text.into_bytes())
            }
            (Payload::Text(text) | Payload::Proto(text), Schema::Raw) => {
                Ok(Payload::Raw(text.into_bytes()))
            }

            (Payload::Raw(data), Schema::Text) => {
                let text = String::from_utf8(data).map_err(|_| Error::InvalidTextPayload)?;
                Ok(Payload::Text(text))
            }
            (Payload::Raw(data), Schema::Json) => Payload::try_from_schema(Schema::Json, data),

            (Payload::Proto(text), Schema::Text) => Ok(Payload::Text(text)),
            (payload, _) => Ok(payload),
        }
    }
}

impl StreamEncoder for ProtoStreamEncoder {
    fn schema(&self) -> Schema {
        Schema::Proto
    }

    fn encode(&self, payload: Payload) -> Result<Vec<u8>, Error> {
        let transformed_payload = self.apply_field_transformations(payload);

        self.encode_with_schema(transformed_payload)
    }
}

impl Default for ProtoStreamEncoder {
    fn default() -> Self {
        Self::new()
    }
}

/// A message with one field of every protobuf integer kind and an enum field, and the JSON
/// numbers that the encoder and `proto_convert` have to agree on.
#[cfg(test)]
pub(crate) mod integer_cases {
    use prost::Message;
    use prost_types::field_descriptor_proto::Type;

    pub const MESSAGE_TYPE: &str = "Integers";

    const SIGNED_32: &[&str] = &["int32", "sint32", "sfixed32"];
    const SIGNED_64: &[&str] = &["int64", "sint64", "sfixed64"];
    const UNSIGNED_32: &[&str] = &["uint32", "fixed32"];
    const UNSIGNED_64: &[&str] = &["uint64", "fixed64"];

    /// The fields of one width and sign, a JSON number for them, and the integer it encodes
    /// to. `None` marks a number that those fields cannot hold.
    pub const NUMBERS: &[(&[&str], &str, Option<i128>)] = &[
        (SIGNED_32, "-2147483648", Some(-2_147_483_648)),
        (SIGNED_32, "2147483647", Some(2_147_483_647)),
        (SIGNED_32, "-0", Some(0)),
        (SIGNED_32, "1.0", Some(1)),
        (SIGNED_32, "1e3", Some(1_000)),
        (SIGNED_32, "-2147483648.0", Some(-2_147_483_648)),
        (SIGNED_32, "2147483648", None),
        (SIGNED_32, "-2147483649", None),
        (SIGNED_32, "4294967296", None),
        (SIGNED_32, "18446744073709551615", None),
        (SIGNED_32, "2147483648.0", None),
        (SIGNED_32, "1e10", None),
        // The parser rounds a number with a decimal point to a double before the check.
        (SIGNED_32, "0.99999999999999999999", Some(1)),
        (SIGNED_32, "1.5", None),
        (SIGNED_32, "-0.5", None),
        (
            SIGNED_64,
            "-9223372036854775808",
            Some(-9_223_372_036_854_775_808),
        ),
        (
            SIGNED_64,
            "9223372036854775807",
            Some(9_223_372_036_854_775_807),
        ),
        (SIGNED_64, "-0.0", Some(0)),
        (SIGNED_64, "1e18", Some(1_000_000_000_000_000_000)),
        (
            SIGNED_64,
            "-9223372036854775808.0",
            Some(-9_223_372_036_854_775_808),
        ),
        (SIGNED_64, "9223372036854775808", None),
        (SIGNED_64, "18446744073709551615", None),
        (SIGNED_64, "9223372036854775808.0", None),
        (
            SIGNED_64,
            "-9223372036854775809.0",
            Some(-9_223_372_036_854_775_808),
        ),
        (SIGNED_64, "1e19", None),
        (SIGNED_64, "1.5", None),
        (UNSIGNED_32, "0", Some(0)),
        (UNSIGNED_32, "4294967295", Some(4_294_967_295)),
        (UNSIGNED_32, "4294967295.0", Some(4_294_967_295)),
        (UNSIGNED_32, "-0", Some(0)),
        (UNSIGNED_32, "-1", None),
        (UNSIGNED_32, "4294967296", None),
        (UNSIGNED_32, "-1.0", None),
        (UNSIGNED_32, "1e10", None),
        (UNSIGNED_32, "1.5", None),
        (
            UNSIGNED_64,
            "18446744073709551615",
            Some(18_446_744_073_709_551_615),
        ),
        (UNSIGNED_64, "1e19", Some(10_000_000_000_000_000_000)),
        (UNSIGNED_64, "-0.0", Some(0)),
        (UNSIGNED_64, "-1", None),
        (UNSIGNED_64, "-9223372036854775808", None),
        (UNSIGNED_64, "18446744073709551616.0", None),
        (UNSIGNED_64, "1e20", None),
        (UNSIGNED_64, "1.5", None),
    ];

    /// A field, a number for it as JSON text, and the integer it encodes to. `None` marks text
    /// that the field cannot hold.
    pub const TEXT: &[(&str, &str, Option<i128>)] = &[
        ("int32", r#""-2147483648""#, Some(-2_147_483_648)),
        ("int32", r#""2147483648""#, None),
        ("sint32", r#""-1""#, Some(-1)),
        ("sfixed32", r#""2147483647""#, Some(2_147_483_647)),
        (
            "int64",
            r#""9223372036854775807""#,
            Some(9_223_372_036_854_775_807),
        ),
        ("int64", r#""9223372036854775808""#, None),
        (
            "sint64",
            r#""-9223372036854775808""#,
            Some(-9_223_372_036_854_775_808),
        ),
        ("sfixed64", r#""-5""#, Some(-5)),
        ("sfixed64", r#""1.5""#, None),
        ("uint32", r#""4294967295""#, Some(4_294_967_295)),
        ("uint32", r#""-1""#, None),
        ("fixed32", r#""7""#, Some(7)),
        (
            "uint64",
            r#""18446744073709551615""#,
            Some(18_446_744_073_709_551_615),
        ),
        ("uint64", r#""18446744073709551616""#, None),
        ("fixed64", r#""five""#, None),
    ];

    #[derive(Clone, PartialEq, Eq, Message)]
    pub struct Integers {
        #[prost(int32, tag = "1")]
        int32: i32,
        #[prost(sint32, tag = "2")]
        sint32: i32,
        #[prost(sfixed32, tag = "3")]
        sfixed32: i32,
        #[prost(int64, tag = "4")]
        int64: i64,
        #[prost(sint64, tag = "5")]
        sint64: i64,
        #[prost(sfixed64, tag = "6")]
        sfixed64: i64,
        #[prost(uint32, tag = "7")]
        uint32: u32,
        #[prost(fixed32, tag = "8")]
        fixed32: u32,
        #[prost(uint64, tag = "9")]
        uint64: u64,
        #[prost(fixed64, tag = "10")]
        fixed64: u64,
        /// The number of the enum field, which is an int32 on the wire.
        #[prost(int32, tag = "11")]
        kind: i32,
    }

    impl Integers {
        pub fn value_of(&self, field: &str) -> i128 {
            match field {
                "int32" => self.int32.into(),
                "sint32" => self.sint32.into(),
                "sfixed32" => self.sfixed32.into(),
                "int64" => self.int64.into(),
                "sint64" => self.sint64.into(),
                "sfixed64" => self.sfixed64.into(),
                "uint32" => self.uint32.into(),
                "fixed32" => self.fixed32.into(),
                "uint64" => self.uint64.into(),
                "fixed64" => self.fixed64.into(),
                "kind" => self.kind.into(),
                _ => panic!("{field} is not a field of Integers"),
            }
        }
    }

    pub fn descriptor_set() -> Vec<u8> {
        let mut file = protox_parse::parse(
            "integers.proto",
            r#"syntax = "proto3";
            enum Kind {
                KIND_UNSPECIFIED = 0;
            }
            message Integers {
                int32 int32 = 1;
                sint32 sint32 = 2;
                sfixed32 sfixed32 = 3;
                int64 int64 = 4;
                sint64 sint64 = 5;
                sfixed64 sfixed64 = 6;
                uint32 uint32 = 7;
                fixed32 fixed32 = 8;
                uint64 uint64 = 9;
                fixed64 fixed64 = 10;
                Kind kind = 11;
            }"#,
        )
        .expect("test schema must parse");
        // The parser does not resolve a named type, which a compiled schema marks as an enum.
        for field in &mut file.message_type[0].field {
            if field.name() == "kind" {
                field.set_type(Type::Enum);
            }
        }
        prost_types::FileDescriptorSet { file: vec![file] }.encode_to_vec()
    }

    /// An object with `number` in `field`, parsed as a message on the wire is.
    pub fn document(field: &str, number: &str) -> simd_json::OwnedValue {
        let mut json = format!(r#"{{"{field}":{number}}}"#).into_bytes();
        crate::json::to_owned_value(&mut json).expect("test JSON must parse")
    }
}

#[cfg(test)]
mod tests {
    use super::integer_cases::{self, Integers, NUMBERS, TEXT};
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;

    fn config_value_with_field_mappings(field_mappings: serde_json::Value) -> serde_json::Value {
        let mut config = serde_json::to_value(ProtoEncoderConfig::default())
            .expect("serialize default proto encoder config");
        config["field_mappings"] = field_mappings;
        config
    }

    fn duplicate_field_mappings() -> HashMap<String, String> {
        HashMap::from([
            ("id".to_string(), "shared".to_string()),
            ("legacy_id".to_string(), "shared".to_string()),
        ])
    }

    #[test]
    fn given_duplicate_json_names_when_deserializing_config_should_fail() {
        let config = config_value_with_field_mappings(serde_json::json!({
            "id": "shared",
            "legacy_id": "shared"
        }));

        let error = serde_json::from_value::<ProtoEncoderConfig>(config)
            .expect_err("duplicate JSON field names should be rejected");

        assert!(error.is_data());
    }

    #[test]
    fn given_unique_json_names_when_deserializing_config_should_preserve_mappings() {
        let expected = HashMap::from([
            ("id".to_string(), "user_id".to_string()),
            ("name".to_string(), "full_name".to_string()),
        ]);
        let config = config_value_with_field_mappings(
            serde_json::to_value(&expected).expect("serialize field mappings"),
        );

        let deserialized = serde_json::from_value::<ProtoEncoderConfig>(config)
            .expect("unique JSON field names should be accepted");

        assert_eq!(deserialized.field_mappings, Some(expected));
    }

    #[test]
    fn given_optional_field_mappings_when_deserializing_config_should_preserve_state() {
        let cases = [
            (None, None),
            (Some(serde_json::Value::Null), None),
            (Some(serde_json::json!({})), Some(HashMap::new())),
        ];

        for (field_mappings, expected) in cases {
            let mut config = serde_json::to_value(ProtoEncoderConfig::default())
                .expect("serialize default proto encoder config");
            if let Some(field_mappings) = field_mappings {
                config["field_mappings"] = field_mappings;
            } else {
                let _: Option<_> = config
                    .as_object_mut()
                    .expect("proto encoder config should serialize as an object")
                    .remove("field_mappings");
            }

            let deserialized = serde_json::from_value::<ProtoEncoderConfig>(config)
                .expect("optional field mappings should be accepted");

            assert_eq!(deserialized.field_mappings, expected);
        }
    }

    #[test]
    fn given_duplicate_json_names_when_trying_new_should_fail_with_both_protobuf_names() {
        let config = ProtoEncoderConfig {
            field_mappings: Some(duplicate_field_mappings()),
            ..ProtoEncoderConfig::default()
        };

        let result = ProtoStreamEncoder::try_new(config);

        let Err(Error::InvalidConfigValue(message)) = result else {
            panic!("duplicate JSON field names should return an invalid config value");
        };
        assert_eq!(
            message,
            "protobuf fields 'id' and 'legacy_id' both map to JSON field 'shared'"
        );
    }

    #[test]
    fn encode_should_succeed_given_json_payload_with_any_wrapper() {
        let encoder = ProtoStreamEncoder::default();

        let json_value = simd_json::json!({
            "user_id": 123,
            "name": "John Doe",
            "email": "john@example.com"
        });

        let result = encoder.encode(Payload::Json(json_value));

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();
        assert_ne!(encoded_bytes, [] as [u8; 0]);

        let decoded_any = Any::decode(encoded_bytes.as_slice());
        assert!(decoded_any.is_ok());

        let any = decoded_any.unwrap();
        assert!(any.type_url.contains("google.protobuf.StringValue"));
        let mut json_bytes = any
            .to_msg::<String>()
            .expect("unpack StringValue")
            .into_bytes();
        let decoded_json = crate::json::to_owned_value(&mut json_bytes).expect("decode JSON");
        assert_eq!(
            decoded_json,
            simd_json::json!({
                "user_id": 123,
                "name": "John Doe",
                "email": "john@example.com"
            })
        );
    }

    #[test]
    fn encode_should_succeed_given_text_payload_with_metadata() {
        let encoder = ProtoStreamEncoder::default();

        let text_payload = Payload::Text("Hello, World!".to_string());
        let result = encoder.encode(text_payload);

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();

        let decoded_any = Any::decode(encoded_bytes.as_slice()).unwrap();
        let json_string = decoded_any.to_msg::<String>().expect("unpack StringValue");
        let mut json_bytes = json_string.into_bytes();
        let json_value = crate::json::to_owned_value(&mut json_bytes).unwrap();

        if let simd_json::OwnedValue::Object(map) = json_value {
            assert!(map.contains_key("text"));
            assert!(map.contains_key("timestamp"));
            assert!(map.contains_key("encoding"));
        } else {
            panic!("Expected JSON object with metadata");
        }
    }

    #[test]
    fn encode_should_succeed_given_raw_payload_as_bytes() {
        let encoder = ProtoStreamEncoder::default();

        let raw_data = b"Binary data here".to_vec();
        let result = encoder.encode(Payload::Raw(raw_data.clone()));

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();

        let decoded_any = Any::decode(encoded_bytes.as_slice()).unwrap();
        assert!(decoded_any.type_url.contains("google.protobuf.BytesValue"));
        assert_eq!(
            decoded_any.to_msg::<Vec<u8>>().expect("unpack BytesValue"),
            raw_data
        );
    }

    #[test]
    fn encode_should_succeed_given_proto_string_payload() {
        let encoder = ProtoStreamEncoder::default();

        let proto_text = "syntax = \"proto3\"; message Test { string name = 1; }";
        let result = encoder.encode(Payload::Proto(proto_text.to_string()));

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();

        let decoded_any = Any::decode(encoded_bytes.as_slice()).unwrap();
        assert!(decoded_any.type_url.contains("google.protobuf.StringValue"));
        assert_eq!(
            decoded_any.to_msg::<String>().expect("unpack StringValue"),
            proto_text
        );
    }

    #[test]
    fn given_binary_payload_when_wrapped_should_unpack_bytes_value() {
        let encoder = ProtoStreamEncoder::default();
        for data in [Vec::new(), vec![0, 255, 128, 10]] {
            for payload in [
                Payload::Raw(data.clone()),
                Payload::FlatBuffer(data.clone()),
                Payload::Avro(data.clone()),
            ] {
                let bytes = encoder.encode(payload).expect("encode binary payload");
                let wrapped = Any::decode(bytes.as_slice()).expect("decode Any");
                assert_eq!(
                    wrapped.to_msg::<Vec<u8>>().expect("unpack BytesValue"),
                    data
                );
            }
        }
    }

    #[test]
    fn encode_should_use_raw_bytes_when_any_wrapper_disabled() {
        let config = ProtoEncoderConfig {
            use_any_wrapper: false,
            ..ProtoEncoderConfig::default()
        };
        let encoder = ProtoStreamEncoder::new_with_config(config);

        let json_value = simd_json::json!({"test": "data"});
        let result = encoder.encode(Payload::Json(json_value.clone()));

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();

        let expected_bytes = simd_json::to_vec(&json_value).unwrap();
        assert_eq!(encoded_bytes, expected_bytes);
    }

    #[test]
    fn encode_should_apply_field_mappings_when_configured() {
        let mut field_mappings = HashMap::new();
        let _: Option<_> = field_mappings.insert("user_id".to_string(), "id".to_string());
        let _: Option<_> = field_mappings.insert("full_name".to_string(), "name".to_string());

        let config = ProtoEncoderConfig {
            field_mappings: Some(field_mappings),
            use_any_wrapper: false,
            ..ProtoEncoderConfig::default()
        };
        let encoder = ProtoStreamEncoder::new_with_config(config);

        let json_value = simd_json::json!({
            "id": 123,
            "name": "John Doe",
            "email": "john@example.com"
        });

        let result = encoder.encode(Payload::Json(json_value));

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();

        let mut encoded_bytes_mut = encoded_bytes;
        let decoded_json = crate::json::to_owned_value(&mut encoded_bytes_mut).unwrap();

        if let simd_json::OwnedValue::Object(map) = decoded_json {
            assert_eq!(
                map.get("user_id").unwrap(),
                &simd_json::OwnedValue::from(123)
            );
            assert_eq!(
                map.get("full_name").unwrap(),
                &simd_json::OwnedValue::from("John Doe")
            );
            assert_eq!(
                map.get("email").unwrap(),
                &simd_json::OwnedValue::from("john@example.com")
            );
            assert!(!map.contains_key("id"));
            assert!(!map.contains_key("name"));
        } else {
            panic!("Expected JSON object");
        }
    }

    #[test]
    fn given_duplicate_json_names_when_updating_config_should_reject_change() {
        let original_field_mappings =
            HashMap::from([("original_proto".to_string(), "original_json".to_string())]);
        let mut encoder = ProtoStreamEncoder::new_with_config(ProtoEncoderConfig {
            field_mappings: Some(original_field_mappings.clone()),
            ..ProtoEncoderConfig::default()
        });
        let config = ProtoEncoderConfig {
            field_mappings: Some(duplicate_field_mappings()),
            ..ProtoEncoderConfig::default()
        };

        let result = encoder.update_config(config, false);

        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
        assert_eq!(encoder.config.field_mappings, Some(original_field_mappings));
    }

    #[test]
    fn encode_should_use_custom_type_url_prefix_when_configured() {
        let config = ProtoEncoderConfig {
            format_options: ProtoFormatOptions {
                type_url_prefix: "custom.domain.com".to_string(),
                ..ProtoFormatOptions::default()
            },
            ..ProtoEncoderConfig::default()
        };
        let encoder = ProtoStreamEncoder::new_with_config(config);

        let json_value = simd_json::json!({"test": "data"});
        let result = encoder.encode(Payload::Json(json_value));

        assert!(result.is_ok());
        let encoded_bytes = result.unwrap();

        let decoded_any = Any::decode(encoded_bytes.as_slice()).unwrap();
        assert!(decoded_any.type_url.starts_with("custom.domain.com/"));
    }

    #[test]
    fn load_schema_should_handle_missing_schema_path_gracefully() {
        let mut encoder = ProtoStreamEncoder::new_with_config(ProtoEncoderConfig {
            schema_path: None,
            message_type: None,
            ..ProtoEncoderConfig::default()
        });

        let result = encoder.load_schema();
        assert!(
            result.is_ok(),
            "Should handle missing schema path gracefully"
        );
    }

    #[test]
    fn given_missing_proto_file_when_trying_new_should_return_error() {
        let result = ProtoStreamEncoder::try_new(ProtoEncoderConfig {
            schema_path: Some(PathBuf::from("nonexistent.proto")),
            message_type: Some("com.example.Test".to_string()),
            ..ProtoEncoderConfig::default()
        });

        assert!(matches!(result, Err(Error::InitError(_))));
    }

    #[test]
    fn convert_format_should_transform_json_to_text() {
        let encoder = ProtoStreamEncoder::default();

        let json_value = simd_json::json!({
            "name": "John",
            "age": 30
        });

        let result = encoder.convert_format(Payload::Json(json_value), Schema::Text);

        assert!(result.is_ok());
        if let Ok(Payload::Text(text)) = result {
            assert!(text.contains("\"name\""));
            assert!(text.contains("\"John\""));
            assert!(text.contains("\"age\""));
            assert!(text.contains("30"));
        } else {
            panic!("Expected Text payload");
        }
    }

    #[test]
    fn convert_format_should_transform_text_to_json() {
        let encoder = ProtoStreamEncoder::default();

        let json_text = r#"{"name": "John", "age": 30}"#;

        let result = encoder.convert_format(Payload::Text(json_text.to_string()), Schema::Json);

        assert!(result.is_ok());
        if let Ok(Payload::Json(json_value)) = result {
            if let simd_json::OwnedValue::Object(map) = json_value {
                assert!(map.contains_key("name"));
                assert!(map.contains_key("age"));
            } else {
                panic!("Expected JSON object");
            }
        } else {
            panic!("Expected JSON payload");
        }
    }

    #[test]
    fn convert_format_should_transform_raw_to_text() {
        let encoder = ProtoStreamEncoder::default();

        let text_data = "Hello, World!";
        let raw_payload = Payload::Raw(text_data.as_bytes().to_vec());

        let result = encoder.convert_format(raw_payload, Schema::Text);

        assert!(result.is_ok());
        if let Ok(Payload::Text(text)) = result {
            assert_eq!(text, text_data);
        } else {
            panic!("Expected Text payload");
        }
    }

    #[test]
    fn convert_format_should_handle_proto_to_json_conversion() {
        let encoder = ProtoStreamEncoder::default();

        let proto_json = r#"{"message": "test", "id": 123}"#;
        let proto_payload = Payload::Proto(proto_json.to_string());

        let result = encoder.convert_format(proto_payload, Schema::Json);

        assert!(result.is_ok());
        if let Ok(Payload::Json(json_value)) = result {
            if let simd_json::OwnedValue::Object(map) = json_value {
                assert!(map.contains_key("message"));
                assert!(map.contains_key("id"));
            } else {
                panic!("Expected JSON object");
            }
        } else {
            panic!("Expected JSON payload");
        }
    }

    #[test]
    fn config_should_have_sensible_defaults() {
        let config = ProtoEncoderConfig::default();

        assert!(config.schema_path.is_none());
        assert!(config.message_type.is_none());
        assert!(config.use_any_wrapper);
        assert!(config.field_mappings.is_none());
        assert!(config.schema_registry_url.is_none());
        assert!(config.descriptor_set.is_none());
        assert_eq!(config.include_paths, vec![PathBuf::from(".")]);
        assert!(!config.preserve_unknown_fields);

        let format_opts = &config.format_options;
        assert!(format_opts.compact_encoding);
        assert!(format_opts.validate_message);
        assert_eq!(format_opts.type_url_prefix, "type.googleapis.com");
        assert!(!format_opts.deterministic_encoding);
    }

    #[test]
    fn encoder_should_be_creatable_with_custom_config() {
        let config = ProtoEncoderConfig {
            schema_path: Some(PathBuf::from("schemas/user.proto")),
            message_type: Some("com.example.User".to_string()),
            use_any_wrapper: false,
            field_mappings: Some(HashMap::from([
                ("user_id".to_string(), "id".to_string()),
                ("full_name".to_string(), "name".to_string()),
            ])),
            schema_registry_url: Some("http://schema-registry:8081".to_string()),
            descriptor_set: None,
            include_paths: vec![PathBuf::from("."), PathBuf::from("schemas/common")],
            preserve_unknown_fields: true,
            format_options: ProtoFormatOptions {
                compact_encoding: false,
                validate_message: false,
                type_url_prefix: "custom.example.com".to_string(),
                deterministic_encoding: true,
            },
        };

        let encoder = ProtoStreamEncoder::new_with_config(config.clone());

        assert_eq!(encoder.config.schema_path, config.schema_path);
        assert_eq!(encoder.config.message_type, config.message_type);
        assert_eq!(encoder.config.use_any_wrapper, config.use_any_wrapper);
        assert_eq!(encoder.config.field_mappings, config.field_mappings);
        assert_eq!(
            encoder.config.schema_registry_url,
            config.schema_registry_url
        );
        assert_eq!(encoder.config.descriptor_set, config.descriptor_set);
        assert_eq!(encoder.config.include_paths, config.include_paths);
        assert_eq!(
            encoder.config.preserve_unknown_fields,
            config.preserve_unknown_fields
        );
        assert_eq!(
            encoder.config.format_options.compact_encoding,
            config.format_options.compact_encoding
        );
        assert_eq!(
            encoder.config.format_options.type_url_prefix,
            config.format_options.type_url_prefix
        );
    }

    #[test]
    fn encoder_should_return_proto_schema() {
        let encoder = ProtoStreamEncoder::default();
        assert_eq!(encoder.schema(), Schema::Proto);
    }

    #[test]
    fn integration_should_encode_real_protobuf_message_with_schema() {
        let encoder = ProtoStreamEncoder::new_with_config(ProtoEncoderConfig {
            schema_path: Some(PathBuf::from("examples/user.proto")),
            message_type: Some("com.example.User".to_string()),
            use_any_wrapper: false,
            ..ProtoEncoderConfig::default()
        });

        let json_payload = Payload::Json(simd_json::json!({
            "id": 123,
            "name": "John Doe",
            "email": "john@example.com",
            "active": true
        }));

        let result = encoder.encode(json_payload);

        assert!(
            result.is_ok(),
            "Encoding should succeed with schema or fallback"
        );

        let encoded_bytes = result.unwrap();
        assert!(
            !encoded_bytes.is_empty(),
            "Encoded data should not be empty"
        );

        println!(
            "Successfully encoded {} bytes of protobuf data",
            encoded_bytes.len()
        );

        let data_str = String::from_utf8_lossy(&encoded_bytes);
        assert!(data_str.contains("John Doe"), "Should contain user name");
        assert!(
            data_str.contains("john@example.com"),
            "Should contain user email"
        );
    }

    #[test]
    fn integration_should_handle_schema_loading_gracefully() {
        let encoder = ProtoStreamEncoder::new_with_config(ProtoEncoderConfig {
            schema_path: Some(PathBuf::from("nonexistent/schema.proto")),
            message_type: Some("com.example.NonExistent".to_string()),
            use_any_wrapper: true,
            ..ProtoEncoderConfig::default()
        });

        let json_payload = Payload::Json(simd_json::json!({
            "test": "data"
        }));

        let result = encoder.encode(json_payload);
        assert!(
            result.is_ok(),
            "Should fallback gracefully when schema loading fails"
        );
    }

    fn encode_integer(
        encoder: &ProtoStreamEncoder,
        field: &str,
        number: &str,
    ) -> Result<i128, Error> {
        let bytes = encoder.encode(Payload::Json(integer_cases::document(field, number)))?;
        let message = Integers::decode(bytes.as_slice()).expect("the encoder must write protobuf");
        Ok(message.value_of(field))
    }

    fn integers_encoder() -> ProtoStreamEncoder {
        ProtoStreamEncoder::try_new(ProtoEncoderConfig {
            descriptor_set: Some(integer_cases::descriptor_set()),
            message_type: Some(integer_cases::MESSAGE_TYPE.to_string()),
            ..ProtoEncoderConfig::default()
        })
        .expect("the descriptor set must load")
    }

    #[test]
    fn given_number_that_an_integer_field_holds_should_encode_it() {
        let encoder = integers_encoder();
        for (fields, number, expected) in NUMBERS {
            let Some(expected) = expected else { continue };
            for field in *fields {
                assert_eq!(
                    encode_integer(&encoder, field, number),
                    Ok(*expected),
                    "{field}: {number}"
                );
            }
        }
    }

    #[test]
    fn given_number_that_an_integer_field_cannot_hold_should_return_error() {
        let encoder = integers_encoder();
        for (fields, number, _) in NUMBERS.iter().filter(|(_, _, held)| held.is_none()) {
            for field in *fields {
                let result = encode_integer(&encoder, field, number);
                assert!(
                    matches!(result, Err(Error::Serialization(_))),
                    "{field}: {number}: {result:?}"
                );
            }
        }
    }

    // Text is parsed as the field's own type, which checks the range.
    #[test]
    fn given_number_as_text_for_an_integer_field_should_encode_it_only_in_range() {
        let encoder = integers_encoder();
        for (field, text, expected) in TEXT {
            let result = encode_integer(&encoder, field, text);
            match expected {
                Some(expected) => assert_eq!(result, Ok(*expected), "{field}: {text}"),
                None => assert!(
                    matches!(result, Err(Error::Serialization(_))),
                    "{field}: {text}: {result:?}"
                ),
            }
        }
    }

    #[test]
    fn given_number_that_an_integer_field_cannot_hold_should_name_the_number_and_the_type() {
        let encoder = integers_encoder();
        for (field, value, message) in [
            (
                "int32",
                "4294967296",
                "Field int32: JSON number 4294967296 is out of range for a protobuf integer (i32)",
            ),
            (
                "uint64",
                "-1",
                "Field uint64: JSON number -1 is out of range for a protobuf integer (u64)",
            ),
            (
                "sint64",
                "1.5",
                "Field sint64: JSON number 1.5 has a fraction, which a protobuf integer (i64) cannot hold",
            ),
            (
                "sint64",
                "1e-300",
                "Field sint64: JSON number 1e-300 has a fraction, which a protobuf integer (i64) cannot hold",
            ),
            (
                "int64",
                "1e300",
                "Field int64: JSON number 1e300 is out of range for a protobuf integer (i64)",
            ),
            (
                "fixed32",
                r#""4294967296""#,
                "Field fixed32: JSON text is not an integer that a protobuf integer (u32) can hold",
            ),
        ] {
            assert_eq!(
                encode_integer(&encoder, field, value),
                Err(Error::Serialization(message.to_owned())),
                "{field}: {value}"
            );
        }
    }

    #[test]
    fn given_packed_text_in_a_repeated_field_should_return_error() {
        let file = protox_parse::parse(
            "packed.proto",
            r#"syntax = "proto3";
            message Packed {
                repeated uint32 unsigned = 1;
                repeated bool flags = 2;
                repeated string names = 3;
            }"#,
        )
        .expect("test schema must parse");
        let encoder = ProtoStreamEncoder::try_new(ProtoEncoderConfig {
            descriptor_set: Some(
                prost_types::FileDescriptorSet { file: vec![file] }.encode_to_vec(),
            ),
            message_type: Some("Packed".to_string()),
            ..ProtoEncoderConfig::default()
        })
        .expect("the descriptor set must load");
        let encode = |document: simd_json::OwnedValue| encoder.encode(Payload::Json(document));

        // The SDK's decoder gives the packed bytes `d7 6d 38` as the base64 text `1204`.
        for (document, reason) in [
            (
                simd_json::json!({"unsigned": "1204"}),
                "Field unsigned: text in a repeated field of type Uint32",
            ),
            (
                simd_json::json!({"flags": "AQ=="}),
                "Field flags: text in a repeated field of type Bool",
            ),
        ] {
            assert_eq!(
                encode(document),
                Err(Error::Serialization(reason.to_owned()))
            );
        }
        let mut names = Vec::new();
        prost::encoding::string::encode(3, &"ada".to_owned(), &mut names);
        assert_eq!(encode(simd_json::json!({"names": "ada"})), Ok(names));
    }

    #[test]
    fn given_value_that_is_not_a_number_for_an_integer_field_should_return_error() {
        let encoder = integers_encoder();
        for value in ["true", "null", "[1]", r#"{"value":1}"#] {
            assert_eq!(
                encode_integer(&encoder, "int32", value),
                Err(Error::InvalidJsonPayload),
                "{value}"
            );
        }
    }
}
