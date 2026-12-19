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

use iggy_connector_sdk::{Error, Payload};
use std::borrow::Cow;

/// The JSON text that the INSERT statement binds for one message. Cassandra parses it and
/// converts each field to its column type, so the sink checks only that the text is UTF-8.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the write path is not wired into the sink yet")
)]
pub fn json_text(payload: &Payload) -> Result<Cow<'_, str>, Error> {
    match payload {
        Payload::Json(value) => simd_json::to_string(value)
            .map(Cow::Owned)
            .map_err(|_| Error::InvalidJsonPayload),
        // Proto text skips `json_document()`, which would round long decimals.
        Payload::Text(text) | Payload::Proto(text) => Ok(Cow::Borrowed(text)),
        Payload::Raw(bytes) => std::str::from_utf8(bytes)
            .map(Cow::Borrowed)
            .map_err(|_| Error::InvalidTextPayload),
        Payload::Avro(_) | Payload::FlatBuffer(_) => Err(Error::InvalidPayloadType),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_connector_sdk::json::to_owned_value;
    use simd_json::json;

    #[test]
    fn given_json_payload_when_converting_should_return_object_text() {
        let payload = Payload::Json(json!({"device": "d1", "temp": 21.5}));

        let text = json_text(&payload).unwrap();

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed, serde_json::json!({"device": "d1", "temp": 21.5}));
    }

    #[test]
    fn given_json_integers_at_the_64_bit_limits_when_converting_should_keep_every_digit() {
        let mut input = br#"{"min":-9223372036854775808,"max":18446744073709551615}"#.to_vec();
        let payload = Payload::Json(to_owned_value(&mut input).unwrap());

        let text = json_text(&payload).unwrap();

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({"min": i64::MIN, "max": u64::MAX})
        );
    }

    #[test]
    fn given_json_decimal_beyond_double_precision_when_converting_should_round_it() {
        let mut input = br#"{"price":0.123456789012345678901}"#.to_vec();
        let payload = Payload::Json(to_owned_value(&mut input).unwrap());

        let text = json_text(&payload).unwrap();

        assert_eq!(text, r#"{"price":0.12345678901234568}"#);
    }

    #[test]
    fn given_text_payload_when_converting_should_borrow_text() {
        let payload = Payload::Text(r#"{"a":1}"#.to_owned());

        let text = json_text(&payload).unwrap();

        assert!(matches!(text, Cow::Borrowed(r#"{"a":1}"#)), "{text:?}");
    }

    #[test]
    fn given_proto_payload_when_converting_should_borrow_text() {
        let payload = Payload::Proto(r#"{"price":0.123456789012345678901}"#.to_owned());

        let text = json_text(&payload).unwrap();

        assert!(
            matches!(text, Cow::Borrowed(r#"{"price":0.123456789012345678901}"#)),
            "{text:?}"
        );
    }

    #[test]
    fn given_raw_utf8_when_converting_should_borrow_text() {
        let payload = Payload::Raw(br#"{"a":1}"#.to_vec());

        let text = json_text(&payload).unwrap();

        assert!(matches!(text, Cow::Borrowed(r#"{"a":1}"#)), "{text:?}");
    }

    #[test]
    fn given_raw_invalid_utf8_when_converting_should_fail_permanently() {
        let payload = Payload::Raw(vec![0xff, 0xfe]);

        let error = json_text(&payload).unwrap_err();

        assert_eq!(error, Error::InvalidTextPayload);
        assert!(error.is_permanent());
    }

    #[test]
    fn given_avro_or_flatbuffer_when_converting_should_fail_with_invalid_payload_type() {
        let payloads = [Payload::Avro(vec![1]), Payload::FlatBuffer(vec![1])];

        for payload in payloads {
            let error = json_text(&payload).unwrap_err();

            assert_eq!(error, Error::InvalidPayloadType);
        }
    }
}
