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

use iggy_connector_sdk::{ConsumedMessage, Error, Payload};
use scylla::client::session::Session;
use scylla::errors::{DbError, ExecutionError, RequestAttemptError};
use scylla::statement::prepared::PreparedStatement;
use std::borrow::Cow;

/// A session to the cluster and the INSERT statement prepared on it.
#[derive(Debug)]
pub struct Writer {
    session: Session,
    insert: PreparedStatement,
}

impl Writer {
    pub const fn new(session: Session, insert: PreparedStatement) -> Self {
        Self { session, insert }
    }

    /// Writes the message as one row. The message's broker timestamp is the write timestamp,
    /// so Cassandra keeps the newest message for a key, whatever the order of arrival.
    pub async fn write(&self, message: &ConsumedMessage) -> Result<(), Error> {
        let text = json_text(&message.payload)?;
        let timestamp = i64::try_from(message.timestamp).map_err(|_| {
            Error::InvalidRecordValue(format!(
                "timestamp {} does not fit a CQL bigint",
                message.timestamp
            ))
        })?;
        self.session
            .execute_unpaged(&self.insert, (text.as_ref(), timestamp))
            .await
            .map(|_| ())
            .map_err(|error| store_error(&error))
    }
}

/// The JSON text that the INSERT statement binds for one message. Cassandra parses it and
/// converts each field to its column type, so the sink checks only that the text is UTF-8.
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

/// Whether a later attempt of the same write can succeed.
#[expect(
    clippy::match_same_arms,
    reason = "the `_` arm only catches variants added later"
)]
pub const fn is_transient(error: &ExecutionError) -> bool {
    match error {
        ExecutionError::ConnectionPoolError(_) | ExecutionError::RequestTimeout(_) => true,
        ExecutionError::LastAttemptError(attempt) => is_transient_attempt(attempt),
        ExecutionError::BadQuery(_)
        | ExecutionError::EmptyPlan
        // Steps that a prepared INSERT does not take.
        | ExecutionError::PrepareError(_)
        | ExecutionError::UseKeyspaceError(_)
        | ExecutionError::SchemaAgreementError(_)
        | ExecutionError::MetadataError(_) => false,
        _ => false,
    }
}

/// The SDK error for a failed write. With at-least-once delivery, its class decides whether
/// the runtime delivers the messages again or stops the sink.
pub fn store_error(error: &ExecutionError) -> Error {
    if is_transient(error) {
        Error::CannotStoreData(format!("Cassandra write failed: {error}"))
    } else {
        Error::InvalidRecordValue(format!("Cassandra rejected the write: {error}"))
    }
}

#[expect(
    clippy::match_same_arms,
    reason = "the `_` arm only catches variants added later"
)]
const fn is_transient_attempt(error: &RequestAttemptError) -> bool {
    match error {
        RequestAttemptError::BrokenConnectionError(_)
        | RequestAttemptError::UnableToAllocStreamId => true,
        RequestAttemptError::DbError(db_error, _) => is_transient_db_error(db_error),
        RequestAttemptError::SerializationError(_)
        | RequestAttemptError::CqlRequestSerialization(_)
        | RequestAttemptError::BodyExtensionsParseError(_)
        | RequestAttemptError::CqlResultParseError(_)
        | RequestAttemptError::CqlErrorParseError(_)
        | RequestAttemptError::UnexpectedResponse(_)
        | RequestAttemptError::RepreparedIdChanged { .. }
        | RequestAttemptError::RepreparedIdMissingInBatch
        | RequestAttemptError::NonfinishedPagingState => false,
        _ => false,
    }
}

/// The same classes as the driver's `DbError::can_speculative_retry`, except `ServerError`.
#[expect(
    clippy::match_same_arms,
    reason = "the `_` arm only catches variants added later"
)]
const fn is_transient_db_error(error: &DbError) -> bool {
    match error {
        DbError::Unavailable { .. }
        | DbError::Overloaded
        | DbError::IsBootstrapping
        | DbError::ReadTimeout { .. }
        | DbError::WriteTimeout { .. }
        | DbError::ReadFailure { .. }
        | DbError::WriteFailure { .. }
        | DbError::Unprepared { .. }
        | DbError::RateLimitReached { .. } => true,
        // Besides internal failures, ScyllaDB reports wrong values and invalid JSON as
        // `ServerError`, which a retry would repeat.
        DbError::ServerError
        | DbError::SyntaxError
        | DbError::Invalid
        | DbError::AlreadyExists { .. }
        | DbError::FunctionFailure { .. }
        | DbError::AuthenticationError
        | DbError::Unauthorized
        | DbError::ConfigError
        | DbError::TruncateError
        | DbError::ProtocolError
        | DbError::Other(_) => false,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_connector_sdk::json::to_owned_value;
    use scylla::errors::{
        BrokenConnectionErrorKind, ConnectionPoolError, OperationType, WriteType,
    };
    use scylla::statement::Consistency;
    use simd_json::json;
    use std::net::Ipv4Addr;
    use std::time::Duration;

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

    #[test]
    fn given_cluster_state_db_errors_when_classifying_should_be_transient() {
        let errors = [
            DbError::Unavailable {
                consistency: Consistency::LocalQuorum,
                required: 2,
                alive: 1,
            },
            DbError::Overloaded,
            DbError::IsBootstrapping,
            DbError::WriteTimeout {
                consistency: Consistency::LocalQuorum,
                received: 1,
                required: 2,
                write_type: WriteType::Simple,
            },
            DbError::WriteFailure {
                consistency: Consistency::LocalQuorum,
                received: 1,
                required: 2,
                numfailures: 1,
                write_type: WriteType::Simple,
            },
            DbError::RateLimitReached {
                op_type: OperationType::Write,
                rejected_by_coordinator: true,
            },
        ]
        .map(db_error);

        for error in errors {
            let transient = is_transient(&error);

            assert!(transient, "{error}");
        }
    }

    #[test]
    fn given_connection_or_timeout_errors_when_classifying_should_be_transient() {
        let errors = [
            ExecutionError::ConnectionPoolError(ConnectionPoolError::Initializing),
            ExecutionError::RequestTimeout(Duration::from_secs(30)),
            ExecutionError::LastAttemptError(RequestAttemptError::BrokenConnectionError(
                BrokenConnectionErrorKind::KeepaliveTimeout(Ipv4Addr::LOCALHOST.into()).into(),
            )),
            ExecutionError::LastAttemptError(RequestAttemptError::UnableToAllocStreamId),
        ];

        for error in errors {
            let transient = is_transient(&error);

            assert!(transient, "{error}");
        }
    }

    #[test]
    fn given_read_or_unprepared_db_errors_when_classifying_should_be_transient() {
        let errors = [
            DbError::ReadTimeout {
                consistency: Consistency::LocalQuorum,
                received: 1,
                required: 2,
                data_present: false,
            },
            DbError::ReadFailure {
                consistency: Consistency::LocalQuorum,
                received: 1,
                required: 2,
                numfailures: 1,
                data_present: false,
            },
            DbError::Unprepared {
                statement_id: b"id".as_slice().into(),
            },
        ]
        .map(db_error);

        for error in errors {
            let transient = is_transient(&error);

            assert!(transient, "{error}");
        }
    }

    #[test]
    fn given_rejected_or_unroutable_requests_when_classifying_should_be_permanent() {
        let errors = [
            db_error(DbError::Invalid),
            db_error(DbError::ServerError),
            db_error(DbError::SyntaxError),
            db_error(DbError::Unauthorized),
            db_error(DbError::AuthenticationError),
            db_error(DbError::ConfigError),
            db_error(DbError::Other(0x1234)),
            ExecutionError::EmptyPlan,
        ];

        for error in errors {
            let transient = is_transient(&error);

            assert!(!transient, "{error}");
        }
    }

    #[test]
    fn given_transient_error_when_mapping_should_return_cannot_store_data() {
        let error = db_error(DbError::Overloaded);

        let mapped = store_error(&error);

        assert!(matches!(mapped, Error::CannotStoreData(_)), "{mapped:?}");
        assert!(!mapped.is_permanent());
    }

    #[test]
    fn given_permanent_error_when_mapping_should_return_invalid_record_value() {
        let error = db_error(DbError::ServerError);

        let mapped = store_error(&error);

        assert!(matches!(mapped, Error::InvalidRecordValue(_)), "{mapped:?}");
        assert!(mapped.is_permanent());
    }

    fn db_error(error: DbError) -> ExecutionError {
        ExecutionError::LastAttemptError(RequestAttemptError::DbError(error, String::new()))
    }
}
