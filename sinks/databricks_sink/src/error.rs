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

//! Failure classification for Zerobus calls.
//!
//! The SDK already made up to `max_retries` attempts. A rejected access token
//! gets one of them with a fresh token, if one is left. A failure that reaches
//! the sink is therefore either still transient, and the runtime may hand the
//! messages over again, or permanent, and an at-least-once delivery stops.

use databricks_zerobus_ingest_sdk::{GrpcCode, ZerobusError};
use iggy_connector_sdk::Error;

/// An `InsertRecords` call that did not make its rows durable. Exists so the
/// SDK error can convert into the connector error, which the orphan rule
/// forbids for the two foreign types directly.
#[derive(Debug)]
pub struct IngestFailure(pub ZerobusError);

impl From<IngestFailure> for Error {
    fn from(IngestFailure(failure): IngestFailure) -> Self {
        let message = failure.to_string();
        if failure.is_retryable() {
            Self::CannotStoreData(message)
        } else if matches!(&failure, ZerobusError::UnaryIngestError(status) if status.code() == GrpcCode::InvalidArgument)
        {
            // The server refused the rows themselves, typically a field the
            // table does not have or a value of the wrong type.
            Self::SchemaMismatch(message)
        } else {
            Self::PermanentHttpError(message)
        }
    }
}

#[cfg(test)]
mod tests {
    use databricks_zerobus_ingest_sdk::GrpcStatus;

    use super::*;

    fn unary(code: GrpcCode) -> IngestFailure {
        IngestFailure(ZerobusError::UnaryIngestError(GrpcStatus::new(
            code, "boom",
        )))
    }

    #[test]
    fn given_transient_failures_should_map_to_a_transient_error() {
        for failure in [
            unary(GrpcCode::Unavailable),
            unary(GrpcCode::DeadlineExceeded),
            unary(GrpcCode::ResourceExhausted),
            unary(GrpcCode::Internal),
            IngestFailure(ZerobusError::TokenFetchError("token service down".into())),
            IngestFailure(ZerobusError::ChannelCreationError("tls reload".into())),
        ] {
            let error = Error::from(failure);
            assert!(matches!(error, Error::CannotStoreData(_)), "{error}");
            assert!(!error.is_permanent());
        }
    }

    #[test]
    fn given_rows_the_table_rejects_should_map_to_a_schema_mismatch() {
        let error = Error::from(unary(GrpcCode::InvalidArgument));
        assert!(matches!(error, Error::SchemaMismatch(_)), "{error}");
        assert!(error.is_permanent());
    }

    #[test]
    fn given_permission_and_table_failures_should_map_to_a_permanent_error() {
        for failure in [
            unary(GrpcCode::PermissionDenied),
            unary(GrpcCode::Unauthenticated),
            unary(GrpcCode::NotFound),
            IngestFailure(ZerobusError::InvalidTableName("bad".into())),
            IngestFailure(ZerobusError::InvalidUCTokenError("bad secret".into())),
            IngestFailure(ZerobusError::InvalidArgument("payload too large".into())),
        ] {
            let error = Error::from(failure);
            assert!(matches!(error, Error::PermanentHttpError(_)), "{error}");
            assert!(error.is_permanent());
        }
    }

    #[test]
    fn given_a_rejected_call_should_name_insert_records_once() {
        let error = Error::from(unary(GrpcCode::InvalidArgument)).to_string();

        assert_eq!(error.matches("InsertRecords failed").count(), 1, "{error}");
    }
}
