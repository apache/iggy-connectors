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

use crate::error::RuntimeError;
use axum::{Json, extract::rejection::PathRejection, http::StatusCode, response::IntoResponse};
use serde::Serialize;
use thiserror::Error;
use tracing::error;

#[derive(Debug, Error)]
pub enum ApiError {
    #[error(transparent)]
    Error(#[from] RuntimeError),
    #[error(transparent)]
    JsonError(#[from] serde_json::Error),
    #[error(transparent)]
    PathRejection(#[from] PathRejection),
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub code: String,
    pub reason: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        match self {
            Self::Error(error) => {
                error!("There was an error: {error}");
                let status_code = match error {
                    RuntimeError::MissingIggyCredentials
                    | RuntimeError::InvalidConfiguration(_)
                    | RuntimeError::InvalidConnectorKey(_)
                    | RuntimeError::UnsupportedPollInterval(_)
                    | RuntimeError::CannotConvertConfiguration => StatusCode::BAD_REQUEST,
                    RuntimeError::SinkNotFound(_)
                    | RuntimeError::SourceNotFound(_)
                    | RuntimeError::SinkConfigNotFound(..)
                    | RuntimeError::SourceConfigNotFound(..) => StatusCode::NOT_FOUND,
                    RuntimeError::ShuttingDown => StatusCode::SERVICE_UNAVAILABLE,
                    RuntimeError::PluginNotLoaded(_) | RuntimeError::RestartInProgress(_) => {
                        StatusCode::CONFLICT
                    }
                    RuntimeError::AtLeastOnceUnsupported(..)
                    | RuntimeError::DeliveryStopped { .. }
                    | RuntimeError::SinkConsumerShutdownFailed { .. }
                    | RuntimeError::SinkStopFailed { .. }
                    | RuntimeError::ConnectorStartFailed { .. }
                    | RuntimeError::TaskFailed(_)
                    | RuntimeError::PluginInterfaceMismatch { .. }
                    | RuntimeError::FailedToSerializeTopicMetadata
                    | RuntimeError::FailedToSerializeMessagesMetadata
                    | RuntimeError::FailedToSerializeRawMessages
                    | RuntimeError::ConnectorSdkError(_)
                    | RuntimeError::StateLoadFailed { .. }
                    | RuntimeError::IggyError(_)
                    | RuntimeError::MissingTlsCertificateFile
                    | RuntimeError::HttpListener { .. }
                    | RuntimeError::HttpTls { .. }
                    | RuntimeError::IoError(_)
                    | RuntimeError::ListConfigEnvVars(_)
                    | RuntimeError::RuntimeCreation(_)
                    | RuntimeError::HttpRequestFailed(_)
                    | RuntimeError::TokenFileNotFound(_)
                    | RuntimeError::TokenFileReadError(..)
                    | RuntimeError::TokenFileEmpty(_) => StatusCode::INTERNAL_SERVER_ERROR,
                };
                (
                    status_code,
                    Json(ErrorResponse {
                        code: error.as_code().to_owned(),
                        reason: error.to_string(),
                    }),
                )
            }
            Self::JsonError(error) => {
                error!("There was a JSON error: {error}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorResponse {
                        code: "json_error".to_owned(),
                        reason: error.to_string(),
                    }),
                )
            }
            Self::PathRejection(rejection) => {
                error!("There was a path error: {rejection}");
                (
                    rejection.status(),
                    Json(ErrorResponse {
                        code: "invalid_path".to_owned(),
                        reason: rejection.body_text(),
                    }),
                )
            }
        }
        .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use iggy::prelude::IggyError;

    async fn response_parts(error: RuntimeError) -> (StatusCode, serde_json::Value) {
        let response = ApiError::from(error).into_response();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("error response body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("error JSON body");
        (status, json)
    }

    #[tokio::test]
    async fn given_post_stop_start_failure_when_mapped_should_differ_from_pre_stop_invalid_configuration()
     {
        let (pre_stop_status, pre_stop_body) =
            response_parts(RuntimeError::InvalidConfiguration("bad stream".to_owned())).await;
        let (post_stop_status, post_stop_body) =
            response_parts(RuntimeError::ConnectorStartFailed {
                key: "es".to_owned(),
                reason: "Plugin initialization failed (ID: 2)".to_owned(),
            })
            .await;

        assert_eq!(pre_stop_status, StatusCode::BAD_REQUEST);
        assert_eq!(pre_stop_body["code"], "invalid_configuration");
        assert_eq!(post_stop_status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(post_stop_body["code"], "connector_start_failed");
        assert!(
            post_stop_body["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("es")),
            "post-stop failure should name the stopped connector: {post_stop_body}"
        );
    }

    #[tokio::test]
    async fn given_sink_stop_failure_when_mapped_should_use_specific_code_and_name_the_sink() {
        let (status, body) = response_parts(RuntimeError::SinkConsumerShutdownFailed {
            key: "orders_sink".to_owned(),
            stream: "orders".to_owned(),
            topic: "created".to_owned(),
            error: Box::new(IggyError::Disconnected),
        })
        .await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body["code"], "sink_stop_failed");
        assert!(
            body["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("orders_sink")),
            "stop failure should name the stopped sink: {body}"
        );
    }
}
