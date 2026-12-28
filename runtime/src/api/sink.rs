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

use super::{
    config::map_connector_config,
    error::ApiError,
    key::KeyPath,
    models::{SinkDetailsResponse, SinkInfoResponse, TransformResponse},
};
use crate::api::models::SinkConfigResponse;
use crate::configs::connectors::{ConfigFormat, CreateSinkConfig};
use crate::manager::run_detached;
use crate::sink::{StreamDecoders, check_sink_settings};
use crate::{context::RuntimeContext, error::RuntimeError};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use serde::Deserialize;
use std::sync::Arc;

pub fn router(state: Arc<RuntimeContext>) -> Router {
    Router::new()
        .route("/sinks", get(get_sinks))
        .route("/sinks/{key}", get(get_sink))
        .route("/sinks/{key}/transforms", get(get_sink_transforms))
        .route(
            "/sinks/{key}/configs",
            get(get_sink_configs)
                .post(create_sink_config)
                .delete(delete_sink_config),
        )
        .route("/sinks/{key}/configs/{version}", get(get_sink_config))
        .route("/sinks/{key}/configs/plugin", get(get_sink_plugin_config))
        .route(
            "/sinks/{key}/configs/active",
            get(get_sink_active_config).put(update_sink_active_config),
        )
        .route("/sinks/{key}/restart", post(restart_sink))
        .with_state(state)
}

async fn get_sinks(
    State(context): State<Arc<RuntimeContext>>,
) -> Result<Json<Vec<SinkInfoResponse>>, ApiError> {
    let sinks = context
        .sinks
        .get_all()
        .await
        .into_iter()
        .map(std::convert::Into::into)
        .collect::<Vec<_>>();
    Ok(Json(sinks))
}

async fn get_sink(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<SinkDetailsResponse>, ApiError> {
    let Some(sink) = context.sinks.get(&key) else {
        return Err(ApiError::Error(RuntimeError::SinkNotFound(key.into())));
    };
    let sink = sink.lock().await;
    Ok(Json(SinkDetailsResponse {
        info: sink.info.clone().into(),
        streams: sink.config.streams.clone(),
    }))
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the guard through the complete state transition and its reporting"
)]
async fn get_sink_plugin_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Query(query): Query<GetSinkConfig>,
) -> Result<impl IntoResponse, ApiError> {
    let Some(sink) = context.sinks.get(&key) else {
        return Err(ApiError::Error(RuntimeError::SinkNotFound(key.into())));
    };
    let sink = sink.lock().await;
    let Some(config) = sink.config.plugin_config.as_ref() else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let format = query
        .format
        .unwrap_or_else(|| sink.info.plugin_config_format.unwrap_or_default());
    let (content_type, config) = map_connector_config(config, format)?;
    let mut headers = HeaderMap::new();
    let _: Option<_> = headers.insert(header::CONTENT_TYPE, content_type);
    Ok((headers, config).into_response())
}

#[derive(Debug, Deserialize)]
struct GetSinkConfig {
    format: Option<ConfigFormat>,
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the guard through the complete state transition and its reporting"
)]
async fn get_sink_transforms(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<Vec<TransformResponse>>, ApiError> {
    let Some(sink) = context.sinks.get(&key) else {
        return Err(ApiError::Error(RuntimeError::SinkNotFound(key.into())));
    };
    let sink = sink.lock().await;
    let Some(transforms) = sink.config.transforms.as_ref() else {
        return Ok(Json(vec![]));
    };

    Ok(Json(
        transforms
            .transforms
            .iter()
            .map(|(r#type, config)| TransformResponse {
                r#type: *r#type,
                config: config.clone(),
            })
            .collect(),
    ))
}

async fn get_sink_configs(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<Vec<SinkConfigResponse>>, ApiError> {
    let active_config = context
        .sinks
        .get_config(&key)
        .await
        .ok_or_else(|| ApiError::Error(RuntimeError::SinkNotFound(key.to_string())))?;
    let configs = context.config_provider.get_sink_configs(&key).await?;
    let configs = configs
        .into_iter()
        .map(|config| {
            let active = config.version == active_config.version;
            SinkConfigResponse { config, active }
        })
        .collect();
    Ok(Json(configs))
}

async fn create_sink_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Json(config): Json<CreateSinkConfig>,
) -> Result<Json<SinkConfigResponse>, ApiError> {
    // A disabled configuration does not start, so it is checked once it enables the sink.
    if config.enabled {
        let _: StreamDecoders = check_sink_settings(
            &key,
            &config.streams,
            config.transforms.as_ref(),
            &config.delivery,
        )
        .await?;
    }
    let created_config = context
        .config_provider
        .create_sink_config(&key, config)
        .await?;

    Ok(Json(SinkConfigResponse {
        config: created_config,
        active: false,
    }))
}

#[derive(Debug, Deserialize)]
struct ConfigVersion {
    version: u64,
}

async fn get_sink_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Path(ConfigVersion { version }): Path<ConfigVersion>,
) -> Result<Json<SinkConfigResponse>, ApiError> {
    let active_config = context
        .sinks
        .get_config(&key)
        .await
        .ok_or_else(|| ApiError::Error(RuntimeError::SinkNotFound(key.to_string())))?;

    let config = context
        .config_provider
        .get_sink_config(&key, Some(version))
        .await?;

    match config {
        Some(sink_config) => {
            let active = sink_config.version == active_config.version;
            Ok(Json(SinkConfigResponse {
                config: sink_config,
                active,
            }))
        }
        None => Err(ApiError::Error(RuntimeError::SinkConfigNotFound(
            key.into(),
            version,
        ))),
    }
}

async fn get_sink_active_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<SinkConfigResponse>, ApiError> {
    let config = context
        .sinks
        .get_config(&key)
        .await
        .ok_or(ApiError::Error(RuntimeError::SinkNotFound(key.into())))?;
    Ok(Json(SinkConfigResponse {
        config,
        active: true,
    }))
}

#[derive(Debug, Deserialize)]
struct UpdateSinkActiveConfig {
    version: u64,
}

async fn update_sink_active_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Json(update): Json<UpdateSinkActiveConfig>,
) -> Result<StatusCode, ApiError> {
    context
        .config_provider
        .set_active_sink_version(&key, update.version)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct DeleteSinkConfig {
    version: Option<u64>,
}

async fn delete_sink_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Query(query): Query<DeleteSinkConfig>,
) -> Result<StatusCode, ApiError> {
    context
        .config_provider
        .delete_sink_config(&key, query.version)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restart_sink(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<StatusCode, ApiError> {
    run_detached(async move {
        context
            .sinks
            .restart_connector(
                &key,
                context.config_provider.as_ref(),
                &context.metrics,
                &context,
            )
            .await
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configs::connectors::{ConnectorKey, SinkConfig, StreamConsumerConfig};
    use crate::context::test_support::test_context;
    use crate::manager::sink::{SinkDetails, SinkInfo};
    use iggy_connector_sdk::api::ConnectorStatus;
    use std::str::FromStr;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::sync::{oneshot, watch};
    use tokio::time::{sleep, timeout};

    const KEY: &str = "es";

    fn key() -> ConnectorKey {
        ConnectorKey::from_str(KEY).expect("a valid connector key")
    }

    fn sink_config(enabled: bool, topics: &[&str]) -> CreateSinkConfig {
        CreateSinkConfig {
            enabled,
            name: "test sink".to_owned(),
            path: "/path/to/test".to_owned(),
            streams: vec![StreamConsumerConfig {
                stream: "test_stream".to_owned(),
                topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// A running sink whose consume task ends only once `release` fires after the stop.
    fn running_sink(release: oneshot::Receiver<()>) -> SinkDetails {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        let mut details = SinkDetails::new(
            SinkInfo {
                id: 1,
                key: KEY.to_owned(),
                name: "test sink".to_owned(),
                path: "/path/to/test".to_owned(),
                version: "1.0.0".to_owned(),
                enabled: true,
                status: ConnectorStatus::Running,
                last_error: None,
                plugin_config_format: None,
            },
            SinkConfig::default(),
            Some(1),
        );
        details.shutdown_tx = Some(shutdown_tx);
        details.task_handles = vec![tokio::spawn(async move {
            shutdown_rx.changed().await.unwrap_or_default();
            release.await.unwrap_or_default();
            Ok(())
        })];
        details
    }

    #[tokio::test]
    async fn given_a_restart_request_dropped_while_the_stop_waits_should_still_finish_the_restart()
    {
        let directory = TempDir::new().expect("a temporary directory");
        let (release, released) = oneshot::channel();
        let context = test_context(vec![running_sink(released)], vec![], directory.path()).await;
        let _: SinkConfig = context
            .config_provider
            .create_sink_config(&key(), sink_config(false, &["test_topic"]))
            .await
            .expect("the configuration should be written");

        let request = restart_sink(State(context.clone()), KeyPath(key()));
        assert!(
            timeout(Duration::from_millis(100), request).await.is_err(),
            "the restart should wait for the consume task"
        );
        release.send(()).expect("the consume task should wait");

        let mut status = ConnectorStatus::Running;
        for _ in 0..100 {
            status = context.sinks.get_all().await.remove(0).status;
            if status == ConnectorStatus::Stopped {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            status,
            ConnectorStatus::Stopped,
            "a client that stops waiting should not leave the restart halfway"
        );
    }

    #[tokio::test]
    async fn given_a_config_that_cannot_start_when_created_should_refuse_it() {
        let directory = TempDir::new().expect("a temporary directory");
        let context = test_context(vec![], vec![], directory.path()).await;

        for topics in [&[][..], &["test_topic", "test_topic"][..]] {
            let result = create_sink_config(
                State(context.clone()),
                KeyPath(key()),
                Json(sink_config(true, topics)),
            )
            .await;

            assert!(
                matches!(
                    result,
                    Err(ApiError::Error(RuntimeError::InvalidConfiguration(_)))
                ),
                "topics {topics:?} should be refused"
            );
        }
        assert!(
            context
                .config_provider
                .get_sink_configs(KEY)
                .await
                .expect("the configurations should be listed")
                .is_empty(),
            "a refused configuration should not be written"
        );
    }
}
