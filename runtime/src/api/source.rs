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
    models::{SourceDetailsResponse, SourceInfoResponse, TransformResponse},
};
use crate::api::models::SourceConfigResponse;
use crate::configs::connectors::{ConfigFormat, CreateSourceConfig};
use crate::manager::run_detached;
use crate::source::{SourceSettings, check_source_settings};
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
        .route("/sources", get(get_sources))
        .route("/sources/{key}", get(get_source))
        .route("/sources/{key}/transforms", get(get_source_transforms))
        .route(
            "/sources/{key}/configs",
            get(get_source_configs)
                .post(create_source_config)
                .delete(delete_source_config),
        )
        .route("/sources/{key}/configs/{version}", get(get_source_config))
        .route(
            "/sources/{key}/configs/plugin",
            get(get_source_plugin_config),
        )
        .route(
            "/sources/{key}/configs/active",
            get(get_source_active_config).put(update_source_active_config),
        )
        .route("/sources/{key}/restart", post(restart_source))
        .with_state(state)
}

async fn get_sources(
    State(context): State<Arc<RuntimeContext>>,
) -> Result<Json<Vec<SourceInfoResponse>>, ApiError> {
    let sources = context
        .sources
        .get_all()
        .await
        .into_iter()
        .map(std::convert::Into::into)
        .collect::<Vec<_>>();
    Ok(Json(sources))
}

async fn get_source(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<SourceDetailsResponse>, ApiError> {
    let Some(source) = context.sources.get(&key) else {
        return Err(ApiError::Error(RuntimeError::SourceNotFound(key.into())));
    };
    let source = source.lock().await;
    Ok(Json(SourceDetailsResponse {
        info: source.info.clone().into(),
        streams: source.config.streams.clone(),
    }))
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the guard through the complete state transition and its reporting"
)]
async fn get_source_plugin_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Query(query): Query<GetSourceConfig>,
) -> Result<impl IntoResponse, ApiError> {
    let Some(source) = context.sources.get(&key) else {
        return Err(ApiError::Error(RuntimeError::SourceNotFound(key.into())));
    };
    let source = source.lock().await;
    let Some(config) = source.config.plugin_config.as_ref() else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };

    let format = query
        .format
        .unwrap_or_else(|| source.info.plugin_config_format.unwrap_or_default());
    let (content_type, config) = map_connector_config(config, format)?;
    let mut headers = HeaderMap::new();
    let _: Option<_> = headers.insert(header::CONTENT_TYPE, content_type);
    Ok((headers, config).into_response())
}

#[derive(Debug, Deserialize)]
struct GetSourceConfig {
    format: Option<ConfigFormat>,
}

#[expect(
    clippy::significant_drop_tightening,
    reason = "Keep the guard through the complete state transition and its reporting"
)]
async fn get_source_transforms(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<Vec<TransformResponse>>, ApiError> {
    let Some(source) = context.sources.get(&key) else {
        return Err(ApiError::Error(RuntimeError::SourceNotFound(key.into())));
    };
    let source = source.lock().await;
    let Some(transforms) = source.config.transforms.as_ref() else {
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

async fn get_source_configs(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<Vec<SourceConfigResponse>>, ApiError> {
    let active_config = context
        .sources
        .get_config(&key)
        .await
        .ok_or_else(|| ApiError::Error(RuntimeError::SourceNotFound(key.to_string())))?;
    let configs = context.config_provider.get_source_configs(&key).await?;
    let configs = configs
        .into_iter()
        .map(|config| {
            let active = config.version == active_config.version;
            SourceConfigResponse { config, active }
        })
        .collect();
    Ok(Json(configs))
}

async fn create_source_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Json(config): Json<CreateSourceConfig>,
) -> Result<Json<SourceConfigResponse>, ApiError> {
    // A disabled configuration does not start, so it is checked once it enables the source.
    if config.enabled {
        let _: SourceSettings =
            check_source_settings(&config.streams, config.transforms.as_ref()).await?;
    }
    let created_config = context
        .config_provider
        .create_source_config(&key, config)
        .await?;

    Ok(Json(SourceConfigResponse {
        config: created_config,
        active: false,
    }))
}

#[derive(Debug, Deserialize)]
struct ConfigVersion {
    version: u64,
}

async fn get_source_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Path(ConfigVersion { version }): Path<ConfigVersion>,
) -> Result<Json<SourceConfigResponse>, ApiError> {
    let active_config = context
        .sources
        .get_config(&key)
        .await
        .ok_or_else(|| ApiError::Error(RuntimeError::SourceNotFound(key.to_string())))?;

    let config = context
        .config_provider
        .get_source_config(&key, Some(version))
        .await?;

    match config {
        Some(source_config) => {
            let active = source_config.version == active_config.version;
            Ok(Json(SourceConfigResponse {
                config: source_config,
                active,
            }))
        }
        None => Err(ApiError::Error(RuntimeError::SourceConfigNotFound(
            key.into(),
            version,
        ))),
    }
}

async fn get_source_active_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<Json<SourceConfigResponse>, ApiError> {
    let config = context
        .sources
        .get_config(&key)
        .await
        .ok_or(ApiError::Error(RuntimeError::SourceNotFound(key.into())))?;
    Ok(Json(SourceConfigResponse {
        config,
        active: true,
    }))
}

#[derive(Debug, Deserialize)]
struct UpdateSourceActiveConfig {
    version: u64,
}

async fn update_source_active_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Json(update): Json<UpdateSourceActiveConfig>,
) -> Result<StatusCode, ApiError> {
    context
        .config_provider
        .set_active_source_version(&key, update.version)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
struct DeleteSourceConfig {
    version: Option<u64>,
}

async fn delete_source_config(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
    Query(query): Query<DeleteSourceConfig>,
) -> Result<StatusCode, ApiError> {
    context
        .config_provider
        .delete_source_config(&key, query.version)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restart_source(
    State(context): State<Arc<RuntimeContext>>,
    KeyPath(key): KeyPath,
) -> Result<StatusCode, ApiError> {
    run_detached(async move {
        context
            .sources
            .restart_connector(
                &key,
                context.config_provider.as_ref(),
                &context.iggy_clients.producer,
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
    use crate::configs::connectors::{ConnectorKey, SourceConfig, StreamProducerConfig};
    use crate::context::test_support::test_context;
    use crate::manager::source::{SourceDetails, SourceInfo};
    use iggy_connector_sdk::api::ConnectorStatus;
    use std::str::FromStr;
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::sync::{Mutex, oneshot};
    use tokio::time::{sleep, timeout};

    const KEY: &str = "random";

    fn key() -> ConnectorKey {
        ConnectorKey::from_str(KEY).expect("a valid connector key")
    }

    fn source_config(enabled: bool, streams: Vec<StreamProducerConfig>) -> CreateSourceConfig {
        CreateSourceConfig {
            enabled,
            name: "test source".to_owned(),
            path: "/path/to/test".to_owned(),
            streams,
            ..Default::default()
        }
    }

    /// A running source whose handler task ends only once `release` fires.
    fn running_source(release: oneshot::Receiver<()>) -> SourceDetails {
        SourceDetails {
            info: SourceInfo {
                id: 1,
                key: KEY.to_owned(),
                name: "test source".to_owned(),
                path: "/path/to/test".to_owned(),
                version: "1.0.0".to_owned(),
                enabled: true,
                status: ConnectorStatus::Running,
                last_error: None,
                plugin_config_format: None,
            },
            config: SourceConfig::default(),
            handler_tasks: vec![tokio::spawn(async move {
                release.await.unwrap_or_default();
            })],
            container: None,
            instance: None,
            restart_guard: Arc::new(Mutex::new(())),
        }
    }

    #[tokio::test]
    async fn given_a_restart_request_dropped_while_the_stop_waits_should_still_finish_the_restart()
    {
        let directory = TempDir::new().expect("a temporary directory");
        let (release, released) = oneshot::channel();
        let context = test_context(vec![], vec![running_source(released)], directory.path()).await;
        let _: SourceConfig = context
            .config_provider
            .create_source_config(
                &key(),
                source_config(
                    false,
                    vec![StreamProducerConfig {
                        stream: "test_stream".to_owned(),
                        topic: "test_topic".to_owned(),
                        ..Default::default()
                    }],
                ),
            )
            .await
            .expect("the configuration should be written");

        let request = restart_source(State(context.clone()), KeyPath(key()));
        assert!(
            timeout(Duration::from_millis(100), request).await.is_err(),
            "the restart should wait for the handler task"
        );
        release.send(()).expect("the handler task should wait");

        let mut status = ConnectorStatus::Running;
        for _ in 0..100 {
            status = context.sources.get_all().await.remove(0).status;
            if status == ConnectorStatus::Stopped {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            status,
            ConnectorStatus::Stopped,
            "a client that stops waiting should not leave the source restart halfway"
        );
    }

    #[tokio::test]
    async fn given_a_source_config_that_cannot_start_when_created_should_refuse_it() {
        let directory = TempDir::new().expect("a temporary directory");
        let context = test_context(vec![], vec![], directory.path()).await;

        for invalid in [
            source_config(true, vec![]),
            source_config(
                true,
                vec![StreamProducerConfig {
                    stream: "test_stream".to_owned(),
                    topic: "test_topic".to_owned(),
                    linger_time: Some("bad".to_owned()),
                    ..Default::default()
                }],
            ),
        ] {
            let result =
                create_source_config(State(context.clone()), KeyPath(key()), Json(invalid)).await;

            assert!(
                matches!(
                    result,
                    Err(ApiError::Error(RuntimeError::InvalidConfiguration(_)))
                ),
                "invalid source config should be refused, got: {result:?}"
            );
        }
        assert!(
            context
                .config_provider
                .get_source_configs(KEY)
                .await
                .expect("the configurations should be listed")
                .is_empty(),
            "a refused source configuration should not be written"
        );
    }
}
