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

//! The `enabled` field of a connector configuration, at startup and on a restart through the
//! API. Each test publishes configurations, so the runtime reads a copy of the configuration
//! directory.

use std::time::Duration;

use iggy::prelude::{Identifier, IggyClient};
use iggy_connector_sdk::api::ConnectorStatus;
use integration::harness::{TestHarness, seeds, wait_for_consumer_group_assignment};
use integration::iggy_harness;
use reqwest::StatusCode;
use serde_json::Value;
use tempfile::TempDir;

use crate::runtime_api::{RuntimeApi, start_runtime_on_copy};
use crate::runtime_process::RuntimeProcess;

const CONFIG_PATH: &str = "tests/runtime/connector_enabled.toml";
const CONFIG_DIR: &str = "tests/runtime/connector_enabled_config";
const ENABLED_SINK_KEY: &str = "stdout_enabled";
const ENABLED_SOURCE_KEY: &str = "random_enabled";
const DISABLED_SINK_KEY: &str = "stdout_disabled";
const DISABLED_SOURCE_KEY: &str = "random_disabled";
const DEFAULT_SINK_GROUP_PREFIX: &str = "iggy-connect-sink-";
const MEMBERSHIP_BUDGET: Duration = Duration::from_secs(30);

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_running_connectors_when_restarted_with_disabled_configs_should_stop_them(
    harness: &TestHarness,
) {
    let (runtime, _config_dir) = start_runtime(harness).await;
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink_members(&client, ENABLED_SINK_KEY, 1).await;
    let api = RuntimeApi::new(&runtime).await;

    for (kind, key) in [("sinks", ENABLED_SINK_KEY), ("sources", ENABLED_SOURCE_KEY)] {
        publish_active_config(&api, kind, key, false).await;
        let (status, body) = api.restart(kind, key).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{kind}/{key}: {body}");

        let connector = api.connector(kind, key).await;
        assert_eq!(
            connector["status"],
            ConnectorStatus::Stopped.to_string(),
            "{kind}/{key} should stay stopped: {connector}"
        );
        assert_eq!(connector["enabled"], false, "{kind}/{key}: {connector}");
    }
    wait_for_sink_members(&client, ENABLED_SINK_KEY, 0).await;
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_connectors_disabled_at_startup_when_requested_should_show_them_stopped(
    harness: &TestHarness,
) {
    let (runtime, _config_dir) = start_runtime(harness).await;
    let api = RuntimeApi::new(&runtime).await;

    for (kind, key) in [
        ("sinks", DISABLED_SINK_KEY),
        ("sources", DISABLED_SOURCE_KEY),
    ] {
        let connector = api.connector(kind, key).await;
        assert_eq!(
            connector["status"],
            ConnectorStatus::Stopped.to_string(),
            "{kind}/{key}: {connector}"
        );
        assert_eq!(connector["enabled"], false, "{kind}/{key}: {connector}");

        publish_active_config(&api, kind, key, true).await;
        let (status, body) = api.restart(kind, key).await;
        assert_eq!(
            status,
            StatusCode::CONFLICT,
            "{kind}/{key} has no plugin loaded: {body}"
        );
        assert!(
            body.contains("plugin_not_loaded") && body.contains("restart of the runtime"),
            "the refusal should say what starts the connector: {body}"
        );
        let connector = api.connector(kind, key).await;
        assert_eq!(
            connector["status"],
            ConnectorStatus::Stopped.to_string(),
            "{kind}/{key}: {connector}"
        );
    }
}

#[iggy_harness(seed = seeds::connector_stream)]
async fn given_connectors_disabled_by_a_restart_when_enabled_again_should_report_the_new_name_and_format(
    harness: &TestHarness,
) {
    const ENABLED_NAME: &str = "Enabled JSON connector";
    let (runtime, _config_dir) = start_runtime(harness).await;
    let api = RuntimeApi::new(&runtime).await;

    for (kind, key) in [("sinks", ENABLED_SINK_KEY), ("sources", ENABLED_SOURCE_KEY)] {
        api.publish_active_config_with(kind, key, |config| {
            config["enabled"] = Value::Bool(false);
            config["name"] = Value::from("Disabled YAML connector");
            config["plugin_config_format"] = Value::from("yaml");
        })
        .await;
        let (status, body) = api.restart(kind, key).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{kind}/{key}: {body}");

        api.publish_active_config_with(kind, key, |config| {
            config["enabled"] = Value::Bool(true);
            config["name"] = Value::from(ENABLED_NAME);
            config["plugin_config_format"] = Value::from("json");
        })
        .await;
        let (status, body) = api.restart(kind, key).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{kind}/{key}: {body}");

        let connector = api.connector(kind, key).await;
        assert_eq!(
            connector["status"],
            ConnectorStatus::Running.to_string(),
            "{kind}/{key}: {connector}"
        );
        assert_eq!(connector["name"], ENABLED_NAME, "{kind}/{key}: {connector}");
        assert_eq!(
            connector["plugin_config_format"], "json",
            "{kind}/{key}: {connector}"
        );
    }
}

async fn start_runtime(harness: &TestHarness) -> (RuntimeProcess, TempDir) {
    start_runtime_on_copy(harness, CONFIG_PATH, CONFIG_DIR, &[]).await
}

async fn wait_for_sink_members(client: &IggyClient, key: &str, members: u32) {
    let stream_id = Identifier::named(seeds::names::STREAM).expect("valid stream name");
    let topic_id = Identifier::named(seeds::names::TOPIC).expect("valid topic name");
    let group_id =
        Identifier::named(&format!("{DEFAULT_SINK_GROUP_PREFIX}{key}")).expect("valid group name");
    wait_for_consumer_group_assignment(
        client,
        &stream_id,
        &topic_id,
        &group_id,
        members,
        MEMBERSHIP_BUDGET,
    )
    .await;
}

/// Publishes the active configuration again with `enabled` set and selects it.
async fn publish_active_config(api: &RuntimeApi, kind: &str, key: &str, enabled: bool) {
    api.publish_active_config_with(kind, key, |config| {
        config["enabled"] = Value::Bool(enabled);
    })
    .await;
}
