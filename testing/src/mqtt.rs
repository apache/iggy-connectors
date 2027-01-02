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

use crate::unique_container_name;
use integration::harness::TestBinaryError;
use reqwest::StatusCode;
use rumqttc_v5::{
    AsyncClient as Mqtt5Client, Broker as Mqtt5Broker, Event as Mqtt5Event,
    Incoming as Mqtt5Incoming, MqttOptions as Mqtt5Options,
};
use serde_json::json;
use std::time::Duration;
use testcontainers_modules::testcontainers::core::IntoContainerPort;
use testcontainers_modules::testcontainers::core::WaitFor;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::{sleep, timeout};
use url::Url;
use uuid::Uuid;

const EMQX_IMAGE: &str = "docker.io/emqx/emqx";
const EMQX_TAG: &str = "5.8.8";
const EMQX_MQTT_PORT: u16 = 1883;
const EMQX_DASHBOARD_PORT: u16 = 18083;
const EMQX_START_ATTEMPTS: u32 = 240;
const EMQX_START_INTERVAL: Duration = Duration::from_millis(250);
const EMQX_RESPONSE_BODY_LIMIT: usize = 1024;
/// Username for the test broker.
pub const MQTT_USERNAME: &str = "iggy-mqtt-user";
/// Password for the test broker.
pub const MQTT_PASSWORD: &str = "iggy-mqtt-password";
/// Password used to test authentication failures.
pub const INVALID_MQTT_PASSWORD: &str = "invalid-mqtt-password";

/// Default MQTT topic for tests.
pub const DEFAULT_TEST_TOPIC: &str = "devices/test/telemetry";
/// Default Iggy stream for tests.
pub const DEFAULT_TEST_STREAM: &str = "test_stream";
/// Default Iggy topic for tests.
pub const DEFAULT_IGGY_TOPIC: &str = "test_topic";

/// Environment variable for the MQTT source broker URL.
pub const ENV_SOURCE_BROKER_URL: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_BROKER_URL";
/// Environment variable for the MQTT source username.
pub const ENV_SOURCE_USERNAME: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_USERNAME";
/// Environment variable for the MQTT source password.
pub const ENV_SOURCE_PASSWORD: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_PASSWORD";
/// Environment variable for the MQTT source protocol version.
pub const ENV_SOURCE_PROTOCOL: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_PROTOCOL";
/// Environment variable for the MQTT source quality of service.
pub const ENV_SOURCE_QOS: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_QOS";
/// Environment variable for the MQTT source client ID.
pub const ENV_SOURCE_CLIENT_ID: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_CLIENT_ID";
/// Environment variable for the MQTT source batch size.
pub const ENV_SOURCE_BATCH_SIZE: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_BATCH_SIZE";
/// Environment variable for the MQTT source batch timeout.
pub const ENV_SOURCE_BATCH_TIMEOUT: &str =
    "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_BATCH_TIMEOUT";
/// Environment variable for the MQTT source Iggy stream.
pub const ENV_SOURCE_STREAM: &str = "IGGY_CONNECTORS_SOURCE_MQTT_STREAMS_0_STREAM";
/// Environment variable for the MQTT source Iggy topic.
pub const ENV_SOURCE_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_MQTT_STREAMS_0_TOPIC";
/// Environment variable for the MQTT source payload schema.
pub const ENV_SOURCE_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_MQTT_STREAMS_0_SCHEMA";
/// Environment variable for the MQTT source metadata inclusion flag.
pub const ENV_SOURCE_INCLUDE_METADATA: &str =
    "IGGY_CONNECTORS_SOURCE_MQTT_PLUGIN_CONFIG_INCLUDE_METADATA";
/// Environment variable for the MQTT source connector configuration path.
pub const ENV_SOURCE_PATH: &str = "IGGY_CONNECTORS_SOURCE_MQTT_PATH";

/// An EMQX container with a test user and dashboard access.
pub struct MqttBrokerContainer {
    _container: ContainerAsync<GenericImage>,
    /// Address that test clients use to reach the broker.
    pub broker_url: String,
    dashboard_url: String,
}

impl MqttBrokerContainer {
    /// Start the broker and create its MQTT test user.
    ///
    /// # Errors
    ///
    /// If the container fails to start or the broker or dashboard fails to become ready.
    pub async fn start() -> Result<Self, TestBinaryError> {
        // EMQX is configured through its environment so the fixture exercises
        // the same password-based authentication used by both MQTT connectors.
        let image = GenericImage::new(EMQX_IMAGE, EMQX_TAG)
            .with_wait_for(WaitFor::Nothing)
            .with_exposed_port(EMQX_MQTT_PORT.tcp())
            .with_exposed_port(EMQX_DASHBOARD_PORT.tcp())
            .with_mapped_port(0, EMQX_MQTT_PORT.tcp())
            .with_mapped_port(0, EMQX_DASHBOARD_PORT.tcp())
            .with_env_var("EMQX_DASHBOARD__DEFAULT_USERNAME", "admin")
            .with_env_var("EMQX_DASHBOARD__DEFAULT_PASSWORD", "public")
            .with_env_var("EMQX_AUTHENTICATION__1__ENABLE", "true")
            .with_env_var("EMQX_AUTHENTICATION__1__MECHANISM", "password_based")
            .with_env_var("EMQX_AUTHENTICATION__1__BACKEND", "built_in_database")
            .with_env_var("EMQX_AUTHENTICATION__1__USER_ID_TYPE", "username")
            .with_container_name(unique_container_name("emqx"));
        let container = image
            .start()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("Failed to start EMQX container: {error}"),
            })?;

        let host_port = container
            .get_host_port_ipv4(EMQX_MQTT_PORT)
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("Failed to get EMQX port: {error}"),
            })?;
        let dashboard_port = container
            .get_host_port_ipv4(EMQX_DASHBOARD_PORT)
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("Failed to get EMQX dashboard port: {error}"),
            })?;
        let broker_url = format!("mqtt://127.0.0.1:{host_port}");
        let dashboard_url = format!("http://127.0.0.1:{dashboard_port}");

        // The image does not expose a reliable container readiness signal, so
        // wait for the dashboard, create the MQTT user, then probe MQTT itself.
        let token = wait_for_dashboard_token(&dashboard_url).await?;
        create_mqtt_user(&dashboard_url, &token).await?;
        wait_for_mqtt(&broker_url, MQTT_USERNAME, MQTT_PASSWORD).await?;

        Ok(Self {
            _container: container,
            broker_url,
            dashboard_url,
        })
    }

    /// Disconnect a client through the EMQX dashboard API.
    ///
    /// # Errors
    ///
    /// If dashboard authentication or the disconnect request fails.
    pub async fn disconnect_client(&self, client_id: &str) -> Result<(), TestBinaryError> {
        let token = wait_for_dashboard_token(&self.dashboard_url).await?;
        let client_url = format!("{}/api/v5/clients/{client_id}", self.dashboard_url);
        let response = reqwest::Client::new()
            .delete(client_url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("Failed to disconnect MQTT client {client_id}: {error}"),
            })?;

        if response.status().is_success() {
            Ok(())
        } else {
            Err(TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!(
                    "Failed to disconnect MQTT client {client_id}: HTTP {}",
                    response.status()
                ),
            })
        }
    }

    /// Wait for a client to appear in the EMQX dashboard API.
    ///
    /// # Errors
    ///
    /// If dashboard authentication fails or the client does not appear before the deadline.
    pub async fn wait_for_client(&self, client_id: &str) -> Result<(), TestBinaryError> {
        let token = wait_for_dashboard_token(&self.dashboard_url).await?;
        let client_url = format!("{}/api/v5/clients/{client_id}", self.dashboard_url);
        let client = reqwest::Client::new();

        timeout(EMQX_START_INTERVAL * EMQX_START_ATTEMPTS, async {
            for _ in 0..EMQX_START_ATTEMPTS {
                if let Ok(response) = client.get(&client_url).bearer_auth(&token).send().await
                    && response.status().is_success()
                {
                    return Ok(());
                }
                sleep(EMQX_START_INTERVAL).await;
            }
            Err(TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("MQTT client {client_id} did not reconnect after disconnection"),
            })
        })
        .await
        .map_err(|_| TestBinaryError::FixtureSetup {
            fixture_type: "MqttBrokerContainer".to_string(),
            message: format!("Timed out waiting for MQTT client {client_id} after disconnection"),
        })?
    }

    /// Add a rule that denies publication to a topic for a user.
    ///
    /// # Errors
    ///
    /// If dashboard authentication fails or EMQX rejects the authorization configuration.
    pub async fn deny_publish(&self, username: &str, topic: &str) -> Result<(), TestBinaryError> {
        let token = wait_for_dashboard_token(&self.dashboard_url).await?;
        let client = reqwest::Client::new();
        let source_url = format!("{}/api/v5/authorization/sources", self.dashboard_url);
        let source_response = client
            .post(source_url)
            .bearer_auth(&token)
            .json(&json!({
                "enable": true,
                "max_rules": 100,
                "type": "built_in_database"
            }))
            .send()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("Failed to configure EMQX authorization: {error}"),
            })?;
        if !source_response.status().is_success() && source_response.status().as_u16() != 409 {
            return Err(TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!(
                    "Failed to enable EMQX built-in authorization: HTTP {}",
                    source_response.status()
                ),
            });
        }

        let rules_url = format!(
            "{}/api/v5/authorization/sources/built_in_database/rules/users",
            self.dashboard_url
        );
        let response = client
            .post(rules_url)
            .bearer_auth(token)
            .json(&json!([{
                "username": username,
                "rules": [{
                    "action": "publish",
                    "permission": "deny",
                    "topic": topic
                }]
            }]))
            .send()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!("Failed to configure EMQX publish rejection: {error}"),
            })?;
        if !response.status().is_success() {
            return Err(TestBinaryError::FixtureSetup {
                fixture_type: "MqttBrokerContainer".to_string(),
                message: format!(
                    "Failed to configure EMQX publish rejection: HTTP {}",
                    response.status()
                ),
            });
        }
        Ok(())
    }
}

async fn wait_for_dashboard_token(dashboard_url: &str) -> Result<String, TestBinaryError> {
    let client = reqwest::Client::new();
    let login_url = format!("{dashboard_url}/api/v5/login");
    let token = timeout(EMQX_START_INTERVAL * EMQX_START_ATTEMPTS, async {
        for _ in 0..EMQX_START_ATTEMPTS {
            if let Ok(response) = client
                .post(&login_url)
                .json(&json!({"username": "admin", "password": "public"}))
                .send()
                .await
                && response.status().is_success()
                && let Ok(body) = response.json::<serde_json::Value>().await
                && let Some(token) = body.get("token").and_then(serde_json::Value::as_str)
            {
                return Ok(token.to_string());
            }
            sleep(EMQX_START_INTERVAL).await;
        }
        Err(TestBinaryError::FixtureSetup {
            fixture_type: "MqttBrokerContainer".to_string(),
            message: format!("EMQX dashboard did not accept login requests at {dashboard_url}"),
        })
    })
    .await
    .map_err(|_| TestBinaryError::FixtureSetup {
        fixture_type: "MqttBrokerContainer".to_string(),
        message: format!("Timed out waiting for EMQX dashboard at {dashboard_url}"),
    })??;

    Ok(token)
}

/// EMQX answers dashboard logins before its authenticator chain accepts user
/// writes, so a single POST races the broker and fails with HTTP 400. Retry on
/// the same budget as the dashboard wait, with one extra interval for the
/// final diagnostic, and accept 409 from a prior attempt whose reply was lost.
async fn create_mqtt_user(dashboard_url: &str, token: &str) -> Result<(), TestBinaryError> {
    let client = reqwest::Client::new();
    let user_url =
        format!("{dashboard_url}/api/v5/authentication/password_based%3Abuilt_in_database/users");

    timeout(EMQX_START_INTERVAL * (EMQX_START_ATTEMPTS + 1), async {
        let mut last_failure = "EMQX did not return a response".to_string();
        for _ in 0..EMQX_START_ATTEMPTS {
            match client
                .post(&user_url)
                .bearer_auth(token)
                .json(&json!({
                    "user_id": MQTT_USERNAME,
                    "password": MQTT_PASSWORD,
                }))
                .send()
                .await
            {
                Ok(response)
                    if response.status().is_success()
                        || response.status() == StatusCode::CONFLICT =>
                {
                    return Ok(());
                }
                Ok(response) => {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_else(|error| {
                        format!("failed to read EMQX response body: {error}")
                    });
                    let message = format!(
                        "EMQX did not accept the MQTT test user: HTTP {status}: {}",
                        truncate_response_body(&body)
                    );

                    let authenticator_is_initializing =
                        status == StatusCode::BAD_REQUEST && body.contains("not_initialized");
                    if status.is_client_error() && !authenticator_is_initializing {
                        return Err(TestBinaryError::FixtureSetup {
                            fixture_type: "MqttBrokerContainer".to_string(),
                            message,
                        });
                    }

                    last_failure = message;
                }
                Err(error) => {
                    last_failure = format!("EMQX did not accept the MQTT test user: {error}");
                }
            }

            sleep(EMQX_START_INTERVAL).await;
        }

        Err(TestBinaryError::FixtureSetup {
            fixture_type: "MqttBrokerContainer".to_string(),
            message: last_failure,
        })
    })
    .await
    .map_err(|_| TestBinaryError::FixtureSetup {
        fixture_type: "MqttBrokerContainer".to_string(),
        message: format!("Timed out creating the MQTT test user at {dashboard_url}"),
    })??;

    Ok(())
}

fn truncate_response_body(body: &str) -> String {
    let mut characters = body.chars();
    let truncated: String = characters.by_ref().take(EMQX_RESPONSE_BODY_LIMIT).collect();
    if characters.next().is_some() {
        format!("{truncated}...")
    } else {
        truncated
    }
}

async fn wait_for_mqtt(
    broker_url: &str,
    username: &str,
    password: &str,
) -> Result<(), TestBinaryError> {
    let deadline = EMQX_START_INTERVAL * EMQX_START_ATTEMPTS;

    timeout(deadline, async {
        for _ in 0..EMQX_START_ATTEMPTS {
            if can_connect(broker_url, username, password).await {
                return Ok(());
            }
            sleep(EMQX_START_INTERVAL).await;
        }
        Err(TestBinaryError::FixtureSetup {
            fixture_type: "MqttBrokerContainer".to_string(),
            message: format!("EMQX did not accept MQTT connections at {broker_url}"),
        })
    })
    .await
    .map_err(|_| TestBinaryError::FixtureSetup {
        fixture_type: "MqttBrokerContainer".to_string(),
        message: format!("Timed out waiting for EMQX at {broker_url}"),
    })?
}

/// Probe the broker with the test credentials. A TCP connect alone succeeds
/// before EMQX finishes creating the authenticator, so this waits for CONNACK.
async fn can_connect(broker_url: &str, username: &str, password: &str) -> bool {
    let Ok(url) = Url::parse(broker_url) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let Some(port) = url.port_or_known_default() else {
        return false;
    };
    let mut options = Mqtt5Options::new(
        format!("iggy-mqtt-readiness-{}", Uuid::new_v4().simple()),
        Mqtt5Broker::tcp(host, port),
    );
    let _: &mut Mqtt5Options = options
        .set_credentials(username, password.to_owned())
        .set_keep_alive(5);
    let Ok((client, mut event_loop)) = Mqtt5Client::builder(options).capacity(10).try_build()
    else {
        return false;
    };

    let connected = timeout(Duration::from_secs(10), async {
        loop {
            match event_loop.poll().await {
                Ok(Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(_))) => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    })
    .await
    .unwrap_or(false);

    drop(client);
    connected
}
