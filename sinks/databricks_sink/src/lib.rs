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

//! Databricks sink connector.
//!
//! Writes Iggy messages as JSON rows into a Unity Catalog managed Delta table
//! through Zerobus Ingest. Each batch goes out as one or more `InsertRecords`
//! calls, each of which returns once the server has made its rows durable.
//!
//! Module map:
//! - `encode`: `ConsumedMessage`s to JSON rows, split by request size.
//! - `error`: Zerobus errors to SDK errors, by retryability.
//! - `sink`: the `Sink` trait implementation.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use databricks_zerobus_ingest_sdk::stream_options::defaults::MAX_INGEST_PAYLOAD_BYTES;
use databricks_zerobus_ingest_sdk::{TlsConfig, UnaryClient};
use humantime::Duration as HumanDuration;
use iggy_connector_sdk::{Error, sink_connector};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tracing::warn;

mod encode;
mod error;
mod sink;

sink_connector!(DatabricksSink);

const DEFAULT_MAX_RETRIES: u32 = 3;
/// The SDK replaces a rejected access token only when the call has a retry
/// left. With one attempt, an expired token would fail the batch.
const MIN_MAX_RETRIES: u32 = 2;
const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(1);
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// The Zerobus client takes whole milliseconds, so a shorter duration would
/// reach it as zero.
const MIN_DURATION: Duration = Duration::from_millis(1);
/// Smallest accepted request budget. Anything lower makes most real rows
/// unwritable.
const MIN_REQUEST_BYTES: usize = 64 * 1024;
/// The scheme both Databricks URLs must have. With `http://`, the gRPC channel
/// ignores its TLS settings without an error and sends the access token and
/// the rows in plaintext.
const HTTPS: &str = "https://";
const HTTP: &str = "http://";

/// Plugin configuration, deserialized from `[plugin_config]`.
///
/// `Deserialize` only. Nothing re-serializes a plugin config, and leaving
/// `Serialize` off is what keeps `client_secret` unserializable. Unknown keys
/// fail the start, so a misspelled option cannot silently keep its default.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabricksSinkConfig {
    /// Workspace URL without a path or query, e.g.
    /// `https://dbc-1234abcd-5678.cloud.databricks.com`. Used for OAuth and
    /// the Unity Catalog table lookup.
    pub workspace_url: String,
    /// Zerobus endpoint of the workspace, e.g.
    /// `https://<workspace-id>.zerobus.<region>.cloud.databricks.com`.
    pub zerobus_endpoint: String,
    /// Target managed Delta table as `catalog.schema.table`.
    pub table: String,
    /// OAuth client ID (application ID) of the service principal.
    pub client_id: String,
    /// OAuth secret of the service principal.
    pub client_secret: SecretString,
    /// Write `iggy_stream`, `iggy_topic`, `iggy_partition_id`, `iggy_offset`,
    /// `iggy_timestamp` and `iggy_id` (default `true`).
    pub include_metadata: Option<bool>,
    /// Write message headers as JSON text into an `iggy_headers` column
    /// (default `false`).
    pub include_headers: Option<bool>,
    /// Upper bound for the body of one `InsertRecords` call (default and
    /// maximum: the SDK limit, slightly below 10 MiB).
    pub max_request_bytes: Option<usize>,
    /// Total attempts per call, including the first (default 3, minimum 2).
    pub max_retries: Option<u32>,
    /// Delay between attempts, e.g. `"1s"` (default `1s`).
    pub retry_delay: Option<String>,
    /// Timeout of one attempt until the rows are durable, with the request for
    /// an access token when it needs one (default `30s`).
    pub timeout: Option<String>,
    /// Log every batch at info level instead of debug (default `false`).
    pub verbose_logging: Option<bool>,
}

/// Resolved, validated runtime settings. Built once in `new()`.
#[derive(Debug)]
pub(crate) struct Settings {
    pub include_metadata: bool,
    pub include_headers: bool,
    pub max_request_bytes: usize,
    pub max_retries: u32,
    pub retry_delay: Duration,
    pub timeout: Duration,
    pub verbose: bool,
}

/// Counters updated on the hot path without taking a lock.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub written: AtomicU64,
    pub rejected: AtomicU64,
    pub failed: AtomicU64,
}

/// Writes batches into a Unity Catalog table through Zerobus Ingest.
pub struct DatabricksSink {
    id: u32,
    config: DatabricksSinkConfig,
    settings: Settings,
    client: Option<UnaryClient>,
    /// Channel settings for a fake server without TLS. Only tests set them.
    plaintext: Option<Arc<dyn TlsConfig>>,
    at_least_once: bool,
    counters: Counters,
}

impl DatabricksSink {
    /// Builds a sink without connecting to Databricks.
    #[must_use]
    pub fn new(id: u32, mut config: DatabricksSinkConfig) -> Self {
        // The SDK appends `/oidc/v1/token` to this URL as text, so a trailing
        // slash would double it.
        let trimmed_len = config.workspace_url.trim_end().trim_end_matches('/').len();
        config.workspace_url.truncate(trimmed_len);
        let settings = Settings::from_config(id, &config);
        Self {
            id,
            config,
            settings,
            client: None,
            plaintext: None,
            at_least_once: false,
            counters: Counters::default(),
        }
    }

    /// Lets a test reach a fake server over `http://` with these channel
    /// settings. The runtime builds the sink with `new`, so no configuration
    /// can turn HTTPS off.
    #[doc(hidden)]
    #[must_use]
    pub fn with_plaintext(mut self, tls_config: Arc<dyn TlsConfig>) -> Self {
        self.plaintext = Some(tls_config);
        self
    }

    const fn scheme(&self) -> &'static str {
        if self.plaintext.is_some() {
            HTTP
        } else {
            HTTPS
        }
    }
}

impl fmt::Debug for DatabricksSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabricksSink")
            .field("id", &self.id)
            .field("table", &self.config.table)
            .field("settings", &self.settings)
            .field("open", &self.client.is_some())
            .field("plaintext", &self.plaintext.is_some())
            .field("at_least_once", &self.at_least_once)
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

impl Settings {
    fn from_config(id: u32, config: &DatabricksSinkConfig) -> Self {
        let requested = config.max_request_bytes.unwrap_or(MAX_INGEST_PAYLOAD_BYTES);
        let max_request_bytes = requested.clamp(MIN_REQUEST_BYTES, MAX_INGEST_PAYLOAD_BYTES);
        if max_request_bytes != requested {
            warn!(
                "Databricks sink ID: {id}: max_request_bytes {requested} is outside [{MIN_REQUEST_BYTES}, {MAX_INGEST_PAYLOAD_BYTES}], using {max_request_bytes}"
            );
        }

        let requested_retries = config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES);
        let max_retries = requested_retries.max(MIN_MAX_RETRIES);
        if max_retries != requested_retries {
            warn!(
                "Databricks sink ID: {id}: max_retries {requested_retries} is below {MIN_MAX_RETRIES}, using {MIN_MAX_RETRIES} so that a rejected access token can be replaced"
            );
        }

        Self {
            include_metadata: config.include_metadata.unwrap_or(true),
            include_headers: config.include_headers.unwrap_or(false),
            max_request_bytes,
            max_retries,
            retry_delay: parse_duration(
                id,
                "retry_delay",
                config.retry_delay.as_deref(),
                DEFAULT_RETRY_DELAY,
            ),
            timeout: parse_duration(id, "timeout", config.timeout.as_deref(), DEFAULT_TIMEOUT),
            verbose: config.verbose_logging.unwrap_or(false),
        }
    }
}

impl DatabricksSinkConfig {
    /// Structural checks that need no network. Called from `open()` because
    /// `new()` cannot fail. `scheme` is the one both URLs must have.
    pub(crate) fn validate(&self, scheme: &str) -> Result<(), Error> {
        for (name, value) in [
            ("workspace_url", self.workspace_url.as_str()),
            ("zerobus_endpoint", self.zerobus_endpoint.as_str()),
            ("table", self.table.as_str()),
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.expose_secret()),
        ] {
            if value.trim().is_empty() {
                return Err(Error::InvalidConfigValue(format!(
                    "{name} must not be empty"
                )));
            }
        }
        check_workspace_url(&self.workspace_url, scheme)?;
        let _: &str = strip_scheme("zerobus_endpoint", &self.zerobus_endpoint, scheme)?;
        let parts: Vec<&str> = self.table.split('.').collect();
        let [_, _, table_name] = parts.as_slice() else {
            return Err(table_format_error(&self.table));
        };
        if parts.iter().any(|part| part.trim().is_empty()) {
            return Err(table_format_error(&self.table));
        }
        // Zerobus writes only to tables whose name has these characters.
        if !table_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(Error::InvalidConfigValue(format!(
                "the table name in '{}' can use ASCII letters, digits and underscores only",
                self.table
            )));
        }
        Ok(())
    }
}

fn table_format_error(table: &str) -> Error {
    Error::InvalidConfigValue(format!("table must be catalog.schema.table, got '{table}'"))
}

/// The workspace URL must be an origin only. The SDK reads it as a URL for
/// the startup check but appends paths to it as text for writes, so a path or
/// a query such as `?o=123` passes `open()` and breaks every write.
fn check_workspace_url(url: &str, scheme: &str) -> Result<(), Error> {
    let host = strip_scheme("workspace_url", url, scheme)?;
    if host.is_empty() || host.contains(['/', '?', '#']) {
        return Err(Error::InvalidConfigValue(format!(
            "workspace_url must be the workspace origin without a path or query, such as https://dbc-1234abcd-5678.cloud.databricks.com, got '{url}'"
        )));
    }
    Ok(())
}

fn strip_scheme<'a>(name: &str, url: &'a str, scheme: &str) -> Result<&'a str, Error> {
    url.strip_prefix(scheme).ok_or_else(|| {
        Error::InvalidConfigValue(format!("{name} must start with {scheme}, got '{url}'"))
    })
}

fn parse_duration(id: u32, name: &str, input: Option<&str>, default: Duration) -> Duration {
    let Some(raw) = input else {
        return default;
    };
    let reason = match HumanDuration::from_str(raw) {
        Ok(duration) if *duration >= MIN_DURATION => return *duration,
        Ok(_) => format!("it is below {}", HumanDuration::from(MIN_DURATION)),
        Err(e) => e.to_string(),
    };
    warn!(
        "Databricks sink ID: {id}: invalid {name} '{raw}': {reason}, using default '{}'",
        HumanDuration::from(default)
    );
    default
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    pub fn config() -> DatabricksSinkConfig {
        DatabricksSinkConfig {
            workspace_url: "https://dbc-test.cloud.databricks.com".into(),
            zerobus_endpoint: "https://1234.zerobus.us-east-2.cloud.databricks.com".into(),
            table: "main.iggy.events".into(),
            client_id: "client".into(),
            client_secret: SecretString::from("secret"),
            include_metadata: None,
            include_headers: None,
            max_request_bytes: None,
            max_retries: None,
            retry_delay: None,
            timeout: None,
            verbose_logging: None,
        }
    }

    pub fn settings(include_metadata: bool, include_headers: bool) -> Settings {
        let mut config = config();
        config.include_metadata = Some(include_metadata);
        config.include_headers = Some(include_headers);
        Settings::from_config(1, &config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::config as test_config;

    #[test]
    fn given_minimal_config_should_apply_defaults() {
        let settings = Settings::from_config(1, &test_config());
        assert!(settings.include_metadata);
        assert!(!settings.include_headers);
        assert_eq!(settings.max_request_bytes, MAX_INGEST_PAYLOAD_BYTES);
        assert_eq!(settings.max_retries, 3);
        assert_eq!(settings.retry_delay, Duration::from_secs(1));
        assert_eq!(settings.timeout, Duration::from_secs(30));
        assert!(!settings.verbose);
    }

    #[test]
    fn given_minimal_toml_should_deserialize_and_validate() {
        let config: DatabricksSinkConfig = toml::from_str(
            r#"
            workspace_url = "https://dbc-test.cloud.databricks.com"
            zerobus_endpoint = "https://1234.zerobus.us-east-2.cloud.databricks.com"
            table = "main.iggy.events"
            client_id = "client"
            client_secret = "secret"
            "#,
        )
        .expect("minimal config should parse");
        assert!(config.validate(HTTPS).is_ok());
    }

    #[test]
    fn given_missing_client_secret_should_fail_to_deserialize() {
        let result = toml::from_str::<DatabricksSinkConfig>(
            r#"
            workspace_url = "https://dbc-test.cloud.databricks.com"
            zerobus_endpoint = "https://1234.zerobus.us-east-2.cloud.databricks.com"
            table = "main.iggy.events"
            client_id = "client"
            "#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn given_table_without_three_parts_should_fail_validation() {
        for table in [
            "events",
            "iggy.events",
            "main.iggy.events.extra",
            "main..events",
        ] {
            let mut config = test_config();
            config.table = table.into();
            assert!(
                matches!(config.validate(HTTPS), Err(Error::InvalidConfigValue(_))),
                "table {table} passed validation"
            );
        }
    }

    #[test]
    fn given_table_name_with_other_characters_should_fail_validation() {
        for table in [
            "main.iggy.my-events",
            "main.iggy.events v2",
            "main.iggy.`events`",
        ] {
            let mut config = test_config();
            config.table = table.into();
            assert!(
                matches!(config.validate(HTTPS), Err(Error::InvalidConfigValue(_))),
                "table {table} passed validation"
            );
        }
        let mut config = test_config();
        config.table = "dev-catalog.raw_data.events_2026".into();
        assert!(config.validate(HTTPS).is_ok());
    }

    #[test]
    fn given_blank_client_secret_should_fail_validation() {
        let mut config = test_config();
        config.client_secret = SecretString::from(" ");
        assert!(matches!(
            config.validate(HTTPS),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_workspace_url_without_scheme_should_name_the_scheme() {
        let mut config = test_config();
        config.workspace_url = "dbc-test.cloud.databricks.com".into();
        let error = config
            .validate(HTTPS)
            .expect_err("a workspace_url without a scheme must fail validation");
        assert!(matches!(error, Error::InvalidConfigValue(_)), "{error}");
        let message = error.to_string();
        assert!(message.contains("must start with https://"), "{message}");
    }

    #[test]
    fn given_http_urls_should_fail_validation() {
        let mut http_workspace = test_config();
        http_workspace.workspace_url = "http://dbc-test.cloud.databricks.com".into();
        let mut http_endpoint = test_config();
        http_endpoint.zerobus_endpoint =
            "http://1234.zerobus.us-east-2.cloud.databricks.com".into();
        for (name, config) in [
            ("workspace_url", http_workspace),
            ("zerobus_endpoint", http_endpoint),
        ] {
            let Err(error) = config.validate(HTTPS) else {
                panic!("{name} passed validation over http");
            };
            let message = error.to_string();
            assert!(
                message.contains(&format!("{name} must start with https://")),
                "{message}"
            );
        }
    }

    #[test]
    fn given_empty_endpoint_should_fail_validation() {
        let mut config = test_config();
        config.zerobus_endpoint = " ".into();
        assert!(matches!(
            config.validate(HTTPS),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_example_config_should_deserialize_and_validate() {
        let file: toml::Table =
            toml::from_str(include_str!("../config.toml")).expect("example config is TOML");
        let mut plugin_config = file["plugin_config"]
            .as_table()
            .expect("example config has plugin_config")
            .clone();
        let _: Option<toml::Value> = plugin_config.insert("client_secret".into(), "secret".into());

        let config: DatabricksSinkConfig = plugin_config
            .try_into()
            .expect("example plugin_config keys must all be known");
        assert!(config.validate(HTTPS).is_ok());
    }

    #[test]
    fn given_misspelled_key_should_fail_to_deserialize() {
        let result = toml::from_str::<DatabricksSinkConfig>(
            r#"
            workspace_url = "https://dbc-test.cloud.databricks.com"
            zerobus_endpoint = "https://1234.zerobus.us-east-2.cloud.databricks.com"
            table = "main.iggy.events"
            client_id = "client"
            client_secret = "secret"
            include_header = true
            "#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn given_workspace_url_with_path_or_query_should_fail_validation() {
        for url in [
            "https://dbc-test.cloud.databricks.com/?o=1234",
            "https://dbc-test.cloud.databricks.com?o=1234",
            "https://dbc-test.cloud.databricks.com/browse",
            "https://dbc-test.cloud.databricks.com#ws",
            "dbc-test.cloud.databricks.com",
            "https://",
        ] {
            let mut config = test_config();
            config.workspace_url = url.into();
            assert!(
                matches!(config.validate(HTTPS), Err(Error::InvalidConfigValue(_))),
                "workspace_url {url} passed validation"
            );
        }
    }

    #[test]
    fn given_workspace_url_with_trailing_slash_should_trim_it() {
        let mut config = test_config();
        config.workspace_url = "https://dbc-test.cloud.databricks.com/".into();
        let sink = DatabricksSink::new(1, config);
        assert_eq!(
            sink.config.workspace_url,
            "https://dbc-test.cloud.databricks.com"
        );
        assert!(sink.config.validate(HTTPS).is_ok());
    }

    #[test]
    fn given_durations_below_one_millisecond_should_fall_back_to_default() {
        for duration in ["0s", "500us", "999999ns"] {
            let mut config = test_config();
            config.timeout = Some(duration.into());
            config.retry_delay = Some(duration.into());
            let settings = Settings::from_config(1, &config);
            assert_eq!(settings.timeout, DEFAULT_TIMEOUT, "{duration}");
            assert_eq!(settings.retry_delay, DEFAULT_RETRY_DELAY, "{duration}");
        }
    }

    #[test]
    fn given_durations_of_one_millisecond_should_keep_them() {
        let mut config = test_config();
        config.timeout = Some("1ms".into());
        config.retry_delay = Some("1ms".into());
        let settings = Settings::from_config(1, &config);
        assert_eq!(settings.timeout, Duration::from_millis(1));
        assert_eq!(settings.retry_delay, Duration::from_millis(1));
    }

    #[test]
    fn given_oversized_request_budget_should_clamp_to_sdk_limit() {
        let mut config = test_config();
        config.max_request_bytes = Some(50 * 1024 * 1024);
        let settings = Settings::from_config(1, &config);
        assert_eq!(settings.max_request_bytes, MAX_INGEST_PAYLOAD_BYTES);
    }

    #[test]
    fn given_tiny_request_budget_should_raise_it_to_the_minimum() {
        let mut config = test_config();
        config.max_request_bytes = Some(10);
        let settings = Settings::from_config(1, &config);
        assert_eq!(settings.max_request_bytes, MIN_REQUEST_BYTES);
    }

    #[test]
    fn given_max_retries_below_two_should_raise_it_to_two() {
        for requested in [0, 1] {
            let mut config = test_config();
            config.max_retries = Some(requested);
            let settings = Settings::from_config(1, &config);
            assert_eq!(settings.max_retries, 2, "max_retries = {requested}");
        }
    }

    #[test]
    fn given_invalid_duration_should_fall_back_to_default() {
        let mut config = test_config();
        config.timeout = Some("soon".into());
        let settings = Settings::from_config(1, &config);
        assert_eq!(settings.timeout, Duration::from_secs(30));
    }

    #[test]
    fn given_debug_format_should_not_leak_the_client_secret() {
        let mut config = test_config();
        config.client_secret = SecretString::from("super-secret-value");
        let sink = DatabricksSink::new(1, config.clone());
        assert!(!format!("{config:?}").contains("super-secret-value"));
        assert!(!format!("{sink:?}").contains("super-secret-value"));
    }
}
