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

use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use iggy_connector_sdk::Error;
use reqwest::Url;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tracing::warn;

use crate::precision::ServerPrecision;

const DEFAULT_USERNAME: &str = "root";
const DEFAULT_PASSWORD: &str = "root";
const DEFAULT_BATCH_SIZE: usize = 1_000;
const DEFAULT_MAX_CONNECTIONS: usize = 10;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_BATCH_SIZE: usize = 100_000;
const MAX_CONNECTIONS: usize = 256;

/// Configuration deserialized from the connector's `plugin_config` table.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IotdbSinkConfig {
    /// Base URL of the `IoTDB` REST service, for example `http://localhost:18080`.
    pub url: String,
    /// `IoTDB` username. Defaults to `root`.
    pub username: Option<String>,
    /// `IoTDB` password. Defaults to `root`.
    pub password: Option<SecretString>,
    /// Existing `IoTDB` database that holds the target table.
    pub database: String,
    /// Existing `IoTDB` table to write.
    pub table: String,
    /// Table columns to populate from top-level JSON fields with the same names.
    pub columns: Vec<String>,
    /// Server timestamp precision. `auto` reads the setting from the server.
    pub timestamp_precision: Option<TimestampPrecision>,
    /// Maximum rows per `insertTablet` request. Defaults to `1000`.
    pub batch_size: Option<usize>,
    /// HTTP request timeout. Defaults to `30s`.
    pub timeout: Option<String>,
    /// Maximum idle HTTP connections per host. Defaults to `10`.
    pub max_connections: Option<usize>,
    /// PEM certificate for a private HTTPS certificate authority.
    pub tls_ca_cert_path: Option<PathBuf>,
    /// Log successful batches at info level. Defaults to `false`.
    pub verbose_logging: Option<bool>,
}

/// Timestamp precision configuration for the sink.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TimestampPrecision {
    /// Read the precision from the `IoTDB` server before the first write.
    #[default]
    Auto,
    /// Millisecond timestamps.
    Ms,
    /// Microsecond timestamps.
    Us,
    /// Nanosecond timestamps.
    Ns,
}

impl TimestampPrecision {
    pub(crate) const fn server_precision(self) -> Option<ServerPrecision> {
        match self {
            Self::Auto => None,
            Self::Ms => Some(ServerPrecision::Millisecond),
            Self::Us => Some(ServerPrecision::Microsecond),
            Self::Ns => Some(ServerPrecision::Nanosecond),
        }
    }
}

impl fmt::Debug for IotdbSinkConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IotdbSinkConfig")
            .field("url", &self.url)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("database", &self.database)
            .field("table", &self.table)
            .field("columns", &self.columns)
            .field("timestamp_precision", &self.timestamp_precision)
            .field("batch_size", &self.batch_size)
            .field("timeout", &self.timeout)
            .field("max_connections", &self.max_connections)
            .field("tls_ca_cert_path", &self.tls_ca_cert_path)
            .field("verbose_logging", &self.verbose_logging)
            .finish()
    }
}

pub struct Settings {
    pub base_url: String,
    pub username: String,
    pub password: String,
    pub database: String,
    pub table: String,
    pub columns: Vec<String>,
    pub timestamp_precision: TimestampPrecision,
    pub batch_size: usize,
    pub timeout: Duration,
    pub max_connections: usize,
    pub tls_ca_cert_path: Option<PathBuf>,
    pub verbose: bool,
}

impl Settings {
    pub(crate) fn from_config(config: &IotdbSinkConfig) -> Result<Self, Error> {
        let url = Url::parse(&config.url).map_err(|error| {
            Error::InvalidConfigValue(format!("url must be an HTTP(S) URL: {error}"))
        })?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Error::InvalidConfigValue(
                "url must use http or https".into(),
            ));
        }
        if url.host_str().is_none() {
            return Err(Error::InvalidConfigValue("url must contain a host".into()));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(Error::InvalidConfigValue(
                "url must not contain credentials; use username and password".into(),
            ));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(Error::InvalidConfigValue(
                "url must not contain a query string or fragment".into(),
            ));
        }
        if config.tls_ca_cert_path.is_some() && url.scheme() != "https" {
            return Err(Error::InvalidConfigValue(
                "tls_ca_cert_path requires an https URL".into(),
            ));
        }
        let base_url = url.as_str().trim_end_matches('/').to_owned();

        validate_name("database", &config.database)?;
        validate_name("table", &config.table)?;

        if config.columns.is_empty() {
            return Err(Error::InvalidConfigValue(
                "columns must contain at least one column".into(),
            ));
        }
        let mut seen_columns = BTreeSet::new();
        for column in &config.columns {
            validate_name("columns entry", column)?;
            if !seen_columns.insert(column.to_lowercase()) {
                return Err(Error::InvalidConfigValue(format!(
                    "columns lists '{column}' more than once"
                )));
            }
        }

        let username = config
            .username
            .clone()
            .unwrap_or_else(|| DEFAULT_USERNAME.to_owned());
        validate_name("username", &username)?;
        let password = config.password.as_ref().map_or_else(
            || DEFAULT_PASSWORD.to_owned(),
            |password| password.expose_secret().to_owned(),
        );

        let batch_size = config.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
        if !(1..=MAX_BATCH_SIZE).contains(&batch_size) {
            return Err(Error::InvalidConfigValue(format!(
                "batch_size must be in 1..={MAX_BATCH_SIZE}"
            )));
        }

        let max_connections = config.max_connections.unwrap_or(DEFAULT_MAX_CONNECTIONS);
        if !(1..=MAX_CONNECTIONS).contains(&max_connections) {
            return Err(Error::InvalidConfigValue(format!(
                "max_connections must be in 1..={MAX_CONNECTIONS}"
            )));
        }

        let timeout = parse_duration("timeout", config.timeout.as_deref(), DEFAULT_TIMEOUT);
        validate_optional_path("tls_ca_cert_path", config.tls_ca_cert_path.as_ref())?;

        Ok(Self {
            base_url,
            username,
            password,
            database: config.database.clone(),
            table: config.table.clone(),
            columns: config.columns.clone(),
            timestamp_precision: config.timestamp_precision.unwrap_or_default(),
            batch_size,
            timeout,
            max_connections,
            tls_ca_cert_path: config.tls_ca_cert_path.clone(),
            verbose: config.verbose_logging.unwrap_or(false),
        })
    }
}

fn validate_name(field: &str, value: &str) -> Result<(), Error> {
    if value.trim().is_empty() {
        return Err(Error::InvalidConfigValue(format!(
            "{field} must not be empty"
        )));
    }
    if value.contains('\0') {
        return Err(Error::InvalidConfigValue(format!(
            "{field} must not contain a NUL character"
        )));
    }
    Ok(())
}

fn validate_optional_path(field: &str, value: Option<&PathBuf>) -> Result<(), Error> {
    if let Some(path) = value
        && path.as_os_str().is_empty()
    {
        return Err(Error::InvalidConfigValue(format!(
            "{field} must not be empty"
        )));
    }
    Ok(())
}

fn parse_duration(field: &str, value: Option<&str>, default: Duration) -> Duration {
    let Some(raw) = value else {
        return default;
    };
    match humantime::parse_duration(raw) {
        Ok(duration) if !duration.is_zero() => duration,
        Ok(_) => {
            warn!("{field} must be greater than zero; using the default");
            default
        }
        Err(error) => {
            warn!("Invalid {field} '{raw}': {error}; using the default");
            default
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
url = "http://127.0.0.1:18080"
database = "demo"
table = "readings"
columns = ["device_id", "temperature"]
"#;

    fn parse(extra: &str) -> Result<IotdbSinkConfig, toml::de::Error> {
        toml::from_str(&format!("{MINIMAL}{extra}"))
    }

    fn settings_for(url: &str, extra: &str) -> Result<Settings, Error> {
        let config: IotdbSinkConfig = toml::from_str(&format!(
            "url = \"{url}\"\ndatabase = \"demo\"\ntable = \"readings\"\ncolumns = [\"device_id\"]\n{extra}"
        ))
        .expect("valid config shape");
        Settings::from_config(&config)
    }

    #[test]
    fn given_minimal_config_when_resolved_should_use_defaults() {
        let config = parse("").expect("minimal config");
        let settings = Settings::from_config(&config).expect("valid settings");
        assert_eq!(settings.username, "root");
        assert_eq!(settings.password, "root");
        assert_eq!(settings.timestamp_precision, TimestampPrecision::Auto);
        assert_eq!(settings.batch_size, DEFAULT_BATCH_SIZE);
        assert_eq!(settings.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(settings.timeout, DEFAULT_TIMEOUT);
        assert!(!settings.verbose);
    }

    #[test]
    fn given_url_with_trailing_slash_when_resolved_should_trim_it() {
        let settings = settings_for("http://localhost:18080/", "").expect("valid settings");
        assert_eq!(settings.base_url, "http://localhost:18080");
    }

    #[test]
    fn given_timestamp_precision_when_parsed_should_accept_lowercase_names() {
        let config = parse("timestamp_precision = \"us\"\n").expect("valid config");
        assert_eq!(config.timestamp_precision, Some(TimestampPrecision::Us));
        assert!(parse("timestamp_precision = \"seconds\"\n").is_err());
    }

    #[test]
    fn given_unknown_field_when_parsed_should_fail() {
        assert!(parse("unexpected = true\n").is_err());
    }

    #[test]
    fn given_invalid_limits_when_resolved_should_fail() {
        for extra in [
            "batch_size = 0\n",
            "batch_size = 100001\n",
            "max_connections = 0\n",
            "max_connections = 257\n",
        ] {
            let config = parse(extra).expect("valid config shape");
            assert!(Settings::from_config(&config).is_err(), "{extra}");
        }
    }

    #[test]
    fn given_invalid_timeout_when_resolved_should_use_default() {
        for extra in ["timeout = \"0s\"\n", "timeout = \"later\"\n"] {
            let config = parse(extra).expect("valid config shape");
            let settings = Settings::from_config(&config).expect("valid settings");
            assert_eq!(settings.timeout, DEFAULT_TIMEOUT, "{extra}");
        }
    }

    #[test]
    fn given_duplicate_columns_when_resolved_should_fail() {
        let config: IotdbSinkConfig = toml::from_str(
            r#"
url = "http://localhost:18080"
database = "demo"
table = "readings"
columns = ["device_id", "Device_ID"]
"#,
        )
        .expect("valid config shape");
        assert!(Settings::from_config(&config).is_err());
    }

    #[test]
    fn given_empty_columns_when_resolved_should_fail() {
        let config: IotdbSinkConfig = toml::from_str(
            r#"
url = "http://localhost:18080"
database = "demo"
table = "readings"
columns = []
"#,
        )
        .expect("valid config shape");
        assert!(Settings::from_config(&config).is_err());
    }

    #[test]
    fn given_invalid_urls_when_resolved_should_fail() {
        assert!(settings_for("ftp://localhost:18080", "").is_err());
        assert!(settings_for("http://user:secret@localhost:18080", "").is_err());
        assert!(settings_for("http://localhost:18080?token=x", "").is_err());
    }

    #[test]
    fn given_ca_certificate_with_http_url_when_resolved_should_fail() {
        assert!(settings_for("http://localhost:18080", "tls_ca_cert_path = \"ca.pem\"\n").is_err());
    }

    #[test]
    fn given_password_when_debugged_should_redact_it() {
        let config = parse("password = \"secret-password\"\n").expect("valid config");
        let rendered = format!("{config:?}");
        assert!(!rendered.contains("secret-password"));
        assert!(rendered.contains("[REDACTED]"));
    }
}
