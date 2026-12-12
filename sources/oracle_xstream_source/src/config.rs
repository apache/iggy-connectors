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

use std::str::FromStr;
use std::time::Duration;

use iggy_connector_sdk::Error;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_POLL_BUDGET: Duration = Duration::from_millis(500);
const DEFAULT_REATTACH_BACKOFF: Duration = Duration::from_secs(5);
const DEFAULT_MAX_BATCH_EVENTS: usize = 1000;
const DEFAULT_MAX_REATTACH_ATTEMPTS: u32 = 5;
const SCHEMA_WILDCARD: &str = "*";
/// Oracle's documented limit for an XStream server name.
const MAX_SERVER_NAME_BYTES: usize = 30;

#[derive(Debug, Deserialize)]
pub struct OracleSourceConfig {
    /// Easy Connect string, for example `dbhost:1521/ORCLCDB`. The outbound server lives in the root of a CDB.
    pub connect_string: String,
    /// Required unless `external_auth` is true.
    pub username: Option<String>,
    /// Required unless `external_auth` is true.
    pub password: Option<SecretString>,
    /// Log in with the identity that the client takes from its wallet or TLS certificate, as set up in `sqlnet.ora`
    /// and the connect string. `username` and `password` must then be absent. It is explicit, so that a forgotten
    /// password cannot turn into an external login.
    pub external_auth: Option<bool>,
    pub outbound_server: String,
    pub oci_library_path: Option<String>,
    /// `OWNER.TABLE` names to forward. Empty or absent forwards everything the outbound server captures.
    pub tables: Option<Vec<String>>,
    pub poll_interval: Option<String>,
    pub poll_budget: Option<String>,
    pub max_batch_events: Option<usize>,
    pub reattach_backoff: Option<String>,
    pub max_reattach_attempts: Option<u32>,
    /// Resume from the server's own position when the saved position is below its processed low position. That
    /// skips every change in between, so it is off by default and the connector stops instead.
    pub allow_position_reset: Option<bool>,
    pub verbose_logging: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub poll_interval: Duration,
    pub poll_budget: Duration,
    pub max_batch_events: usize,
    pub reattach_backoff: Duration,
    pub max_reattach_attempts: u32,
    pub allow_position_reset: bool,
    pub verbose: bool,
}

impl OracleSourceConfig {
    pub fn uses_external_auth(&self) -> bool {
        self.external_auth.unwrap_or(false)
    }

    fn validate_credentials(&self) -> Result<(), Error> {
        let username = self.username.as_deref().unwrap_or_default();
        let password = self
            .password
            .as_ref()
            .map_or("", |password| password.expose_secret());
        if self.uses_external_auth() {
            if !username.trim().is_empty() || !password.is_empty() {
                return Err(invalid(
                    "external_auth = true needs username and password to be absent, the client takes the identity \
                     from the wallet",
                ));
            }
            return Ok(());
        }
        if username.trim().is_empty() {
            return Err(invalid("username must not be empty"));
        }
        if password.is_empty() {
            return Err(invalid("password must not be empty"));
        }
        Ok(())
    }

    pub fn settings(&self) -> Result<Settings, Error> {
        if self.connect_string.trim().is_empty() {
            return Err(invalid("connect_string must not be empty"));
        }
        self.validate_credentials()?;
        let server_bytes = self.outbound_server.len();
        if server_bytes == 0 || server_bytes > MAX_SERVER_NAME_BYTES {
            return Err(invalid(&format!(
                "outbound_server must be 1 to {MAX_SERVER_NAME_BYTES} bytes, got {server_bytes}"
            )));
        }
        let max_batch_events = self.max_batch_events.unwrap_or(DEFAULT_MAX_BATCH_EVENTS);
        if max_batch_events == 0 {
            return Err(invalid("max_batch_events must be greater than zero"));
        }
        if let Some(tables) = &self.tables {
            tables
                .iter()
                .try_for_each(|entry| validate_table_entry(entry))?;
        }
        let max_reattach_attempts = self
            .max_reattach_attempts
            .unwrap_or(DEFAULT_MAX_REATTACH_ATTEMPTS);
        if max_reattach_attempts == 0 {
            return Err(invalid("max_reattach_attempts must be greater than zero"));
        }
        let poll_budget = duration(&self.poll_budget, "poll_budget", DEFAULT_POLL_BUDGET)?;
        if poll_budget.is_zero() {
            return Err(invalid("poll_budget must be greater than zero"));
        }
        Ok(Settings {
            poll_interval: duration(&self.poll_interval, "poll_interval", DEFAULT_POLL_INTERVAL)?,
            poll_budget,
            max_batch_events,
            reattach_backoff: duration(
                &self.reattach_backoff,
                "reattach_backoff",
                DEFAULT_REATTACH_BACKOFF,
            )?,
            max_reattach_attempts,
            allow_position_reset: self.allow_position_reset.unwrap_or(false),
            verbose: self.verbose_logging.unwrap_or(false),
        })
    }
}

fn duration(raw: &Option<String>, name: &str, default: Duration) -> Result<Duration, Error> {
    match raw {
        None => Ok(default),
        Some(text) => humantime::Duration::from_str(text)
            .map(Duration::from)
            .map_err(|error| invalid(&format!("{name} {text:?}: {error}"))),
    }
}

/// An entry that matches no `OWNER.TABLE` would skip its rows silently while the checkpoint moves past them.
fn validate_table_entry(entry: &str) -> Result<(), Error> {
    let valid = !entry.chars().any(|c| c.is_whitespace() || c == '"')
        && entry.split_once('.').is_some_and(|(owner, name)| {
            !owner.is_empty()
                && !owner.contains(SCHEMA_WILDCARD)
                && !name.is_empty()
                && !name.contains('.')
                && (name == SCHEMA_WILDCARD || !name.contains(SCHEMA_WILDCARD))
        });
    if valid {
        Ok(())
    } else {
        Err(invalid(&format!(
            "tables entry {entry:?} must be OWNER.TABLE or OWNER.* without quotes"
        )))
    }
}

fn invalid(reason: &str) -> Error {
    Error::InvalidConfigValue(reason.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    type Mutation = fn(&mut OracleSourceConfig);

    fn config() -> OracleSourceConfig {
        OracleSourceConfig {
            connect_string: "localhost:1521/ORCLCDB".to_owned(),
            username: Some("c##xstrmadmin".to_owned()),
            password: Some(SecretString::from("secret".to_owned())),
            external_auth: None,
            outbound_server: "IGGY_XOUT".to_owned(),
            oci_library_path: None,
            tables: None,
            poll_interval: None,
            poll_budget: None,
            max_batch_events: None,
            reattach_backoff: None,
            max_reattach_attempts: None,
            allow_position_reset: None,
            verbose_logging: None,
        }
    }

    #[test]
    fn given_minimal_config_when_building_settings_should_use_defaults() {
        let settings = config().settings().expect("settings");
        assert_eq!(settings.poll_interval, DEFAULT_POLL_INTERVAL);
        assert_eq!(settings.max_batch_events, DEFAULT_MAX_BATCH_EVENTS);
        assert_eq!(
            settings.max_reattach_attempts,
            DEFAULT_MAX_REATTACH_ATTEMPTS
        );
        assert!(!settings.verbose);
        assert!(!settings.allow_position_reset);
    }

    #[test]
    fn given_overrides_when_building_settings_should_parse_humantime_durations() {
        let mut config = config();
        config.poll_interval = Some("250ms".to_owned());
        config.reattach_backoff = Some("2s".to_owned());
        let settings = config.settings().expect("settings");
        assert_eq!(settings.poll_interval, Duration::from_millis(250));
        assert_eq!(settings.reattach_backoff, Duration::from_secs(2));
    }

    #[test]
    fn given_malformed_table_entries_when_building_settings_should_reject_each() {
        for entry in [
            " APP.T",
            "APP.T ",
            "APP. T",
            "APP .T",
            "APP.T.X",
            "APP.*.X",
            ".T",
            "APP.",
            "*",
            "APP.T*",
            "AP*.T",
            "APP",
            "\"APP\".\"orders\"",
            "APP.\"orders\"",
        ] {
            let mut config = config();
            config.tables = Some(vec![entry.to_owned()]);
            assert!(config.settings().is_err(), "{entry:?} must be rejected");
        }
        let mut config = config();
        config.tables = Some(vec!["APP.T".to_owned(), "app.*".to_owned()]);
        config.settings().expect("valid entries");
    }

    #[test]
    fn given_external_auth_without_credentials_when_building_settings_should_succeed() {
        let mut config = config();
        config.external_auth = Some(true);
        config.username = None;
        config.password = None;
        config.settings().expect("valid external login");
        assert!(config.uses_external_auth());
    }

    #[test]
    fn given_external_auth_with_a_credential_when_building_settings_should_name_the_field() {
        let mut with_both = config();
        with_both.external_auth = Some(true);
        let mut with_username = config();
        with_username.external_auth = Some(true);
        with_username.password = None;
        let mut with_password = config();
        with_password.external_auth = Some(true);
        with_password.username = None;
        for config in [with_both, with_username, with_password] {
            let error = config.settings().expect_err("must be rejected").to_string();
            assert!(
                error.contains("external_auth = true needs username and password to be absent"),
                "{error}"
            );
        }
    }

    #[test]
    fn given_an_old_config_without_external_auth_when_deserializing_should_use_a_password_login() {
        let config: OracleSourceConfig = serde_json::from_value(serde_json::json!({
            "connect_string": "localhost:1521/ORCLCDB",
            "username": "c##xstrmadmin",
            "password": "secret",
            "outbound_server": "IGGY_XOUT",
        }))
        .expect("an existing configuration still loads");
        config.settings().expect("valid");
        assert!(!config.uses_external_auth());
    }

    #[test]
    fn given_a_wallet_config_without_credential_keys_when_deserializing_should_load() {
        let config: OracleSourceConfig = serde_json::from_value(serde_json::json!({
            "connect_string": "tcps://dbhost:1522/ORCLCDB?wallet_location=\"/opt/wallet\"",
            "external_auth": true,
            "outbound_server": "IGGY_XOUT",
        }))
        .expect("keys absent");
        config.settings().expect("valid");
    }

    #[test]
    fn given_invalid_values_when_building_settings_should_name_the_field() {
        let cases: [(&str, Mutation); 12] = [
            ("connect_string", |c| c.connect_string = " ".to_owned()),
            ("username", |c| c.username = Some(String::new())),
            ("username", |c| c.username = None),
            ("password", |c| {
                c.password = Some(SecretString::from(String::new()))
            }),
            ("password", |c| c.password = None),
            ("outbound_server", |c| c.outbound_server = "S".repeat(31)),
            ("outbound_server", |c| c.outbound_server.clear()),
            ("max_batch_events", |c| c.max_batch_events = Some(0)),
            ("max_reattach_attempts", |c| {
                c.max_reattach_attempts = Some(0)
            }),
            ("poll_budget", |c| c.poll_budget = Some("soon".to_owned())),
            ("poll_budget", |c| c.poll_budget = Some("0s".to_owned())),
            ("tables", |c| c.tables = Some(vec!["ORDERS".to_owned()])),
        ];
        for (field, mutate) in cases {
            let mut config = config();
            mutate(&mut config);
            let error = config.settings().expect_err("must be rejected");
            assert!(
                matches!(&error, Error::InvalidConfigValue(reason) if reason.contains(field)),
                "{field}: {error:?}"
            );
        }
    }
}
