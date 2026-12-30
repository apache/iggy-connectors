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
use std::sync::Arc;
use std::time::Duration;

use iggy_connector_sdk::Error;
use iggy_connector_sdk::retry::retry_backoff;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;

use crate::stream::{DESTRUCTIVE_DDL, DdlPolicy};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_POLL_BUDGET: Duration = Duration::from_millis(500);
const DEFAULT_REATTACH_BACKOFF: Duration = Duration::from_secs(5);
const DEFAULT_MAX_BATCH_EVENTS: usize = 1000;
const DEFAULT_MAX_REATTACH_ATTEMPTS: u32 = 5;
const SCHEMA_WILDCARD: &str = "*";
/// Oracle's documented limit for an `XStream` server name.
const MAX_SERVER_NAME_BYTES: usize = 30;

/// Connection, filtering and retry settings supplied by the runtime.
///
/// An unknown key fails `open`, because a misspelled `stop_on_destructive_ddl` would otherwise read as `false` and
/// forward a `TRUNCATE TABLE` without a word.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OracleSourceConfig {
    /// Easy Connect string, for example `dbhost:1521/ORCLCDB?connect_timeout=10`. The outbound server lives in the root of a CDB.
    /// Without a connect timeout, a connect to a listener that never answers waits without end.
    pub connect_string: String,
    /// Oracle account allowed to attach to the outbound server.
    pub username: String,
    /// Credentials for the Oracle session.
    pub password: SecretString,
    /// Name of the configured `XStream` outbound server, up to 30 bytes.
    pub outbound_server: String,
    /// Override for the Oracle client shared library location.
    pub oci_library_path: Option<String>,
    /// `OWNER.TABLE` names to forward. Empty or absent forwards everything the outbound server captures.
    pub tables: Option<Vec<String>>,
    /// Delay after a poll that returns neither rows nor a checkpoint.
    pub poll_interval: Option<String>,
    /// Time budget for receiving changes in one poll.
    pub poll_budget: Option<String>,
    /// Upper bound on change events drained per poll.
    pub max_batch_events: Option<usize>,
    /// Payload bytes at which a poll stops draining. The message that reaches it ends the batch, so a batch can exceed
    /// the value by that message. Absent means no byte limit.
    pub max_batch_bytes: Option<usize>,
    /// Delay before retrying a failed attachment.
    pub reattach_backoff: Option<String>,
    /// Upper bound of the exponential backoff that starts at `reattach_backoff`. Absent keeps the fixed pause.
    pub max_reattach_backoff: Option<String>,
    /// Consecutive failed attachments or receives before the source stops.
    pub max_reattach_attempts: Option<u32>,
    /// Resume from the server's own position when the saved position is below its processed low position. That
    /// skips every change in between, so it is off by default and the connector stops instead.
    pub allow_position_reset: Option<bool>,
    /// DDL commands that are not forwarded, for example `COMMENT`. Replaces the default list of `COMMENT`,
    /// `CREATE INDEX` and `GRANT OBJECT`. An empty list forwards every statement.
    pub ddl_skip: Option<Vec<String>>,
    /// Stop before a `TRUNCATE TABLE`, `DROP TABLE` or `RENAME` of a captured table. Off by default, which forwards them.
    pub stop_on_destructive_ddl: Option<bool>,
    /// Hex position of the one destructive statement that the connector forwards instead of stopping. The stop error
    /// names it. Remove the setting after the start, because the connector warns at every start while it is set.
    pub ddl_step_past: Option<String>,
    /// Enable per-batch diagnostics.
    pub verbose_logging: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub poll_interval: Duration,
    pub poll_budget: Duration,
    pub max_batch_events: usize,
    pub max_batch_bytes: Option<usize>,
    pub reattach_backoff: Duration,
    pub max_reattach_backoff: Option<Duration>,
    pub max_reattach_attempts: u32,
    pub allow_position_reset: bool,
    pub ddl: Arc<DdlPolicy>,
    pub verbose: bool,
}

impl Settings {
    /// Pause before retry number `retry`, counted from 1. Without a cap it is the fixed `reattach_backoff`. With a cap
    /// it doubles from `reattach_backoff` with jitter and never exceeds the cap.
    #[must_use]
    pub fn reattach_delay(&self, retry: u32) -> Duration {
        self.max_reattach_backoff
            .map_or(self.reattach_backoff, |cap| {
                retry_backoff(self.reattach_backoff, retry, cap)
            })
    }
}

impl OracleSourceConfig {
    /// Validates the connection and resolves defaults for polling and retries.
    ///
    /// # Errors
    /// Returns an error for missing credentials, invalid names, durations or limits.
    pub fn settings(&self) -> Result<Settings, Error> {
        if self.connect_string.trim().is_empty() {
            return Err(invalid("connect_string must not be empty"));
        }
        if self.username.trim().is_empty() {
            return Err(invalid("username must not be empty"));
        }
        if self.password.expose_secret().is_empty() {
            return Err(invalid("password must not be empty"));
        }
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
        if self.max_batch_bytes == Some(0) {
            return Err(invalid("max_batch_bytes must be greater than zero"));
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
        let poll_budget = duration(
            self.poll_budget.as_deref(),
            "poll_budget",
            DEFAULT_POLL_BUDGET,
        )?;
        if poll_budget.is_zero() {
            return Err(invalid("poll_budget must be greater than zero"));
        }
        let reattach_backoff = duration(
            self.reattach_backoff.as_deref(),
            "reattach_backoff",
            DEFAULT_REATTACH_BACKOFF,
        )?;
        let max_reattach_backoff = self
            .max_reattach_backoff
            .as_deref()
            .map(|text| parse_duration(text, "max_reattach_backoff"))
            .transpose()?;
        if let Some(cap) = max_reattach_backoff.filter(|cap| *cap < reattach_backoff) {
            return Err(invalid(&format!(
                "max_reattach_backoff {cap:?} must not be below reattach_backoff {reattach_backoff:?}"
            )));
        }
        Ok(Settings {
            poll_interval: duration(
                self.poll_interval.as_deref(),
                "poll_interval",
                DEFAULT_POLL_INTERVAL,
            )?,
            poll_budget,
            max_batch_events,
            max_batch_bytes: self.max_batch_bytes,
            reattach_backoff,
            max_reattach_backoff,
            max_reattach_attempts,
            allow_position_reset: self.allow_position_reset.unwrap_or(false),
            ddl: Arc::new(self.ddl_policy()?),
            verbose: self.verbose_logging.unwrap_or(false),
        })
    }

    fn ddl_policy(&self) -> Result<DdlPolicy, Error> {
        let stop = self.stop_on_destructive_ddl.unwrap_or(false);
        let step_past = self
            .ddl_step_past
            .as_deref()
            .map(|text| {
                hex::decode(text)
                    .ok()
                    .filter(|position| !position.is_empty())
                    .ok_or_else(|| {
                        invalid(&format!(
                            "ddl_step_past {text:?} must be the hex position that the stop error names"
                        ))
                    })
            })
            .transpose()?;
        if step_past.is_some() && !stop {
            return Err(invalid(
                "ddl_step_past has no effect without stop_on_destructive_ddl = true",
            ));
        }
        if let Some(entry) = self
            .ddl_skip
            .iter()
            .flatten()
            .find(|entry| entry.is_empty() || entry.trim() != entry.as_str())
        {
            return Err(invalid(&format!(
                "ddl_skip entry {entry:?} must not be empty and must not start or end with a space, it would match no statement"
            )));
        }
        let skipped_destructive = self
            .ddl_skip
            .iter()
            .flatten()
            .find(|command| stop && DESTRUCTIVE_DDL.contains(&command.to_uppercase().as_str()));
        if let Some(command) = skipped_destructive {
            return Err(invalid(&format!(
                "ddl_skip lists {command}, which stop_on_destructive_ddl stops at, so the statement would be skipped silently"
            )));
        }
        Ok(DdlPolicy::new(self.ddl_skip.as_deref(), stop, step_past))
    }
}

fn duration(raw: Option<&str>, name: &str, default: Duration) -> Result<Duration, Error> {
    raw.map_or(Ok(default), |text| parse_duration(text, name))
}

fn parse_duration(text: &str, name: &str) -> Result<Duration, Error> {
    humantime::Duration::from_str(text)
        .map(Duration::from)
        .map_err(|error| invalid(&format!("{name} {text:?}: {error}")))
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
    use crate::stream::HARMLESS_DDL;

    type Mutation = fn(&mut OracleSourceConfig);

    fn config() -> OracleSourceConfig {
        OracleSourceConfig {
            connect_string: "localhost:1521/ORCLCDB".to_owned(),
            username: "c##xstrmadmin".to_owned(),
            password: SecretString::from("secret".to_owned()),
            outbound_server: "IGGY_XOUT".to_owned(),
            oci_library_path: None,
            tables: None,
            poll_interval: None,
            poll_budget: None,
            max_batch_events: None,
            max_batch_bytes: None,
            reattach_backoff: None,
            max_reattach_backoff: None,
            max_reattach_attempts: None,
            allow_position_reset: None,
            ddl_skip: None,
            stop_on_destructive_ddl: None,
            ddl_step_past: None,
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
    fn given_no_backoff_cap_when_asking_for_delays_should_return_the_fixed_pause() {
        let settings = config().settings().expect("settings");
        assert_eq!(settings.max_reattach_backoff, None);
        for retry in [1, 2, 10, u32::MAX] {
            assert_eq!(settings.reattach_delay(retry), DEFAULT_REATTACH_BACKOFF);
        }
    }

    #[test]
    fn given_backoff_cap_when_asking_for_delays_should_double_with_jitter_and_stay_under_the_cap() {
        let mut config = config();
        config.reattach_backoff = Some("100ms".to_owned());
        config.max_reattach_backoff = Some("1s".to_owned());
        let settings = config.settings().expect("settings");
        let window = |target_ms: u64| {
            Duration::from_millis(target_ms * 4 / 5)..=Duration::from_millis(target_ms * 6 / 5)
        };
        for _ in 0..50 {
            assert!(window(100).contains(&settings.reattach_delay(1)));
            assert!(window(200).contains(&settings.reattach_delay(2)));
            assert!(window(400).contains(&settings.reattach_delay(3)));
            for retry in [5, 6, 100, u32::MAX] {
                assert!(settings.reattach_delay(retry) <= Duration::from_secs(1));
            }
        }
    }

    #[test]
    fn given_backoff_cap_below_the_base_when_building_settings_should_name_both_fields() {
        let mut config = config();
        config.reattach_backoff = Some("2s".to_owned());
        config.max_reattach_backoff = Some("1s".to_owned());
        let error = config.settings().expect_err("cap below base").to_string();
        assert!(
            error.contains("max_reattach_backoff")
                && error.contains("reattach_backoff")
                && error.contains("1s")
                && error.contains("2s"),
            "{error}"
        );
        config.max_reattach_backoff = Some("soon".to_owned());
        let malformed = config.settings().expect_err("bad cap").to_string();
        assert!(malformed.contains("max_reattach_backoff"), "{malformed}");
    }

    #[test]
    fn given_byte_limit_when_building_settings_should_pass_it_on_and_reject_zero() {
        let mut config = config();
        assert_eq!(config.settings().expect("settings").max_batch_bytes, None);
        config.max_batch_bytes = Some(65_536);
        assert_eq!(
            config.settings().expect("settings").max_batch_bytes,
            Some(65_536)
        );
        config.max_batch_bytes = Some(0);
        let error = config.settings().expect_err("zero").to_string();
        assert!(error.contains("max_batch_bytes"), "{error}");
    }

    #[test]
    fn given_no_ddl_settings_when_building_settings_should_keep_the_default_policy() {
        let settings = config().settings().expect("settings");
        for harmless in HARMLESS_DDL {
            assert!(settings.ddl.skips(harmless));
        }
        assert!(!settings.ddl.skips("TRUNCATE TABLE"));
        assert_eq!(settings.ddl.step_past(), None);
    }

    #[test]
    fn given_ddl_settings_when_building_settings_should_apply_them() {
        let mut config = config();
        config.ddl_skip = Some(vec!["alter table".to_owned()]);
        config.stop_on_destructive_ddl = Some(true);
        config.ddl_step_past = Some("0aFF".to_owned());
        let settings = config.settings().expect("settings");
        assert!(settings.ddl.skips("ALTER TABLE"));
        assert!(!settings.ddl.skips("COMMENT"));
        assert_eq!(settings.ddl.step_past(), Some([0x0a, 0xff].as_slice()));
    }

    #[test]
    fn given_inconsistent_ddl_settings_when_building_settings_should_name_the_setting() {
        let rejected = |change: fn(&mut OracleSourceConfig), setting: &str| {
            let mut config = config();
            change(&mut config);
            let error = config.settings().expect_err(setting).to_string();
            assert!(error.contains(setting), "{error}");
        };
        rejected(
            |config| {
                config.stop_on_destructive_ddl = Some(true);
                config.ddl_step_past = Some("not hex".to_owned());
            },
            "ddl_step_past",
        );
        rejected(
            |config| {
                config.stop_on_destructive_ddl = Some(true);
                config.ddl_step_past = Some(String::new());
            },
            "ddl_step_past",
        );
        rejected(
            |config| config.ddl_step_past = Some("08".to_owned()),
            "stop_on_destructive_ddl",
        );
        rejected(
            |config| {
                config.stop_on_destructive_ddl = Some(true);
                config.ddl_skip = Some(vec!["drop table".to_owned()]);
            },
            "ddl_skip",
        );
        for entry in ["", " ", "comment ", " comment"] {
            let mut config = config();
            config.ddl_skip = Some(vec!["CREATE INDEX".to_owned(), entry.to_owned()]);
            let error = config.settings().expect_err("entry").to_string();
            assert!(error.contains("ddl_skip"), "{entry:?}: {error}");
        }
    }

    #[test]
    fn given_an_unknown_key_when_parsing_the_configuration_should_name_it() {
        let text = r#"{"connect_string":"h:1521/S","username":"u","password":"p","outbound_server":"X","stop_on_destructive_dll":true}"#;
        let error = serde_json::from_str::<OracleSourceConfig>(text)
            .expect_err("a misspelled key must be rejected")
            .to_string();
        assert!(error.contains("stop_on_destructive_dll"), "{error}");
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
        let _: Settings = config.settings().expect("valid entries");
    }

    #[test]
    fn given_invalid_values_when_building_settings_should_name_the_field() {
        let cases: [(&str, Mutation); 10] = [
            ("connect_string", |c| c.connect_string = " ".to_owned()),
            ("username", |c| c.username.clear()),
            ("password", |c| {
                c.password = SecretString::from(String::new());
            }),
            ("outbound_server", |c| c.outbound_server = "S".repeat(31)),
            ("outbound_server", |c| c.outbound_server.clear()),
            ("max_batch_events", |c| c.max_batch_events = Some(0)),
            ("max_reattach_attempts", |c| {
                c.max_reattach_attempts = Some(0);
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
