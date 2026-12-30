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

use iggy_connector_sdk::Error;
use scylla::statement::Consistency;
use secrecy::SecretString;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

const DEFAULT_BATCH_SIZE: NonZeroUsize = NonZeroUsize::new(100).unwrap();
const DEFAULT_MAX_RETRIES: NonZeroU32 = NonZeroU32::new(3).unwrap();
const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Connection, destination and write options for the Cassandra sink.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawCassandraSinkConfig")]
pub struct CassandraSinkConfig {
    /// Contact points as `host:port`. The driver discovers the other nodes.
    pub hosts: Hosts,
    /// Keyspace of the destination table.
    pub keyspace: CqlName,
    /// Destination table. It must exist before the sink opens.
    pub table: CqlName,
    /// Datacenter whose nodes receive the writes first.
    pub local_datacenter: Option<String>,
    /// Username and password for password authentication.
    pub credentials: Option<Credentials>,
    /// Consistency level of every write. Defaults to `local_quorum`.
    pub consistency: WriteConsistency,
    /// CA certificate in PEM format. When set, the sink connects with TLS.
    pub tls_ca_file: Option<PathBuf>,
    /// Messages written concurrently, as one chunk. Defaults to 100.
    pub batch_size: NonZeroUsize,
    /// Attempts per message, including the first. Defaults to 3.
    pub max_retries: NonZeroU32,
    /// Delay before the first retry. Defaults to one second.
    pub retry_delay: Duration,
    /// Log each call's write count at info level instead of debug. Defaults to false.
    pub verbose_logging: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCassandraSinkConfig {
    hosts: Hosts,
    keyspace: CqlName,
    table: CqlName,
    local_datacenter: Option<String>,
    username: Option<String>,
    #[serde(default, deserialize_with = "deserialize_password")]
    password: Option<SecretString>,
    consistency: Option<WriteConsistency>,
    tls_ca_file: Option<PathBuf>,
    batch_size: Option<NonZeroUsize>,
    max_retries: Option<NonZeroU32>,
    retry_delay: Option<String>,
    verbose_logging: Option<bool>,
}

impl TryFrom<RawCassandraSinkConfig> for CassandraSinkConfig {
    type Error = Error;

    fn try_from(raw: RawCassandraSinkConfig) -> Result<Self, Error> {
        let credentials = match (raw.username, raw.password) {
            (Some(username), Some(password)) => Some(Credentials { username, password }),
            (None, None) => None,
            (Some(_), None) | (None, Some(_)) => {
                return Err(Error::InvalidConfigValue(
                    "Cassandra username and password must be set together".to_owned(),
                ));
            }
        };
        let retry_delay = match raw.retry_delay {
            Some(delay) => humantime::parse_duration(&delay).map_err(|error| {
                Error::InvalidConfigValue(format!(
                    "Invalid Cassandra retry_delay '{delay}': {error}"
                ))
            })?,
            None => DEFAULT_RETRY_DELAY,
        };

        Ok(Self {
            hosts: raw.hosts,
            keyspace: raw.keyspace,
            table: raw.table,
            local_datacenter: raw.local_datacenter,
            credentials,
            consistency: raw.consistency.unwrap_or_default(),
            tls_ca_file: raw.tls_ca_file,
            batch_size: raw.batch_size.unwrap_or(DEFAULT_BATCH_SIZE),
            max_retries: raw.max_retries.unwrap_or(DEFAULT_MAX_RETRIES),
            retry_delay,
            verbose_logging: raw.verbose_logging.unwrap_or(false),
        })
    }
}

/// The runtime turns an environment value that reads as a number, a boolean or a bracketed list
/// into that JSON type, and serde's type error quotes the value it rejects, which the SDK logs.
/// The error here leaves the value out.
fn deserialize_password<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SecretString>, D::Error> {
    Option::<String>::deserialize(deserializer)
        .map(|password| password.map(SecretString::from))
        .map_err(|_| D::Error::custom("Cassandra password must be a string"))
}

/// One or more contact points, each as `host:port`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "Vec<String>")]
pub struct Hosts(Vec<String>);

impl TryFrom<Vec<String>> for Hosts {
    type Error = Error;

    fn try_from(hosts: Vec<String>) -> Result<Self, Error> {
        if hosts.is_empty() {
            return Err(Error::InvalidConfigValue(
                "Cassandra hosts must list at least one contact point".to_owned(),
            ));
        }

        Ok(Self(hosts))
    }
}

impl Hosts {
    /// The contact points as configured.
    #[must_use]
    pub fn as_slice(&self) -> &[String] {
        &self.0
    }
}

/// A keyspace or table name that is safe to write into CQL text without quotes.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct CqlName(String);

impl TryFrom<String> for CqlName {
    type Error = Error;

    fn try_from(name: String) -> Result<Self, Error> {
        let mut chars = name.chars();
        let plain = chars
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic())
            && chars.all(|next| next.is_ascii_alphanumeric() || next == '_');
        if !plain {
            return Err(Error::InvalidConfigValue(format!(
                "Cassandra keyspace and table must start with an ASCII letter and contain only \
                 ASCII letters, digits and underscores, got '{name}'"
            )));
        }

        Ok(Self(name))
    }
}

impl CqlName {
    /// The name as configured.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Credentials for Cassandra password authentication.
#[derive(Debug, Clone)]
pub struct Credentials {
    /// Login role.
    pub username: String,
    /// Password of the role.
    pub password: SecretString,
}

/// Consistency levels that apply to writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteConsistency {
    /// One node or a hint has the write.
    Any,
    /// One replica.
    One,
    /// Two replicas.
    Two,
    /// Three replicas.
    Three,
    /// A majority of all replicas.
    Quorum,
    /// Every replica.
    All,
    /// A majority of the replicas in the local datacenter.
    #[default]
    LocalQuorum,
    /// A majority of the replicas in each datacenter.
    EachQuorum,
    /// One replica in the local datacenter.
    LocalOne,
}

impl From<WriteConsistency> for Consistency {
    fn from(level: WriteConsistency) -> Self {
        match level {
            WriteConsistency::Any => Self::Any,
            WriteConsistency::One => Self::One,
            WriteConsistency::Two => Self::Two,
            WriteConsistency::Three => Self::Three,
            WriteConsistency::Quorum => Self::Quorum,
            WriteConsistency::All => Self::All,
            WriteConsistency::LocalQuorum => Self::LocalQuorum,
            WriteConsistency::EachQuorum => Self::EachQuorum,
            WriteConsistency::LocalOne => Self::LocalOne,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::ExposeSecret;
    use serde_json::{Value, json};
    use std::path::Path;

    const EMPTY_HOSTS: &str = "Cassandra hosts must list at least one contact point";
    const UNPLAIN_NAME: &str = "Invalid config value: Cassandra keyspace and table must start with \
                                an ASCII letter and contain only ASCII letters, digits and underscores";
    const UNPAIRED_CREDENTIALS: &str =
        "Invalid config value: Cassandra username and password must be set together";

    fn minimal() -> Value {
        json!({"hosts": ["127.0.0.1:9042"], "keyspace": "iot", "table": "readings"})
    }

    fn with(key: &str, value: Value) -> Value {
        let mut config = minimal();
        config[key] = value;
        config
    }

    fn parse(config: Value) -> Result<CassandraSinkConfig, serde_json::Error> {
        serde_json::from_value(config)
    }

    fn parse_error(config: Value) -> String {
        parse(config).unwrap_err().to_string()
    }

    #[test]
    fn given_minimal_config_when_parsing_should_apply_defaults() {
        let input = minimal();

        let config = parse(input).unwrap();

        assert_eq!(config.hosts.as_slice(), ["127.0.0.1:9042"]);
        assert_eq!(config.keyspace.as_str(), "iot");
        assert_eq!(config.table.as_str(), "readings");
        assert_eq!(config.local_datacenter, None);
        assert!(config.credentials.is_none());
        assert_eq!(config.consistency, WriteConsistency::LocalQuorum);
        assert_eq!(config.tls_ca_file, None);
        assert_eq!(config.batch_size.get(), 100);
        assert_eq!(config.max_retries.get(), 3);
        assert_eq!(config.retry_delay, Duration::from_secs(1));
        assert!(!config.verbose_logging);
    }

    #[test]
    fn given_every_optional_key_when_parsing_should_keep_the_values() {
        let input = json!({
            "hosts": ["10.0.0.1:9042", "10.0.0.2:9042"],
            "keyspace": "iot",
            "table": "readings",
            "local_datacenter": "dc1",
            "username": "iggy",
            "password": "hunter2",
            "consistency": "local_one",
            "tls_ca_file": "/etc/cassandra/ca.pem",
            "batch_size": 10,
            "max_retries": 5,
            "retry_delay": "250ms",
            "verbose_logging": true
        });

        let config = parse(input).unwrap();

        assert_eq!(config.hosts.as_slice(), ["10.0.0.1:9042", "10.0.0.2:9042"]);
        assert_eq!(config.local_datacenter.as_deref(), Some("dc1"));
        let credentials = config.credentials.as_ref().unwrap();
        assert_eq!(credentials.username, "iggy");
        assert_eq!(credentials.password.expose_secret(), "hunter2");
        assert_eq!(config.consistency, WriteConsistency::LocalOne);
        assert_eq!(
            config.tls_ca_file.as_deref(),
            Some(Path::new("/etc/cassandra/ca.pem"))
        );
        assert_eq!(config.batch_size.get(), 10);
        assert_eq!(config.max_retries.get(), 5);
        assert_eq!(config.retry_delay, Duration::from_millis(250));
        assert!(config.verbose_logging);
    }

    #[test]
    fn given_unsafe_table_name_when_parsing_should_reject() {
        let names = [
            "read;ings",
            "iot.readings",
            "1readings",
            "",
            "read\"ings",
            "_readings",
        ];

        for name in names {
            let error = parse_error(with("table", json!(name)));

            assert_eq!(error, format!("{UNPLAIN_NAME}, got '{name}'"));
        }
    }

    #[test]
    fn given_unsafe_keyspace_name_when_parsing_should_reject() {
        let input = with("keyspace", json!("iot; DROP KEYSPACE iot"));

        let error = parse_error(input);

        assert_eq!(
            error,
            format!("{UNPLAIN_NAME}, got 'iot; DROP KEYSPACE iot'")
        );
    }

    #[test]
    fn given_plain_names_when_parsing_should_accept() {
        let names = ["readings_2", "Readings", "r"];

        for name in names {
            let config = parse(with("table", json!(name))).unwrap();

            assert_eq!(config.table.as_str(), name);
        }
    }

    #[test]
    fn given_username_without_password_when_parsing_should_reject() {
        let input = with("username", json!("iggy"));

        let error = parse_error(input);

        assert_eq!(error, UNPAIRED_CREDENTIALS);
    }

    #[test]
    fn given_password_without_username_when_parsing_should_reject() {
        let input = with("password", json!("hunter2"));

        let error = parse_error(input);

        assert_eq!(error, UNPAIRED_CREDENTIALS);
    }

    #[test]
    fn given_password_that_is_not_a_string_when_parsing_should_reject_without_the_value() {
        let passwords = [
            json!(918_273_645),
            json!(-918_273_645),
            json!(9182.7365),
            json!(true),
            json!(["918273645"]),
        ];

        for password in passwords {
            let mut input = with("username", json!("iggy"));
            input["password"] = password;

            let error = parse_error(input);

            assert_eq!(error, "Cassandra password must be a string");
        }
    }

    #[test]
    fn given_credentials_when_debug_formatting_should_hide_password() {
        let mut input = with("username", json!("iggy"));
        input["password"] = json!("hunter2");
        let config = parse(input).unwrap();

        let debug = format!("{config:?}");

        assert!(!debug.contains("hunter2"), "{debug}");
    }

    #[test]
    fn given_serial_consistency_when_parsing_should_reject() {
        let levels = ["serial", "local_serial"];

        for level in levels {
            let error = parse_error(with("consistency", json!(level)));

            assert!(
                error.starts_with(&format!("unknown variant `{level}`")),
                "{error}"
            );
        }
    }

    #[test]
    fn given_each_consistency_when_converting_should_select_the_same_driver_level() {
        let cases = [
            ("any", Consistency::Any),
            ("one", Consistency::One),
            ("two", Consistency::Two),
            ("three", Consistency::Three),
            ("quorum", Consistency::Quorum),
            ("all", Consistency::All),
            ("local_quorum", Consistency::LocalQuorum),
            ("each_quorum", Consistency::EachQuorum),
            ("local_one", Consistency::LocalOne),
        ];

        for (level, expected) in cases {
            let config = parse(with("consistency", json!(level))).unwrap();

            assert_eq!(Consistency::from(config.consistency), expected, "{level}");
        }
    }

    #[test]
    fn given_empty_hosts_when_parsing_should_reject() {
        let input = with("hosts", json!([]));

        let error = parse_error(input);

        assert_eq!(error, format!("Invalid config value: {EMPTY_HOSTS}"));
    }

    #[test]
    fn given_empty_host_list_when_converting_should_reject() {
        let hosts = Vec::new();

        let result = Hosts::try_from(hosts);

        assert_eq!(
            result,
            Err(Error::InvalidConfigValue(EMPTY_HOSTS.to_owned()))
        );
    }

    #[test]
    fn given_zero_batch_size_when_parsing_should_reject() {
        let input = with("batch_size", json!(0));

        let error = parse_error(input);

        assert!(error.starts_with("invalid value: integer `0`"), "{error}");
    }

    #[test]
    fn given_batch_size_of_one_when_parsing_should_accept() {
        let input = with("batch_size", json!(1));

        let config = parse(input).unwrap();

        assert_eq!(config.batch_size.get(), 1);
    }

    #[test]
    fn given_zero_max_retries_when_parsing_should_reject() {
        let input = with("max_retries", json!(0));

        let error = parse_error(input);

        assert!(error.starts_with("invalid value: integer `0`"), "{error}");
    }

    #[test]
    fn given_max_retries_of_one_when_parsing_should_accept() {
        let input = with("max_retries", json!(1));

        let config = parse(input).unwrap();

        assert_eq!(config.max_retries.get(), 1);
    }

    #[test]
    fn given_unparsable_retry_delay_when_parsing_should_reject() {
        let input = with("retry_delay", json!("soon"));

        let error = parse_error(input);

        assert!(
            error.starts_with("Invalid config value: Invalid Cassandra retry_delay 'soon': "),
            "{error}"
        );
    }

    #[test]
    fn given_unknown_key_when_parsing_should_reject() {
        let input = with("partition_key", json!("device"));

        let error = parse_error(input);

        assert!(
            error.starts_with("unknown field `partition_key`"),
            "{error}"
        );
    }
}
