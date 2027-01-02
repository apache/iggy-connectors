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

//! MQTT sink plugin: converts Iggy batches into MQTT publications.
//!
//! The runtime owns polling and offset commits. This crate owns the broker
//! connection, publication acknowledgement, retry policy, and topic mapping.

mod driver;
mod routing;

use async_trait::async_trait;
use humantime::Duration as HumanDuration;
use iggy_connector_sdk::retry::retry_backoff;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use rumqttc_v4::QoS as MqttQos;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::{
    str::FromStr,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};
use url::Url;
use uuid::Uuid;

use driver::{
    MqttDriver, MqttDriverConnectOptions, PublishWindowProgress, PublishWindowState,
    validate_tls_config,
};
use routing::{
    DEFAULT_TOPIC_TEMPLATE, PreparedPublication, PublicationOptions, prepare_batch_topic,
    prepare_publication_with_batch_topic, validate_topic, validate_topic_template,
};

/// MQTT protocol version used by the sink.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MqttProtocol {
    #[serde(rename = "mqtt311")]
    /// MQTT 3.1.1.
    Mqtt311,
    #[default]
    #[serde(rename = "mqtt5")]
    /// MQTT 5.
    Mqtt5,
}

impl std::fmt::Display for MqttProtocol {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Mqtt311 => "mqtt311",
            Self::Mqtt5 => "mqtt5",
        })
    }
}

/// Topic routing mode used by the sink.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TopicMode {
    #[default]
    /// Use one configured topic.
    Static,
    /// Build the topic from a template.
    Template,
    /// Select a topic for each publication.
    Dynamic,
}

sink_connector!(MqttSink);

const CONNECTOR_NAME: &str = "MQTT sink";
const DEFAULT_KEEP_ALIVE: u16 = 30;
const DEFAULT_PUBLISH_TIMEOUT: Duration = Duration::from_secs(30);
struct ValidatedConfig {
    use_tls: bool,
    keep_alive: u16,
    publish_timeout: Duration,
    shutdown_timeout: Duration,
    retry_delay: Duration,
    max_retry_delay: Duration,
    qos: MqttQos,
}
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(1);
const DEFAULT_MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
const DEFAULT_TOPIC: &str = "iggy.messages";
const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_REQUEST_CAPACITY: usize = 32;
const DEFAULT_MAX_IN_FLIGHT: usize = 10;
const DEFAULT_SESSION_EXPIRY_INTERVAL: u32 = 3600;
const DEFAULT_MAX_PACKET_SIZE: usize = 1024 * 1024;
// One control byte and four Remaining Length bytes precede the largest MQTT packet body.
const MAX_MQTT_PACKET_SIZE: usize = 1 + 4 + 268_435_455;
const MAX_PUBLISH_TIMEOUT: Duration = Duration::from_hours(1);

const MAX_KEEP_ALIVE: Duration = Duration::from_secs(u16::MAX as u64);
const GENERATED_CLIENT_ID_PREFIX: &str = "iggymqttsink";
const GENERATED_CLIENT_ID_LENGTH: usize = 23;

/// Configuration for the MQTT sink.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttSinkConfig {
    /// MQTT broker URL. Use `mqtt://` or `tcp://` for plain TCP (default port 1883).
    /// Use `mqtts://` or `ssl://` for TLS.
    pub broker_url: String,
    /// Allow at-least-once delivery to skip and log records that MQTT cannot accept.
    #[serde(default)]
    pub skip_undeliverable_records: bool,
    /// MQTT protocol version used for the connection.
    #[serde(default)]
    pub protocol: MqttProtocol,
    /// Explicit broker client ID. A connector-specific ID is generated when absent.
    pub client_id: Option<String>,
    /// Broker username, which must be paired with `password`.
    pub username: Option<String>,
    /// Broker password, kept secret in memory and hidden from debug output.
    pub password: Option<SecretString>,
    /// CA and client-authentication material for TLS connections.
    #[serde(default)]
    pub tls: Option<MqttTlsConfig>,
    /// Whether the broker should discard the previous session on connect.
    #[serde(default = "default_clean_start")]
    pub clean_start: bool,
    /// MQTT 5 session expiry interval in seconds.
    #[serde(default = "default_session_expiry_interval")]
    pub session_expiry_interval: Option<u32>,
    /// Topic used when `topic_mode` is `static`.
    #[serde(default = "default_topic")]
    pub topic: Option<String>,
    /// Selects static, template, or per-message topic routing.
    #[serde(default)]
    pub topic_mode: TopicMode,
    /// Topic template used by template routing and as the dynamic fallback.
    pub topic_template: Option<String>,
    /// Topic template used when dynamic routing has no topic.
    pub fallback_topic: Option<String>,
    /// Quality of service used for published messages.
    #[serde(default = "default_qos")]
    pub qos: u8,
    /// Whether published messages are retained by the broker.
    #[serde(default)]
    pub retain: bool,
    /// MQTT keep-alive interval.
    pub keep_alive: Option<String>,
    /// Capacity of rumqttc's request channel.
    pub request_capacity: Option<usize>,
    /// Maximum time to wait for message acknowledgements.
    pub publish_timeout: Option<String>,
    /// Maximum time for MQTT disconnect cleanup after the active batch finishes.
    pub shutdown_timeout: Option<String>,
    /// Number of retries after the initial connection or publish attempt.
    pub max_retries: Option<u32>,
    /// Delay before the first retry.
    pub retry_delay: Option<String>,
    /// Maximum delay between retries.
    pub max_retry_delay: Option<String>,
    /// Maximum number of messages in flight at the broker.
    pub max_in_flight: Option<usize>,
    /// Maximum outgoing MQTT PUBLISH packet size in bytes, capped at the protocol limit.
    pub max_packet_size: Option<usize>,
    /// When true, logs the number of messages published in each successful batch at `info`.
    /// Otherwise, logs the count at `debug`.
    pub verbose_logging: Option<bool>,
}

/// Certificate and key paths for TLS connections.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttTlsConfig {
    /// PEM file that contains custom CA certificates.
    pub ca_file: Option<String>,
    /// PEM file that contains the client certificate.
    pub client_cert_file: Option<String>,
    /// PEM file that contains the client private key.
    pub client_key_file: Option<String>,
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde defaults must return the field type"
)]
const fn default_session_expiry_interval() -> Option<u32> {
    Some(DEFAULT_SESSION_EXPIRY_INTERVAL)
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "Serde defaults must return the field type"
)]
fn default_topic() -> Option<String> {
    Some(DEFAULT_TOPIC.to_string())
}

const fn default_qos() -> u8 {
    1
}

const fn default_clean_start() -> bool {
    true
}

#[derive(Debug)]
struct BrokerAddress {
    host: String,
    port: u16,
    use_tls: bool,
}

fn validate_broker_url(broker_url: &str) -> Result<BrokerAddress, Error> {
    if broker_url.trim().is_empty() {
        return Err(Error::InvalidConfigValue(
            "broker_url must not be empty".to_string(),
        ));
    }
    let url = Url::parse(broker_url)
        .map_err(|error| Error::InvalidConfigValue(format!("broker_url: {error}")))?;

    if !url.username().is_empty() || url.password().is_some() {
        return Err(Error::InvalidConfigValue(
            "broker_url must not contain credentials; configure username and password separately"
                .to_string(),
        ));
    }

    if url.query().is_some() {
        return Err(Error::InvalidConfigValue(
            "broker_url must not contain a query string. Set MQTT options in separate fields."
                .to_string(),
        ));
    }

    let use_tls = match url.scheme() {
        "mqtt" | "tcp" => false,
        "mqtts" | "ssl" => true,
        _ => {
            return Err(Error::InvalidConfigValue(
                "broker_url must use mqtt://, tcp://, mqtts://, or ssl://".to_string(),
            ));
        }
    };
    let host = url
        .host_str()
        .ok_or_else(|| Error::InvalidConfigValue("broker_url must contain a host".to_string()))?;
    if !matches!(url.path(), "" | "/") {
        return Err(Error::InvalidConfigValue(
            "broker_url must not contain a path other than /".to_string(),
        ));
    }
    if url.fragment().is_some() {
        return Err(Error::InvalidConfigValue(
            "broker_url must not contain a fragment".to_string(),
        ));
    }

    Ok(BrokerAddress {
        host: host.to_owned(),
        port: url.port().unwrap_or(if use_tls { 8883 } else { 1883 }),
        use_tls,
    })
}

/// Publishes Iggy messages to an MQTT broker.
#[derive(Debug)]
pub struct MqttSink {
    id: u32,
    config: MqttSinkConfig,
    broker_address: Result<BrokerAddress, Error>,
    validated_qos: Option<MqttQos>,
    at_least_once: bool,
    client_id: String,
    keep_alive: u16,
    publish_timeout: Duration,
    shutdown_timeout: Duration,
    retry_delay: Duration,
    max_retry_delay: Duration,
    max_retries: u32,
    request_capacity: usize,
    max_in_flight: Option<u16>,
    max_packet_size: usize,
    verbose: bool,
    tls_config: Option<driver::TlsClientConfig>,
    driver: Mutex<Option<MqttDriver>>,
    publish_lock: Arc<Mutex<()>>,
    messages_published: AtomicU64,
    publish_errors: AtomicU64,
    in_flight_publications: AtomicU64,
}

struct PublicationAccounting<'a> {
    sink: &'a MqttSink,
    confirmed: Vec<bool>,
    armed: bool,
}

struct WindowOutcomeAccounting<'a> {
    topic_metadata: &'a TopicMetadata,
    partition_id: u32,
    publications: &'a [PreparedPublication],
    confirmed: &'a mut [bool],
    skipped: &'a mut u64,
    window_indices: &'a [usize],
}

impl PublicationAccounting<'_> {
    fn validate_packet_sizes(
        &mut self,
        topic_metadata: &TopicMetadata,
        partition_id: u32,
        publications: &[PreparedPublication],
        skipped: &mut u64,
        max_packet_size: usize,
    ) -> Result<(), Error> {
        if max_packet_size >= self.sink.max_packet_size {
            return Ok(());
        }
        for (index, publication) in publications.iter().enumerate() {
            if self.confirmed[index] || publication.packet_size <= max_packet_size {
                continue;
            }
            self.sink.handle_undeliverable_record(
                topic_metadata,
                partition_id,
                publication.offset,
                format_args!(
                    "oversized packet: packet_size: {}, max_packet_size: {max_packet_size}",
                    publication.packet_size
                ),
            )?;
            self.confirmed[index] = true;
            *skipped += 1;
            let _: u64 = self
                .sink
                .in_flight_publications
                .fetch_sub(1, Ordering::Relaxed);
        }
        Ok(())
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PublicationAccounting<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.sink.finish_unconfirmed_publications(&self.confirmed);
        }
    }
}

impl MqttSink {
    /// Construct a sink with the given connector ID and configuration.
    pub fn new(id: u32, config: MqttSinkConfig) -> Self {
        let max_retries = config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES);
        let max_in_flight =
            u16::try_from(config.max_in_flight.unwrap_or(DEFAULT_MAX_IN_FLIGHT)).ok();
        let max_packet_size = config
            .max_packet_size
            .unwrap_or(DEFAULT_MAX_PACKET_SIZE)
            .min(MAX_MQTT_PACKET_SIZE);
        let client_id = config.client_id.clone().unwrap_or_else(generated_client_id);
        let validated_qos = rumqttc_v4::mqttbytes::qos(config.qos).ok();

        Self {
            id,
            verbose: config.verbose_logging.unwrap_or(false),
            request_capacity: config.request_capacity.unwrap_or(DEFAULT_REQUEST_CAPACITY),
            broker_address: validate_broker_url(&config.broker_url),
            config,
            validated_qos,
            at_least_once: false,
            client_id,
            keep_alive: DEFAULT_KEEP_ALIVE,
            publish_timeout: DEFAULT_PUBLISH_TIMEOUT,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            retry_delay: DEFAULT_RETRY_DELAY,
            max_retry_delay: DEFAULT_MAX_RETRY_DELAY,
            max_retries,
            max_in_flight,
            max_packet_size,
            tls_config: None,
            driver: Mutex::new(None),
            publish_lock: Arc::new(Mutex::new(())),
            messages_published: AtomicU64::new(0),
            publish_errors: AtomicU64::new(0),
            in_flight_publications: AtomicU64::new(0),
        }
    }

    fn qos(&self) -> Result<MqttQos, Error> {
        self.validated_qos.ok_or_else(|| {
            Error::InvalidConfigValue(format!(
                "qos {} is unsupported; expected 0, 1, or 2",
                self.config.qos
            ))
        })
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep related configuration checks together"
    )]
    fn validate_config(&self) -> Result<ValidatedConfig, Error> {
        let broker_address = self.broker_address.as_ref().map_err(Clone::clone)?;
        if self.config.username.is_some() != self.config.password.is_some() {
            return Err(Error::InvalidConfigValue(
                "username and password must be configured together".to_string(),
            ));
        }
        let username = self.config.username.as_deref().unwrap_or_default();
        for (field, length) in [
            ("client_id", self.client_id().len()),
            ("username", username.len()),
            (
                "password",
                self.config
                    .password
                    .as_ref()
                    .map_or(0, |password| password.expose_secret().len()),
            ),
        ] {
            if length > usize::from(u16::MAX) {
                return Err(Error::InvalidConfigValue(format!(
                    "{field} must not exceed {} bytes",
                    u16::MAX
                )));
            }
        }
        for (field, value) in [("client_id", self.client_id()), ("username", username)] {
            if value.contains('\0') {
                return Err(Error::InvalidConfigValue(format!(
                    "{field} must not contain a null character"
                )));
            }
        }
        validate_tls_config(broker_address.use_tls, self.config.tls.as_ref())?;
        let keep_alive = parse_duration(
            self.config.keep_alive.as_deref(),
            Duration::from_secs(u64::from(DEFAULT_KEEP_ALIVE)),
            "keep_alive",
        )?;
        let keep_alive = validate_keep_alive(self.config.protocol, keep_alive)?;
        let publish_timeout = parse_duration(
            self.config.publish_timeout.as_deref(),
            DEFAULT_PUBLISH_TIMEOUT,
            "publish_timeout",
        )?;
        validate_max_duration(publish_timeout, MAX_PUBLISH_TIMEOUT, "publish_timeout")?;
        let shutdown_timeout = parse_duration(
            self.config.shutdown_timeout.as_deref(),
            DEFAULT_SHUTDOWN_TIMEOUT,
            "shutdown_timeout",
        )?;
        if Instant::now().checked_add(shutdown_timeout).is_none() {
            return Err(Error::InvalidConfigValue(
                "shutdown_timeout is too large".to_string(),
            ));
        }
        let mut retry_delay = parse_duration(
            self.config.retry_delay.as_deref(),
            DEFAULT_RETRY_DELAY,
            "retry_delay",
        )?;
        let mut max_retry_delay = parse_duration(
            self.config.max_retry_delay.as_deref(),
            DEFAULT_MAX_RETRY_DELAY,
            "max_retry_delay",
        )?;
        let now = Instant::now();
        for (field, delay) in [
            ("retry_delay", retry_delay),
            ("max_retry_delay", max_retry_delay),
        ] {
            if now.checked_add(delay).is_none() {
                return Err(Error::InvalidConfigValue(format!("{field} is too large")));
            }
        }
        if retry_delay > max_retry_delay {
            warn!(
                "MQTT sink connector with ID {} retry_delay ({:?}) exceeds max_retry_delay ({:?}); swapping values",
                self.id, retry_delay, max_retry_delay
            );
            std::mem::swap(&mut retry_delay, &mut max_retry_delay);
        }
        let qos = self.qos()?;
        match self.config.topic_mode {
            TopicMode::Static => {
                if let Some(topic) = self.config.topic.as_deref() {
                    validate_topic(topic, "topic")?;
                }
            }
            TopicMode::Template => validate_topic_template(
                self.config
                    .topic_template
                    .as_deref()
                    .unwrap_or(DEFAULT_TOPIC_TEMPLATE),
                "topic_template",
            )?,
            TopicMode::Dynamic => {
                if let Some(fallback_topic) = self.config.fallback_topic.as_deref() {
                    validate_topic_template(fallback_topic, "fallback_topic")?;
                } else {
                    validate_topic_template(
                        self.config
                            .topic_template
                            .as_deref()
                            .unwrap_or(DEFAULT_TOPIC_TEMPLATE),
                        "topic_template",
                    )?;
                }
            }
        }
        if self.request_capacity == 0 {
            return Err(Error::InvalidConfigValue(
                "request_capacity must be greater than zero".to_string(),
            ));
        }
        if self.request_capacity > Semaphore::MAX_PERMITS {
            return Err(Error::InvalidConfigValue(format!(
                "request_capacity must not exceed {}",
                Semaphore::MAX_PERMITS
            )));
        }
        if self.max_packet_size == 0 {
            return Err(Error::InvalidConfigValue(
                "max_packet_size must be greater than zero".to_string(),
            ));
        }
        let max_in_flight = self.max_in_flight()?;
        if max_in_flight == 0 {
            return Err(Error::InvalidConfigValue(
                "max_in_flight must be greater than zero".to_string(),
            ));
        }
        if usize::from(max_in_flight) > self.request_capacity {
            return Err(Error::InvalidConfigValue(
                "max_in_flight must not exceed request_capacity".to_string(),
            ));
        }
        if !self.config.clean_start
            && self
                .config
                .client_id
                .as_deref()
                .is_none_or(|client_id| client_id.trim().is_empty())
        {
            return Err(Error::InvalidConfigValue(
                "client_id must be present and non-empty when clean_start is false".to_string(),
            ));
        }
        Ok(ValidatedConfig {
            use_tls: broker_address.use_tls,
            keep_alive,
            publish_timeout,
            shutdown_timeout,
            retry_delay,
            max_retry_delay,
            qos,
        })
    }

    fn client_id(&self) -> &str {
        &self.client_id
    }

    fn finish_unconfirmed_publications(&self, confirmed: &[bool]) {
        let unfinished = confirmed.iter().filter(|confirmed| !**confirmed).count() as u64;
        let _: u64 = self
            .in_flight_publications
            .fetch_sub(unfinished, Ordering::Relaxed);
        let _: u64 = self.publish_errors.fetch_add(unfinished, Ordering::Relaxed);
    }

    fn max_in_flight(&self) -> Result<u16, Error> {
        self.max_in_flight.ok_or_else(|| {
            Error::InvalidConfigValue(format!("max_in_flight must not exceed {}", u16::MAX))
        })
    }

    async fn connect_driver(&self) -> Result<MqttDriver, Error> {
        let broker_address = self.broker_address.as_ref().map_err(Clone::clone)?;
        MqttDriver::connect(MqttDriverConnectOptions {
            id: self.id,
            config: &self.config,
            host: &broker_address.host,
            port: broker_address.port,
            tls_config: self.tls_config.clone(),
            client_id: self.client_id().to_owned(),
            keep_alive: self.keep_alive,
            publish_timeout: self.publish_timeout,
            request_capacity: self.request_capacity,
            max_in_flight: self.max_in_flight()?,
            max_packet_size: self.max_packet_size,
            retry_delay: self.retry_delay,
            max_retry_delay: self.max_retry_delay,
        })
        .await
    }

    fn account_window_confirmations(
        &self,
        confirmed: &mut [bool],
        window_indices: &[usize],
        confirmed_indexes: impl IntoIterator<Item = usize>,
    ) {
        let mut newly_confirmed = 0;
        for local_index in confirmed_indexes {
            let index = window_indices[local_index];
            if !confirmed[index] {
                confirmed[index] = true;
                newly_confirmed += 1;
            }
        }
        let _: u64 = self
            .in_flight_publications
            .fetch_sub(newly_confirmed, Ordering::Relaxed);
        let _: u64 = self
            .messages_published
            .fetch_add(newly_confirmed, Ordering::Relaxed);
    }

    fn account_window_outcomes(
        &self,
        accounting: &mut WindowOutcomeAccounting<'_>,
        window_state: &PublishWindowState,
    ) -> Result<(), Error> {
        self.account_window_confirmations(
            accounting.confirmed,
            accounting.window_indices,
            window_state.confirmed_indexes(),
        );

        for (local_index, rejection) in window_state.rejected_publications() {
            let index = accounting.window_indices[local_index];
            if accounting.confirmed[index] {
                continue;
            }

            self.handle_undeliverable_record(
                accounting.topic_metadata,
                accounting.partition_id,
                accounting.publications[index].offset,
                format_args!("broker rejection: {rejection}"),
            )?;
            accounting.confirmed[index] = true;
            *accounting.skipped += 1;
            let _: u64 = self.in_flight_publications.fetch_sub(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn handle_undeliverable_record(
        &self,
        topic_metadata: &TopicMetadata,
        partition_id: u32,
        offset: u64,
        reason: std::fmt::Arguments<'_>,
    ) -> Result<(), Error> {
        if self.at_least_once && !self.config.skip_undeliverable_records {
            return Err(Error::InvalidRecordValue(format!(
                "Cannot publish MQTT record for connector with ID {}: stream: {}, topic: {}, partition_id: {partition_id}, offset: {offset}: {reason}",
                self.id, topic_metadata.stream, topic_metadata.topic
            )));
        }
        let _: u64 = self.publish_errors.fetch_add(1, Ordering::Relaxed);
        warn!(
            "Skipping MQTT record for connector with ID {}: stream: {}, topic: {}, partition_id: {partition_id}, offset: {offset}: {reason}",
            self.id, topic_metadata.stream, topic_metadata.topic
        );
        Ok(())
    }

    fn publish_window_deadline(&self) -> Result<Instant, Error> {
        Instant::now()
            .checked_add(self.publish_timeout)
            .ok_or_else(|| Error::InvalidConfigValue("publish_timeout is too large".to_string()))
    }

    fn prepare_publications(
        &self,
        topic_metadata: &TopicMetadata,
        partition_id: u32,
        messages: Vec<ConsumedMessage>,
    ) -> Result<Vec<PreparedPublication>, Error> {
        let batch_topic = match prepare_batch_topic(
            topic_metadata,
            self.config.topic_mode,
            self.config.topic.as_deref(),
            self.config.topic_template.as_deref(),
            self.config.fallback_topic.as_deref(),
        ) {
            Ok(topic) => topic,
            Err(error) if self.at_least_once && self.config.skip_undeliverable_records => {
                for message in messages {
                    self.handle_undeliverable_record(
                        topic_metadata,
                        partition_id,
                        message.offset,
                        format_args!("invalid batch topic: {error}"),
                    )?;
                }
                return Ok(Vec::new());
            }
            Err(error) => {
                warn!(
                    "Rejecting MQTT batch for connector with ID {} because batch topic is invalid, stream: {}, topic: {}, partition_id: {partition_id}: {error}",
                    self.id, topic_metadata.stream, topic_metadata.topic
                );
                let _: u64 = self.publish_errors.fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };
        let mut publications = Vec::with_capacity(messages.len());
        for message in messages {
            let offset = message.offset;
            let outcome = match prepare_publication_with_batch_topic(
                message,
                self.config.topic_mode,
                &batch_topic,
                PublicationOptions {
                    protocol: self.config.protocol,
                    qos: self.config.qos,
                },
            ) {
                Ok(publication) if publication.packet_size <= self.max_packet_size => {
                    publications.push(publication);
                    Ok(())
                }
                Ok(publication) => self.handle_undeliverable_record(
                    topic_metadata,
                    partition_id,
                    offset,
                    format_args!(
                        "oversized packet: packet_size: {}, max_packet_size: {}",
                        publication.packet_size, self.max_packet_size
                    ),
                ),
                Err(error) => self.handle_undeliverable_record(
                    topic_metadata,
                    partition_id,
                    offset,
                    format_args!("invalid record: {error}"),
                ),
            };
            // Batch cleanup only counts records after preparation succeeds.
            outcome.inspect_err(|_| {
                let _: u64 = self.publish_errors.fetch_add(1, Ordering::Relaxed);
            })?;
        }
        Ok(publications)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "The batch loop shares publication and retry state across outcomes"
    )]
    async fn publish_messages(
        &self,
        topic_metadata: &TopicMetadata,
        partition_id: u32,
        messages: Vec<ConsumedMessage>,
    ) -> Result<u64, Error> {
        let qos = self.qos()?;
        let publications = self.prepare_publications(topic_metadata, partition_id, messages)?;
        if publications.is_empty() {
            return Ok(0);
        }
        let publications: Arc<[_]> = Arc::from(publications);
        let max_in_flight = usize::from(self.max_in_flight()?);
        // A single event loop cannot safely be driven by concurrent consumers.
        // Serializing MQTT delivery keeps acknowledgement events associated
        // with the publication that caused them.
        let _publish_guard = self.publish_lock.lock().await;
        let mut skipped = 0_u64;
        let _: u64 = self
            .in_flight_publications
            .fetch_add(publications.len() as u64, Ordering::Relaxed);
        let mut accounting = PublicationAccounting {
            sink: self,
            confirmed: vec![false; publications.len()],
            armed: true,
        };
        let mut driver = self.driver.lock().await.take();

        let mut connection_retries = 0;
        let mut batch_retries = 0;
        'publish: loop {
            let batch_start = async {
                let mut driver = match driver.take() {
                    Some(driver) => driver,
                    None => self.connect_driver().await?,
                };
                let max_packet_size = timeout(self.publish_timeout, driver.begin_batch())
                    .await
                    .map_err(|_| {
                    Error::Connection("Timed out waiting for MQTT batch start".to_string())
                })??;
                Ok((driver, max_packet_size))
            };
            let (mut active_driver, mut max_packet_size) = match batch_start.await {
                Ok(batch) => batch,
                Err(Error::Connection(error)) if connection_retries < self.max_retries => {
                    warn!(
                        "Retrying MQTT connection for connector with ID {} (retry {}/{}): {error}",
                        self.id,
                        connection_retries + 1,
                        self.max_retries
                    );
                    let delay = retry_backoff(
                        self.retry_delay,
                        connection_retries + 1,
                        self.max_retry_delay,
                    );
                    tokio::time::sleep(delay).await;
                    connection_retries += 1;
                    continue;
                }
                Err(error) => return Err(error),
            };
            connection_retries = 0;
            accounting.validate_packet_sizes(
                topic_metadata,
                partition_id,
                &publications,
                &mut skipped,
                max_packet_size,
            )?;
            let mut pending_indices = unconfirmed_publication_indexes(&accounting.confirmed);
            let mut window_start = 0;
            'windows: while window_start < pending_indices.len() {
                let window_end = (window_start + max_in_flight).min(pending_indices.len());
                let mut window_indices = &pending_indices[window_start..window_end];
                if qos == MqttQos::ExactlyOnce {
                    // rumqttc cannot refresh a queued PUBLISH without replacing the driver.
                    // Isolate expiring records so that replacement cannot discard another PUBREL.
                    match window_indices
                        .iter()
                        .position(|&index| publications[index].expiry_deadline.is_some())
                    {
                        Some(0) => window_indices = &window_indices[..1],
                        Some(index) => window_indices = &window_indices[..index],
                        None => {}
                    }
                }
                let mut window_state = PublishWindowState::new(window_indices.len(), qos);
                let mut retry_in_progress = false;
                let mut recheck_packet_limit = false;
                active_driver
                    .enqueue_window(
                        &publications,
                        window_indices,
                        qos,
                        self.config.retain,
                        &mut window_state,
                    )
                    .await?;
                let mut window_deadline = self.publish_window_deadline()?;
                let mut cleaned_after_timeout = false;
                loop {
                    let mut progress = active_driver
                        .drive_window(&mut window_state, window_deadline)
                        .await;
                    if progress.as_ref().is_err_and(|error| error.requires_clean)
                        && active_driver.is_mqtt5_qos2_window(&window_state)
                    {
                        progress = active_driver
                            .clean_timed_out_window(&mut window_state)
                            .await;
                        cleaned_after_timeout = true;
                    }
                    match progress {
                        Ok(
                            completion @ (PublishWindowProgress::Complete
                            | PublishWindowProgress::CompleteAfterDisconnect),
                        ) => {
                            self.account_window_outcomes(
                                &mut WindowOutcomeAccounting {
                                    topic_metadata,
                                    partition_id,
                                    publications: &publications,
                                    confirmed: &mut accounting.confirmed,
                                    skipped: &mut skipped,
                                    window_indices,
                                },
                                &window_state,
                            )?;
                            if cleaned_after_timeout
                                || matches!(
                                    completion,
                                    PublishWindowProgress::CompleteAfterDisconnect
                                )
                            {
                                if accounting.confirmed.iter().all(|&confirmed| confirmed) {
                                    if cleaned_after_timeout {
                                        break 'publish;
                                    }
                                    break 'windows;
                                }
                                continue 'publish;
                            }
                            break;
                        }
                        Ok(PublishWindowProgress::Expired(index)) => {
                            let publication_index = window_indices[index];
                            self.handle_undeliverable_record(
                                topic_metadata,
                                partition_id,
                                publications[publication_index].offset,
                                format_args!("expired envelope"),
                            )
                            .inspect_err(|_| {
                                // The driver marks expiry complete to advance the window.
                                self.account_window_confirmations(
                                    &mut accounting.confirmed,
                                    window_indices,
                                    window_state
                                        .confirmed_indexes()
                                        .filter(|&confirmed_index| confirmed_index != index),
                                );
                            })?;
                            accounting.confirmed[publication_index] = true;
                            skipped += 1;
                            let _: u64 =
                                self.in_flight_publications.fetch_sub(1, Ordering::Relaxed);
                            continue;
                        }
                        Ok(PublishWindowProgress::Reconnected {
                            session_present,
                            max_packet_size: new_packet_limit,
                            replay_limit,
                        }) => {
                            let reduced_packet_limit =
                                (new_packet_limit < max_packet_size).then_some(new_packet_limit);
                            max_packet_size = new_packet_limit;
                            let replay_fits = !reduced_packet_limit.is_some_and(|limit| {
                                window_indices.iter().enumerate().any(
                                    |(index, &publication_index)| {
                                        window_state.needs_publish(index)
                                            && publications[publication_index].packet_size > limit
                                    },
                                )
                            });
                            let retry_exhausted =
                                !retry_in_progress && batch_retries >= self.max_retries;
                            let packet_ids_fit =
                                replay_limit.is_none_or(|limit| window_state.packet_ids_fit(limit));
                            if session_present && replay_fits && packet_ids_fit {
                                self.account_window_confirmations(
                                    &mut accounting.confirmed,
                                    window_indices,
                                    window_state.confirmed_indexes(),
                                );
                                if retry_exhausted {
                                    return Err(Error::Connection(
                                        "MQTT reconnect retry limit reached before unconfirmed publications were acknowledged".to_string(),
                                    ));
                                }
                                if !retry_in_progress {
                                    batch_retries += 1;
                                }
                                if reduced_packet_limit.is_some() || replay_limit.is_some() {
                                    active_driver.resume_replay().await?;
                                }
                                if reduced_packet_limit.is_some() {
                                    recheck_packet_limit = true;
                                }
                                retry_in_progress = false;
                                debug!(
                                    "MQTT reconnect for connector with ID {} resumed the previous session; keeping sink packet mappings for rumqttc retransmission (retry {}/{})",
                                    self.id, batch_retries, self.max_retries,
                                );
                                window_deadline = self.publish_window_deadline()?;
                                continue;
                            }

                            // A new driver clears the old replay queue and packet mappings.
                            self.account_window_outcomes(
                                &mut WindowOutcomeAccounting {
                                    topic_metadata,
                                    partition_id,
                                    publications: &publications,
                                    confirmed: &mut accounting.confirmed,
                                    skipped: &mut skipped,
                                    window_indices,
                                },
                                &window_state,
                            )?;
                            // Batch start checks pending publications against the new driver's limit.
                            drop(active_driver);
                            if accounting.confirmed.iter().all(|&confirmed| confirmed) {
                                break 'publish;
                            }
                            if retry_exhausted {
                                return Err(Error::Connection(
                                    "MQTT reconnect retry limit reached before unconfirmed publications could be requeued".to_string(),
                                ));
                            }
                            if !retry_in_progress {
                                batch_retries += 1;
                            }
                            warn!(
                                "MQTT reconnect for connector with ID {} requires a new driver to requeue unconfirmed publications (retry {}/{})",
                                self.id, batch_retries, self.max_retries,
                            );
                            if !retry_in_progress {
                                let delay = retry_backoff(
                                    self.retry_delay,
                                    batch_retries,
                                    self.max_retry_delay,
                                );
                                tokio::time::sleep(delay).await;
                            }
                            continue 'publish;
                        }
                        Err(window_error) => {
                            self.account_window_outcomes(
                                &mut WindowOutcomeAccounting {
                                    topic_metadata,
                                    partition_id,
                                    publications: &publications,
                                    confirmed: &mut accounting.confirmed,
                                    skipped: &mut skipped,
                                    window_indices,
                                },
                                &window_state,
                            )?;
                            if !window_error.retryable || batch_retries >= self.max_retries {
                                return Err(window_error.error);
                            }
                            // rumqttc replays its saved PUBLISH packets with the same expiry
                            // interval. Requeue expiring records so the send path can check
                            // their absolute deadlines and write the remaining lifetime.
                            // After PUBREC, rumqttc only needs to replay PUBREL.
                            let needs_expiry_refresh = window_indices.iter().enumerate().any(
                                |(index, &publication_index)| {
                                    window_state.needs_publish(index)
                                        && publications[publication_index].expiry_deadline.is_some()
                                },
                            );
                            if window_error.requires_requeue || needs_expiry_refresh {
                                // Recreate the driver before requeuing because the failed window
                                // leaves packet mappings and acknowledgement events uncertain. A
                                // fresh driver prevents stale MQTT events from confirming a retried
                                // publication.
                                warn!(
                                    "Retrying MQTT publication for connector with ID {} with a new driver (retry {}/{}): {}",
                                    self.id,
                                    batch_retries + 1,
                                    self.max_retries,
                                    window_error.error
                                );
                                let delay = retry_backoff(
                                    self.retry_delay,
                                    batch_retries + 1,
                                    self.max_retry_delay,
                                );
                                drop(active_driver);
                                tokio::time::sleep(delay).await;
                                batch_retries += 1;
                                continue 'publish;
                            }
                            if window_error.requires_clean
                                && let Err(error) = active_driver.clean().await
                            {
                                return Err(error);
                            }
                            warn!(
                                "Retrying MQTT publication for connector with ID {} (retry {}/{}): {}",
                                self.id,
                                batch_retries + 1,
                                self.max_retries,
                                window_error.error
                            );
                            let delay = retry_backoff(
                                self.retry_delay,
                                batch_retries + 1,
                                self.max_retry_delay,
                            );
                            active_driver.retry(delay).await?;
                            cleaned_after_timeout = false;
                            batch_retries += 1;
                            retry_in_progress = true;
                        }
                    }
                    window_deadline = self.publish_window_deadline()?;
                }
                window_start += window_indices.len();
                if recheck_packet_limit && window_start < pending_indices.len() {
                    accounting.validate_packet_sizes(
                        topic_metadata,
                        partition_id,
                        &publications,
                        &mut skipped,
                        max_packet_size,
                    )?;
                    pending_indices.retain(|&index| !accounting.confirmed[index]);
                    window_start = 0;
                }
            }
            if let Err(error) = active_driver.end_batch().await {
                warn!(
                    "MQTT event loop stopped after completing a batch for connector with ID {}: {error}",
                    self.id
                );
            } else {
                *self.driver.lock().await = Some(active_driver);
            }
            break;
        }
        accounting.disarm();
        Ok(publications.len() as u64 - skipped)
    }
}

#[async_trait]
impl Sink for MqttSink {
    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        if self.qos()? == MqttQos::AtMostOnce {
            return Err(Error::Unsupported(
                "MQTT at-least-once delivery requires qos = 1 or qos = 2".to_owned(),
            ));
        }
        self.at_least_once = true;
        Ok(())
    }

    async fn open(&mut self) -> Result<(), Error> {
        let validated_config = match self.validate_config() {
            Ok(validated_config) => validated_config,
            Err(error) => {
                error!(
                    "Failed to validate MQTT sink connector with ID {}: {error}",
                    self.id
                );
                return Err(error);
            }
        };
        self.keep_alive = validated_config.keep_alive;
        self.publish_timeout = validated_config.publish_timeout;
        self.shutdown_timeout = validated_config.shutdown_timeout;
        self.retry_delay = validated_config.retry_delay;
        self.max_retry_delay = validated_config.max_retry_delay;
        let qos = validated_config.qos;
        let use_tls = validated_config.use_tls;
        let tls = self.config.tls.clone();
        self.tls_config =
            tokio::task::spawn_blocking(move || driver::build_tls_config(use_tls, tls.as_ref()))
                .await
                .map_err(|error| {
                    Error::InitError(format!("failed to build MQTT TLS configuration: {error}"))
                })
                .flatten()
                .inspect_err(|error| {
                    error!(
                        "Failed to set up TLS for MQTT sink connector with ID {}: {error}",
                        self.id
                    );
                })?;
        // Connection establishment waits for CONNACK, so a successful open
        // means the broker accepted the session rather than only queueing a
        // local rumqttc request.
        let mut retries = 0;
        let driver = loop {
            match self.connect_driver().await {
                Ok(driver) => break driver,
                Err(Error::Connection(error)) if retries < self.max_retries => {
                    warn!(
                        "Retrying MQTT connection for connector with ID {} (retry {}/{}): {error}",
                        self.id,
                        retries + 1,
                        self.max_retries
                    );
                    let delay = retry_backoff(self.retry_delay, retries + 1, self.max_retry_delay);
                    tokio::time::sleep(delay).await;
                    retries += 1;
                }
                Err(error) => {
                    error!(
                        "Failed to open MQTT sink connector with ID {}: {error}",
                        self.id
                    );
                    return Err(error);
                }
            }
        };
        *self.driver.get_mut() = Some(driver);
        info!(
            "Opened {CONNECTOR_NAME} connector with ID {}, protocol: {:?}, topic: {:?}, mode: {:?}, qos: {:?}, retain: {}",
            self.id,
            self.config.protocol,
            self.config.topic,
            self.config.topic_mode,
            qos,
            self.config.retain
        );
        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        if messages.is_empty() {
            return Ok(());
        }

        let received = messages.len() as u64;
        let published = self
            .publish_messages(topic_metadata, messages_metadata.partition_id, messages)
            .await?;
        if self.verbose {
            info!(
                "Published {published} messages to MQTT for connector with ID {}",
                self.id
            );
        } else {
            debug!(
                "Published {published} messages to MQTT for connector with ID {}",
                self.id
            );
        }
        if !self.at_least_once && published < received {
            let dropped = received - published;
            return Err(Error::InvalidRecordValue(format!(
                "Dropped {dropped} of {received} MQTT records for connector with ID {}",
                self.id
            )));
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        let shutdown_started = Instant::now();
        let _publish_guard = timeout(self.shutdown_timeout, self.publish_lock.lock())
            .await
            .map_err(|_| {
                let unfinished = self.in_flight_publications.load(Ordering::Relaxed);
                error!(
                    "MQTT shutdown timed out for connector with ID {} with {unfinished} unfinished publications",
                    self.id
                );
                Error::Connection(format!(
                    "MQTT shutdown timed out with {unfinished} unfinished publications"
                ))
            })?;
        let remaining = self
            .shutdown_timeout
            .saturating_sub(shutdown_started.elapsed());
        let driver = self.driver.lock().await.take();
        if let Some(mut driver) = driver {
            if remaining.is_zero() {
                error!(
                    "MQTT shutdown timed out for connector with ID {} before disconnecting",
                    self.id
                );
            }
            if let Err(error) = driver.disconnect(remaining).await {
                if !remaining.is_zero() {
                    error!(
                        "MQTT shutdown failed for connector with ID {} while disconnecting: {error}",
                        self.id
                    );
                }
                return Err(error);
            }
        }
        info!(
            "Closed {CONNECTOR_NAME} connector with ID {} processed {} messages with {} errors and {} unfinished publications",
            self.id,
            self.messages_published.load(Ordering::Relaxed),
            self.publish_errors.load(Ordering::Relaxed),
            self.in_flight_publications.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

fn generated_client_id() -> String {
    let suffix = Uuid::new_v4().simple().to_string();
    let suffix_length = GENERATED_CLIENT_ID_LENGTH - GENERATED_CLIENT_ID_PREFIX.len();
    format!("{GENERATED_CLIENT_ID_PREFIX}{}", &suffix[..suffix_length])
}

fn unconfirmed_publication_indexes(confirmed: &[bool]) -> Vec<usize> {
    confirmed
        .iter()
        .enumerate()
        .filter_map(|(index, is_confirmed)| (!is_confirmed).then_some(index))
        .collect()
}

fn parse_duration(value: Option<&str>, default: Duration, field: &str) -> Result<Duration, Error> {
    let Some(value) = value else {
        return Ok(default);
    };
    HumanDuration::from_str(value)
        .map(|duration| *duration)
        .map_err(|error| Error::InvalidConfigValue(format!("{field}: {error}")))
}

fn validate_max_duration(duration: Duration, maximum: Duration, field: &str) -> Result<(), Error> {
    if duration > maximum {
        return Err(Error::InvalidConfigValue(format!(
            "{field} must not exceed {}s",
            maximum.as_secs()
        )));
    }
    Ok(())
}

fn validate_keep_alive(protocol: MqttProtocol, keep_alive: Duration) -> Result<u16, Error> {
    let Some(keep_alive_secs) = u16::try_from(keep_alive.as_secs())
        .ok()
        .filter(|_| keep_alive <= MAX_KEEP_ALIVE)
    else {
        return Err(Error::InvalidConfigValue(format!(
            "keep_alive must not exceed {}s",
            MAX_KEEP_ALIVE.as_secs()
        )));
    };
    match protocol {
        MqttProtocol::Mqtt311 if !keep_alive.is_zero() && keep_alive_secs == 0 => {
            return Err(Error::InvalidConfigValue(format!(
                "keep_alive must be at least 1s for {protocol}"
            )));
        }
        MqttProtocol::Mqtt5 if keep_alive.subsec_nanos() != 0 => {
            return Err(Error::InvalidConfigValue(format!(
                "keep_alive must be a whole number of seconds for {protocol}"
            )));
        }
        MqttProtocol::Mqtt311 | MqttProtocol::Mqtt5 => {}
    }
    Ok(keep_alive_secs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_connector_sdk::Payload;

    pub fn test_config() -> MqttSinkConfig {
        MqttSinkConfig {
            broker_url: "mqtt://localhost:1883".to_string(),
            skip_undeliverable_records: false,
            protocol: MqttProtocol::Mqtt5,
            client_id: Some("test-client".to_string()),
            username: None,
            password: None,
            tls: None,
            clean_start: false,
            session_expiry_interval: Some(DEFAULT_SESSION_EXPIRY_INTERVAL),
            topic: Some("test/topic".to_string()),
            topic_mode: TopicMode::Static,
            topic_template: None,
            fallback_topic: None,
            qos: 1,
            retain: false,
            keep_alive: Some("30s".to_string()),
            request_capacity: Some(32),
            publish_timeout: Some("5s".to_string()),
            shutdown_timeout: Some("5s".to_string()),
            max_retries: Some(5),
            retry_delay: Some("1s".to_string()),
            max_retry_delay: Some("30s".to_string()),
            max_in_flight: Some(1),
            max_packet_size: None,
            verbose_logging: Some(false),
        }
    }

    pub fn test_messages() -> Vec<ConsumedMessage> {
        vec![
            ConsumedMessage {
                id: 1,
                offset: 10,
                checksum: 1,
                timestamp: 1,
                origin_timestamp: 1,
                headers: None,
                payload: Payload::Raw(b"first".to_vec()),
            },
            ConsumedMessage {
                id: 2,
                offset: 11,
                checksum: 1,
                timestamp: 1,
                origin_timestamp: 1,
                headers: None,
                payload: Payload::Raw(b"second".to_vec()),
            },
        ]
    }

    #[test]
    fn given_mqtt311_zero_keep_alive_should_accept_configuration() {
        let mut config = test_config();
        config.protocol = MqttProtocol::Mqtt311;
        config.keep_alive = Some("0s".to_string());
        let sink = MqttSink::new(1, config);

        assert!(sink.validate_config().is_ok());
    }

    #[test]
    fn given_valid_mqtt5_keep_alive_when_validating_should_preserve_seconds() {
        for seconds in [0, 1, 4, u16::MAX] {
            let mut config = test_config();
            config.keep_alive = Some(format!("{seconds}s"));
            let sink = MqttSink::new(1, config);

            assert_eq!(sink.validate_config().unwrap().keep_alive, seconds);
        }
    }

    #[test]
    fn given_invalid_mqtt5_keep_alive_when_validating_should_reject_configuration() {
        for value in ["5500ms", "65536s"] {
            let mut config = test_config();
            config.keep_alive = Some(value.to_string());
            let sink = MqttSink::new(1, config);

            assert!(
                matches!(
                    sink.validate_config(),
                    Err(Error::InvalidConfigValue(message)) if message.contains("keep_alive")
                ),
                "expected keep_alive validation to reject {value}"
            );
        }
    }

    #[test]
    fn given_max_in_flight_above_request_capacity_when_validating_should_return_configuration_error()
     {
        let mut config = test_config();
        config.request_capacity = Some(2);
        config.max_in_flight = Some(3);
        let sink = MqttSink::new(1, config);

        assert!(matches!(
            sink.validate_config(),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_zero_max_in_flight_when_validating_should_return_configuration_error() {
        let mut config = test_config();
        config.max_in_flight = Some(0);
        let sink = MqttSink::new(1, config);

        assert_eq!(sink.max_in_flight, Some(0));
        assert!(matches!(
            sink.validate_config(),
            Err(Error::InvalidConfigValue(message)) if message.contains("max_in_flight")
        ));
    }

    #[test]
    fn given_broker_url_with_credentials_when_validating_should_return_configuration_error() {
        let mut config = test_config();
        config.broker_url = "mqtt://user:password@localhost:1883".to_string();
        let sink = MqttSink::new(1, config);

        assert!(matches!(
            sink.validate_config(),
            Err(Error::InvalidConfigValue(message)) if message.contains("must not contain credentials")
        ));
    }

    #[test]
    fn given_oversized_connect_field_when_validating_should_return_configuration_error() {
        let oversized = "é".repeat(32_768);
        let oversized = oversized.as_str();
        for (field, client_id, username, password) in [
            ("client_id", oversized, "user", "secret"),
            ("username", "client", oversized, "secret"),
            ("password", "client", "user", oversized),
        ] {
            let mut config = test_config();
            config.client_id = Some(client_id.to_string());
            config.username = Some(username.to_string());
            config.password = Some(SecretString::from(password));
            let sink = MqttSink::new(1, config);

            assert!(matches!(
                sink.validate_config(),
                Err(Error::InvalidConfigValue(message))
                    if message == format!("{field} must not exceed 65535 bytes")
            ));
        }
    }

    #[test]
    fn given_null_in_connect_string_when_validating_should_return_configuration_error() {
        for (field, client_id, username) in [
            ("client_id", "client\0id", "user"),
            ("username", "client", "user\0name"),
        ] {
            let mut config = test_config();
            config.client_id = Some(client_id.to_string());
            config.username = Some(username.to_string());
            config.password = Some(SecretString::from("secret"));
            let sink = MqttSink::new(1, config);

            assert!(matches!(
                sink.validate_config(),
                Err(Error::InvalidConfigValue(message))
                    if message == format!("{field} must not contain a null character")
            ));
        }
    }

    #[test]
    fn given_broker_url_with_query_when_validating_should_return_configuration_error() {
        for query in ["client_id=override", "pending_throttle_usecs=1000", ""] {
            let mut config = test_config();
            config.broker_url = format!("mqtt://localhost:1883?{query}");
            let sink = MqttSink::new(1, config);

            assert!(matches!(
                sink.validate_config(),
                Err(Error::InvalidConfigValue(message))
                    if message.contains("broker_url must not contain a query string")
            ));
        }
    }

    #[test]
    fn given_broker_url_when_validating_should_resolve_host_port_and_tls() {
        for (url, host, port, use_tls) in [
            ("mqtt://localhost", "localhost", 1883, false),
            ("mqtt://localhost/", "localhost", 1883, false),
            ("tcp://localhost:1884", "localhost", 1884, false),
            ("mqtts://broker.example", "broker.example", 8883, true),
            ("ssl://[::1]:8884", "[::1]", 8884, true),
        ] {
            let mut config = test_config();
            config.broker_url = url.to_string();
            let sink = MqttSink::new(1, config);

            assert!(sink.validate_config().is_ok());
            let address = sink.broker_address.expect("broker address must be valid");
            assert_eq!(
                (address.host.as_str(), address.port, address.use_tls),
                (host, port, use_tls)
            );
        }
    }

    #[test]
    fn given_tls_file_with_unencrypted_broker_url_when_validating_should_return_configuration_error()
     {
        let mut config = test_config();
        config.tls = Some(MqttTlsConfig {
            ca_file: Some("ca.pem".to_string()),
            client_cert_file: None,
            client_key_file: None,
        });
        let sink = MqttSink::new(1, config);

        assert!(matches!(
            sink.validate_config(),
            Err(Error::InvalidConfigValue(message)) if message.contains("mqtts:// or ssl://")
        ));
    }

    #[test]
    fn given_clean_start_without_client_id_when_constructing_should_generate_short_client_id() {
        let mut config = test_config();
        config.client_id = None;
        config.clean_start = true;
        let sink = MqttSink::new(42, config);
        let mut other_config = test_config();
        other_config.client_id = None;
        other_config.clean_start = true;
        let other_sink = MqttSink::new(42, other_config);

        assert_eq!(sink.client_id().len(), GENERATED_CLIENT_ID_LENGTH);
        assert!(
            sink.client_id()
                .chars()
                .all(|character| character.is_ascii_alphanumeric())
        );
        assert!(sink.client_id().starts_with(GENERATED_CLIENT_ID_PREFIX));
        assert_ne!(sink.client_id(), other_sink.client_id());
    }

    #[test]
    fn given_blank_client_id_when_clean_start_is_false_should_return_configuration_error() {
        let mut config = test_config();
        config.client_id = Some("   ".to_string());
        let sink = MqttSink::new(1, config);

        assert!(matches!(
            sink.validate_config(),
            Err(Error::InvalidConfigValue(message))
                if message == "client_id must be present and non-empty when clean_start is false"
        ));
    }

    #[test]
    fn given_repeated_confirmation_when_batch_fails_should_count_each_outcome_once() {
        let sink = MqttSink::new(1, test_config());
        sink.in_flight_publications.store(2, Ordering::Relaxed);

        let mut accounting = PublicationAccounting {
            sink: &sink,
            confirmed: vec![false; 2],
            armed: true,
        };
        sink.account_window_confirmations(&mut accounting.confirmed, &[0], [0]);
        sink.account_window_confirmations(&mut accounting.confirmed, &[0], [0]);
        drop(accounting);

        assert_eq!(sink.messages_published.load(Ordering::Relaxed), 1);
        assert_eq!(sink.in_flight_publications.load(Ordering::Relaxed), 0);
        assert_eq!(sink.publish_errors.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_unreachable_broker_when_reconnecting_should_stop_at_max_retries() {
        let mut config = test_config();
        config.broker_url = "mqtt://127.0.0.1:1".to_string();
        config.max_retries = Some(2);
        let mut sink = MqttSink::new(1, config);
        sink.publish_timeout = Duration::from_millis(100);
        sink.retry_delay = Duration::from_millis(1);
        sink.max_retry_delay = Duration::from_millis(1);
        let metadata = TopicMetadata {
            stream: "devices".to_string(),
            topic: "telemetry".to_string(),
        };
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");

        let error = runtime.block_on(async {
            timeout(
                Duration::from_secs(1),
                sink.publish_messages(&metadata, 1, test_messages()),
            )
            .await
            .expect("reconnect attempts must finish")
            .expect_err("unreachable broker must return an error")
        });

        assert!(matches!(error, Error::Connection(_)));
        assert_eq!(sink.in_flight_publications.load(Ordering::Relaxed), 0);
        assert_eq!(sink.publish_errors.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn given_packet_limit_above_mqtt_maximum_when_constructing_should_cap_limit() {
        let mut config = test_config();
        config.max_packet_size = Some(268_435_461);
        let sink = MqttSink::new(1, config);

        assert_eq!(sink.max_packet_size, 268_435_460);
    }

    #[test]
    fn given_oversized_record_when_preparing_should_skip_record_and_keep_valid_publications() {
        let mut config = test_config();
        config.max_packet_size = Some(32);
        let sink = MqttSink::new(1, config);
        let metadata = TopicMetadata {
            stream: "devices".to_string(),
            topic: "telemetry".to_string(),
        };
        let messages = vec![
            ConsumedMessage {
                id: 1,
                offset: 10,
                checksum: 1,
                timestamp: 1,
                origin_timestamp: 1,
                headers: None,
                payload: Payload::Raw(b"valid".to_vec()),
            },
            ConsumedMessage {
                id: 2,
                offset: 11,
                checksum: 1,
                timestamp: 1,
                origin_timestamp: 1,
                headers: None,
                payload: Payload::Raw(vec![b'x'; 64]),
            },
        ];

        let publications = sink
            .prepare_publications(&metadata, 2, messages)
            .expect("oversized record must not reject valid records");

        assert_eq!(publications.len(), 1);
        assert_eq!(publications[0].payload.as_ref(), b"valid");
        assert_eq!(sink.publish_errors.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_qos_zero_when_enabling_at_least_once_should_refuse() {
        let mut config = test_config();
        config.qos = 0;
        let mut sink = MqttSink::new(1, config);

        assert!(matches!(
            sink.enable_at_least_once(),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn given_empty_batch_when_topic_template_resolves_to_wildcard_should_succeed() {
        let mut config = test_config();
        config.topic = None;
        config.topic_mode = TopicMode::Template;
        config.topic_template = Some("{topic}".to_string());
        let mut sink = MqttSink::new(1, config);
        sink.enable_at_least_once().unwrap();
        let topic_metadata = TopicMetadata {
            stream: "devices".to_string(),
            topic: "events+raw".to_string(),
        };
        let messages_metadata = MessagesMetadata {
            partition_id: 1,
            current_offset: 10,
            schema: iggy_connector_sdk::Schema::Raw,
        };
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");

        runtime
            .block_on(sink.consume(&topic_metadata, messages_metadata, Vec::new()))
            .expect("empty batches must succeed without routing");
    }

    #[test]
    fn given_at_least_once_when_preparing_oversized_record_should_require_skip_opt_in() {
        let metadata = TopicMetadata {
            stream: "devices".to_string(),
            topic: "telemetry".to_string(),
        };

        for skip_undeliverable_records in [false, true] {
            let mut config = test_config();
            config.max_packet_size = Some(32);
            config.skip_undeliverable_records = skip_undeliverable_records;
            let mut sink = MqttSink::new(1, config);
            sink.enable_at_least_once().unwrap();

            let mut messages = test_messages();
            messages[1].payload = Payload::Raw(vec![b'x'; 64]);
            let result = sink.prepare_publications(&metadata, 2, messages);

            if skip_undeliverable_records {
                let publications = result.unwrap();
                assert_eq!(publications.len(), 1);
                assert_eq!(publications[0].offset, 10);
            } else {
                assert!(matches!(
                    result,
                    Err(Error::InvalidRecordValue(message)) if message.contains("partition_id: 2, offset: 11")
                ));
            }
            assert_eq!(sink.publish_errors.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn given_publications_in_flight_when_shutdown_times_out_should_report_them() {
        let mut sink = MqttSink::new(1, test_config());
        sink.shutdown_timeout = Duration::from_millis(10);
        sink.in_flight_publications.store(2, Ordering::Relaxed);
        let publish_lock = Arc::clone(&sink.publish_lock);
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");

        runtime.block_on(async {
            let _publish_guard = publish_lock.lock().await;
            let result = timeout(Duration::from_secs(1), sink.close())
                .await
                .expect("shutdown must respect its timeout");

            assert!(
                matches!(result, Err(Error::Connection(message)) if message.contains("2 unfinished publications")),
                "shutdown must report the number of publications that did not drain"
            );
        });
    }

    #[test]
    fn given_minimal_json_when_deserialized_should_require_broker_url() {
        let error = serde_json::from_str::<MqttSinkConfig>("{}").unwrap_err();
        assert!(error.to_string().contains("broker_url"));
        let config: MqttSinkConfig = serde_json::from_str(
            r#"{"broker_url":"mqtt://localhost:1883","client_id":"test-client"}"#,
        )
        .unwrap();
        let sink = MqttSink::new(1, config);
        assert_eq!(sink.config.topic.as_deref(), Some(DEFAULT_TOPIC));
        assert!(sink.config.clean_start);
        assert_eq!(sink.config.qos, 1);
        assert_eq!(
            usize::from(sink.max_in_flight().unwrap()),
            DEFAULT_MAX_IN_FLIGHT
        );
        assert_eq!(sink.shutdown_timeout, Duration::from_secs(30));
    }
}
