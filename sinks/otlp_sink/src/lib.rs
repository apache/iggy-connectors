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

//! Exports protobuf log batches to an OTLP receiver over gRPC or HTTP with bounded retries.

mod batch;
mod exporter;
#[cfg(test)]
mod grpc_receiver;
mod log_record;
mod logs;

use async_trait::async_trait;
use batch::{Packed, Prepared};
use exporter::{ExportError, Exporter, ExporterSettings};
use iggy_connector_sdk::retry::{RetryPolicy, retry_async_with_retry_after};
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use log_record::LogRecordTemplate;
use reqwest::Url;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

sink_connector!(OtlpSink);

const DEFAULT_TIMEOUT: &str = "10s";
/// About 45 s of backoff with the default delays, long enough for a collector to restart.
/// The runtime commits offsets before `consume` runs, so a request that runs out of
/// attempts is lost.
const DEFAULT_MAX_RETRIES: u32 = 8;
const DEFAULT_RETRY_DELAY: &str = "1s";
const DEFAULT_MAX_RETRY_DELAY: &str = "10s";
/// Just under the 4 MiB gRPC receive limit that collectors and most OTLP backends default to.
const DEFAULT_MAX_REQUEST_BYTES: usize = 4_000_000;
/// The OTLP/HTTP path of the logs signal, appended to the endpoint.
const HTTP_LOGS_PATH: &str = "/v1/logs";
/// The gRPC method of the logs signal.
const GRPC_LOGS_METHOD: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
/// Set by the exporter for every request. A configured `content-encoding` would label an
/// uncompressed body as compressed, and a configured `content-type` would be overwritten.
const HTTP_RESERVED_HEADERS: [&str; 2] = ["content-type", "content-encoding"];
/// tonic sets `content-type` and `te` for every call and drops a configured value without an
/// error. A call has no `content-length`, and a configured one fails every export. A `host`
/// goes out next to the `:authority` of the endpoint, and a receiver can refuse a call whose
/// two names differ. The rest belong to one HTTP/1 connection, and hyper drops them from an
/// HTTP/2 request.
const GRPC_RESERVED_HEADERS: [&str; 9] = [
    "connection",
    "content-length",
    "content-type",
    "host",
    "keep-alive",
    "proxy-connection",
    "te",
    "transfer-encoding",
    "upgrade",
];
/// gRPC keeps every name with this prefix for itself. The exporter sets `grpc-timeout` and
/// `grpc-encoding`, and tonic drops a configured `grpc-status` in the same way.
const GRPC_RESERVED_PREFIX: &str = "grpc-";
/// A gRPC call states its timeout in at most eight digits, of hours at the longest. tonic
/// panics on a longer one.
const MAX_GRPC_TIMEOUT_HOURS: u64 = 99_999_999;
/// The resource attribute that most backends name and group logs by.
const SERVICE_NAME: &str = "service.name";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Compression {
    #[default]
    None,
    Gzip,
}

/// OTLP transport, named as `OTEL_EXPORTER_OTLP_PROTOCOL` names them, with `http` as a
/// second name for `http/protobuf`. The default is the one that the OpenTelemetry
/// specification recommends.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
enum Protocol {
    #[serde(rename = "grpc")]
    Grpc,
    #[default]
    #[serde(rename = "http/protobuf", alias = "http")]
    HttpProtobuf,
}

impl Protocol {
    /// The gRPC method of the logs signal, or its OTLP/HTTP path.
    const fn logs_path(self) -> &'static str {
        match self {
            Self::Grpc => GRPC_LOGS_METHOD,
            Self::HttpProtobuf => HTTP_LOGS_PATH,
        }
    }

    /// Whether a configured value of this header would be overwritten or dropped, or would
    /// fail the export.
    fn reserves(self, header: &str) -> bool {
        let header = header.to_ascii_lowercase();
        match self {
            Self::Grpc => {
                GRPC_RESERVED_HEADERS.contains(&header.as_str())
                    || header.starts_with(GRPC_RESERVED_PREFIX)
            }
            Self::HttpProtobuf => HTTP_RESERVED_HEADERS.contains(&header.as_str()),
        }
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Grpc => "grpc",
            Self::HttpProtobuf => "http/protobuf",
        })
    }
}

/// What a message on the consumed topics holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    /// One protobuf `ExportLogsServiceRequest`, forwarded as it is.
    #[default]
    OtlpProto,
    /// Anything. The sink wraps each message in a log record.
    LogRecord,
}

impl fmt::Display for Encoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::OtlpProto => "otlp_proto",
            Self::LogRecord => "log_record",
        })
    }
}

// `Deserialize` only. Nothing re-serializes a plugin config, and leaving `Serialize` off is
// what keeps the header values, which carry API keys, unserializable.
#[derive(Debug, Clone, Deserialize)]
// Every key but `endpoint` is optional, so a misspelled one would take its default in silence.
#[serde(deny_unknown_fields)]
struct OtlpSinkConfig {
    /// HTTP: the base URL, `http(s)://host:4318`, to which `/v1/logs` is appended.
    /// gRPC: `http(s)://host:4317`.
    pub endpoint: String,
    pub protocol: Option<Protocol>,
    pub encoding: Option<Encoding>,
    pub compression: Option<Compression>,
    /// Sent with every export as gRPC metadata or HTTP headers. Values are secrets.
    pub headers: Option<HashMap<String, SecretString>>,
    /// Per-attempt timeout, e.g. "10s". Must be greater than zero, and at most 99999999h
    /// with grpc.
    pub timeout: Option<String>,
    /// Total attempts per request, including the first. `0` and `1` disable retries.
    pub max_retries: Option<u32>,
    pub retry_delay: Option<String>,
    pub max_retry_delay: Option<String>,
    /// Upper bound on one export request's encoded size. Messages are never split, so a
    /// single message above it is still sent, on its own. At most 4294967295 with grpc.
    pub max_request_bytes: Option<usize>,
    /// `log_record` only. Attributes of the resource that every record is exported under.
    pub resource_attributes: Option<BTreeMap<String, String>>,
    /// `log_record` only. Add the stream, topic, partition, offset and message ID to each
    /// record as `iggy.*` attributes. Defaults to true.
    pub include_metadata: Option<bool>,
    pub verbose_logging: Option<bool>,
}

/// Config resolved and checked in `open()`: defaults applied, durations parsed.
#[derive(Debug)]
struct Settings {
    endpoint: Url,
    protocol: Protocol,
    gzip: bool,
    timeout: Duration,
    retry: RetryPolicy,
    max_request_bytes: usize,
    packing: Packing,
    verbose: bool,
}

/// How `consume` turns messages into requests, after the `encoding` of the config.
#[derive(Debug)]
enum Packing {
    OtlpProto,
    LogRecord(LogRecordTemplate),
}

impl Settings {
    fn resolve(id: u32, config: &OtlpSinkConfig) -> Result<Self, Error> {
        let protocol = config.protocol.unwrap_or_default();
        let endpoint = parse_endpoint(&config.endpoint, protocol)?;

        let timeout = parse_duration(config.timeout.as_deref(), DEFAULT_TIMEOUT, "timeout")?;
        if timeout.is_zero() {
            return Err(Error::InvalidConfigValue(
                "timeout must be greater than 0".to_owned(),
            ));
        }
        if protocol == Protocol::Grpc && timeout > Duration::from_hours(MAX_GRPC_TIMEOUT_HOURS) {
            return Err(Error::InvalidConfigValue(format!(
                "timeout must be at most {MAX_GRPC_TIMEOUT_HOURS}h for grpc, the longest that a gRPC call can state"
            )));
        }
        let retry_delay = parse_duration(
            config.retry_delay.as_deref(),
            DEFAULT_RETRY_DELAY,
            "retry_delay",
        )?;
        let max_retry_delay = parse_duration(
            config.max_retry_delay.as_deref(),
            DEFAULT_MAX_RETRY_DELAY,
            "max_retry_delay",
        )?;
        if retry_delay > max_retry_delay {
            warn!(
                "OTLP sink ID: {id} retry_delay ({retry_delay:?}) exceeds max_retry_delay ({max_retry_delay:?}), so every backoff is within 20% below max_retry_delay"
            );
        }

        let max_request_bytes = config
            .max_request_bytes
            .unwrap_or(DEFAULT_MAX_REQUEST_BYTES);
        if max_request_bytes == 0 {
            return Err(Error::InvalidConfigValue(
                "max_request_bytes must be greater than 0".to_owned(),
            ));
        }
        if protocol == Protocol::Grpc && u32::try_from(max_request_bytes).is_err() {
            return Err(Error::InvalidConfigValue(format!(
                "max_request_bytes must be at most {} for grpc, the longest message that gRPC can frame",
                u32::MAX
            )));
        }

        let packing = Packing::resolve(id, config, max_request_bytes)?;

        let mut header_names = HashSet::new();
        for name in config.headers.iter().flatten().map(|(name, _)| name) {
            if protocol.reserves(name) {
                // `transfer-encoding` frames an HTTP/1 body, which `compression` does not set.
                let lowercase = name.to_ascii_lowercase();
                let advice = if lowercase.ends_with("encoding") && lowercase != "transfer-encoding"
                {
                    ": use compression to choose the encoding"
                } else {
                    ""
                };
                return Err(Error::InvalidConfigValue(format!(
                    "header \"{name}\" is reserved for {protocol} and cannot be configured{advice}"
                )));
            }
            if !header_names.insert(name.to_ascii_lowercase()) {
                return Err(Error::InvalidConfigValue(format!(
                    "header \"{name}\" is set twice: header names are case-insensitive"
                )));
            }
        }

        Ok(Self {
            endpoint,
            protocol,
            gzip: config.compression.unwrap_or_default() == Compression::Gzip,
            timeout,
            retry: RetryPolicy {
                max_attempts: config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES),
                base_delay: retry_delay,
                max_delay: max_retry_delay,
            },
            max_request_bytes,
            packing,
            verbose: config.verbose_logging.unwrap_or(false),
        })
    }
}

impl Packing {
    fn resolve(id: u32, config: &OtlpSinkConfig, max_request_bytes: usize) -> Result<Self, Error> {
        match config.encoding.unwrap_or_default() {
            Encoding::OtlpProto => {
                if config.resource_attributes.is_some() || config.include_metadata.is_some() {
                    warn!(
                        "OTLP sink ID: {id} ignores resource_attributes and include_metadata, which apply to the log_record encoding only"
                    );
                }
                Ok(Self::OtlpProto)
            }
            Encoding::LogRecord => {
                if config
                    .resource_attributes
                    .iter()
                    .flatten()
                    .any(|(key, _)| key.is_empty())
                {
                    return Err(Error::InvalidConfigValue(
                        "resource_attributes has an empty key: an OTLP attribute key must not be empty".to_owned(),
                    ));
                }
                if !config
                    .resource_attributes
                    .as_ref()
                    .is_some_and(|attributes| attributes.contains_key(SERVICE_NAME))
                {
                    warn!(
                        "OTLP sink ID: {id} sets no {SERVICE_NAME} in resource_attributes, so most backends show its log records as unknown_service"
                    );
                }
                let template = LogRecordTemplate::new(
                    config.resource_attributes.iter().flatten(),
                    config.include_metadata.unwrap_or(true),
                );
                // The resource and the scope are in every request, so a limit they fill
                // alone would be exceeded by each of them.
                let empty_request_len = template.request_len(0);
                if max_request_bytes <= empty_request_len {
                    return Err(Error::InvalidConfigValue(format!(
                        "max_request_bytes ({max_request_bytes}) leaves no room for a log record: a log_record request takes {empty_request_len} bytes before its first record"
                    )));
                }
                Ok(Self::LogRecord(template))
            }
        }
    }
}

/// What `open()` builds from the config.
#[derive(Debug)]
struct Opened {
    settings: Settings,
    exporter: Exporter,
}

impl Opened {
    fn new(id: u32, config: &OtlpSinkConfig) -> Result<Self, Error> {
        let settings = Settings::resolve(id, config)?;
        let headers = config
            .headers
            .iter()
            .flatten()
            .map(|(key, value)| (key.clone(), value.expose_secret().to_owned()))
            .collect();
        let exporter_settings = ExporterSettings {
            endpoint: &settings.endpoint,
            path: settings.protocol.logs_path(),
            gzip: settings.gzip,
            timeout: settings.timeout,
            max_retry_delay: settings.retry.max_delay,
            headers,
        };
        let exporter = match settings.protocol {
            Protocol::Grpc => Exporter::grpc(&exporter_settings),
            Protocol::HttpProtobuf => Exporter::http(&exporter_settings),
        }?;
        Ok(Self { settings, exporter })
    }
}

/// Export counters, logged at `close()` and, with `verbose_logging`, after every batch.
///
/// The runtime has no registry a plugin can publish metrics to, so these do not reach the
/// runtime's `/metrics` endpoint. Its own `iggy_connector_messages_processed_total` and
/// `iggy_connector_errors_total` still count every call to this sink.
#[derive(Debug, Default)]
struct Counters {
    messages_sent: AtomicU64,
    messages_failed: AtomicU64,
    messages_dropped: AtomicU64,
    batches_sent: AtomicU64,
    batches_failed: AtomicU64,
    items_rejected: AtomicU64,
    retries: AtomicU64,
    batch_latency_micros: AtomicU64,
}

impl Counters {
    fn record_attempts(&self, attempts: u32, elapsed: Duration) {
        let _: u64 = self
            .retries
            .fetch_add(u64::from(attempts.saturating_sub(1)), Ordering::Relaxed);
        let _: u64 = self.batch_latency_micros.fetch_add(
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

impl fmt::Display for Counters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let batches = load(&self.batches_sent) + load(&self.batches_failed);
        #[expect(
            clippy::cast_precision_loss,
            reason = "The log rounds the running average to three decimal places in milliseconds"
        )]
        let average_latency_ms = load(&self.batch_latency_micros)
            .checked_div(batches)
            .unwrap_or(0) as f64
            / 1_000.0;
        write!(
            f,
            "messages_sent: {}, messages_failed: {}, messages_dropped: {}, batches_sent: {}, \
             batches_failed: {}, items_rejected: {}, retries: {}, average_batch_latency_ms: {average_latency_ms:.3}",
            load(&self.messages_sent),
            load(&self.messages_failed),
            load(&self.messages_dropped),
            load(&self.batches_sent),
            load(&self.batches_failed),
            load(&self.items_rejected),
            load(&self.retries),
        )
    }
}

#[derive(Debug)]
struct OtlpSink {
    id: u32,
    config: OtlpSinkConfig,
    /// Set by `open()`.
    opened: Option<Opened>,
    counters: Counters,
}

impl OtlpSink {
    fn new(id: u32, config: OtlpSinkConfig) -> Self {
        Self {
            id,
            config,
            opened: None,
            counters: Counters::default(),
        }
    }

    async fn send_all(
        &self,
        opened: &Opened,
        prepared: Prepared<impl IntoIterator<Item = Packed>>,
        received: usize,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
    ) -> Result<(), Error> {
        let Prepared {
            requests,
            dropped,
            first_dropped,
        } = prepared;

        if let Some((offset, reason)) = &first_dropped {
            let _: u64 = self
                .counters
                .messages_dropped
                .fetch_add(dropped, Ordering::Relaxed);
            warn!(
                "OTLP sink ID: {} dropped {dropped} of {received} messages that hold no valid protobuf OTLP export request (stream: {}, topic: {}, partition_id: {}, schema: {}). First at offset: {offset}, reason: {reason}",
                self.id,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                messages_metadata.schema
            );
        }
        let mut request_count = 0usize;
        let mut oversized = 0usize;
        let mut exported = 0u64;
        let mut export_error = None;
        // A request is sent before the next one is taken, so that a packing which encodes
        // its requests one at a time holds one of them in memory.
        for packed in requests {
            request_count += 1;
            oversized += usize::from(packed.oversized);
            let messages = packed.messages;
            match self
                .send(
                    opened,
                    packed,
                    topic_metadata,
                    messages_metadata.partition_id,
                )
                .await
            {
                Ok(()) => {
                    exported += messages;
                    let _: u64 = self
                        .counters
                        .messages_sent
                        .fetch_add(messages, Ordering::Relaxed);
                    let _: u64 = self.counters.batches_sent.fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => {
                    let _: u64 = self
                        .counters
                        .messages_failed
                        .fetch_add(messages, Ordering::Relaxed);
                    let _: u64 = self.counters.batches_failed.fetch_add(1, Ordering::Relaxed);
                    let _: &mut _ = export_error.get_or_insert(error);
                }
            }
        }

        if oversized > 0 {
            warn!(
                "OTLP sink ID: {} sent {oversized} messages alone because each exceeds max_request_bytes ({})",
                self.id, opened.settings.max_request_bytes
            );
        }
        if opened.settings.verbose {
            info!(
                "OTLP sink ID: {} exported {exported} of {received} messages in {request_count} requests. {}",
                self.id, self.counters
            );
        } else {
            debug!(
                "OTLP sink ID: {} exported {exported} of {received} messages in {request_count} requests",
                self.id
            );
        }

        // A failed export is the more urgent of the two, so the SDK logs it first.
        export_error
            .or_else(|| first_dropped.map(|(_, reason)| reason))
            .map_or(Ok(()), Err)
    }

    /// Export one request with bounded retry. The runtime commits offsets before `consume`
    /// runs, so this is the only redelivery a transient failure gets.
    async fn send(
        &self,
        opened: &Opened,
        packed: Packed,
        topic_metadata: &TopicMetadata,
        partition_id: u32,
    ) -> Result<(), Error> {
        // The offsets let an operator find the messages of a failed request in Iggy.
        let context = format!(
            "OTLP sink ID: {} export of {} log records from {} messages (stream: {}, topic: {}, partition_id: {partition_id}, offsets: {}-{})",
            self.id,
            packed.log_records,
            packed.messages,
            topic_metadata.stream,
            topic_metadata.topic,
            packed.first_offset,
            packed.last_offset
        );
        let exporter = &opened.exporter;
        let body = exporter
            .prepare_body(packed.body)
            .inspect_err(|error| error!("{context} failed before its first attempt: {error}"))?;

        let mut attempts = 0u32;
        let started = Instant::now();
        // The exporter holds every attempt for a delay that a receiver asked for, a retry
        // included. The loop takes the delay too, so that its log names the wait. For a delay
        // above `max_retry_delay`, the loop and the exporter each draw a wait just below it,
        // so the exporter can add a short second wait. The two together stay within the cap.
        let result = retry_async_with_retry_after(
            opened.settings.retry,
            &context,
            ExportError::is_retryable,
            ExportError::retry_after,
            || {
                attempts += 1;
                if let Some(wait) = exporter.held_for() {
                    info!("{context} waits {wait:?} or longer, as the receiver asked");
                }
                exporter.export(body.clone())
            },
        )
        .await;
        self.counters.record_attempts(attempts, started.elapsed());

        match result {
            Ok(response) => {
                // Rejected items were seen and refused by the receiver, which the
                // specification says must not be retried.
                if let Some((rejected, reason)) = logs::rejected_log_records(&response) {
                    let _: u64 = self
                        .counters
                        .items_rejected
                        .fetch_add(u64::try_from(rejected).unwrap_or(0), Ordering::Relaxed);
                    warn!("{context}: receiver rejected {rejected} log records: {reason}");
                }
                Ok(())
            }
            Err(failure) => {
                error!("{context} {failure}");
                Err(failure.into_error().into())
            }
        }
    }
}

#[async_trait]
impl Sink for OtlpSink {
    async fn open(&mut self) -> Result<(), Error> {
        let opened = Opened::new(self.id, &self.config)?;
        info!(
            "Opened OTLP sink connector ID: {}, endpoint: {}, protocol: {}, encoding: {}",
            self.id,
            endpoint_for_log(&opened.settings.endpoint),
            opened.settings.protocol,
            self.config.encoding.unwrap_or_default()
        );
        self.opened = Some(opened);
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
        let opened = self.opened.as_ref().ok_or_else(|| {
            Error::InitError(format!(
                "OTLP sink ID: {} consume() called before open()",
                self.id
            ))
        })?;

        let received = messages.len();
        let settings = &opened.settings;
        match &settings.packing {
            Packing::OtlpProto => {
                let prepared = batch::pack_requests(messages, settings.max_request_bytes);
                self.send_all(
                    opened,
                    prepared,
                    received,
                    topic_metadata,
                    &messages_metadata,
                )
                .await
            }
            Packing::LogRecord(template) => {
                let prepared = log_record::pack_log_records(
                    self.id,
                    template,
                    topic_metadata,
                    &messages_metadata,
                    messages,
                    settings.max_request_bytes,
                );
                self.send_all(
                    opened,
                    prepared,
                    received,
                    topic_metadata,
                    &messages_metadata,
                )
                .await
            }
        }
    }

    async fn close(&mut self) -> Result<(), Error> {
        if let Some(opened) = self.opened.take() {
            opened.exporter.close().await;
        }
        info!(
            "Closed OTLP sink connector ID: {}. {}",
            self.id, self.counters
        );
        Ok(())
    }
}

fn parse_endpoint(endpoint: &str, protocol: Protocol) -> Result<Url, Error> {
    let endpoint = Url::parse(endpoint)
        .map_err(|error| Error::InvalidConfigValue(format!("endpoint is not a URL: {error}")))?;
    // `localhost:4318` parses as a URL with the scheme `localhost`.
    if !matches!(endpoint.scheme(), "http" | "https") {
        return Err(Error::InvalidConfigValue(format!(
            "endpoint must start with http:// or https://, not \"{}:\"",
            endpoint.scheme()
        )));
    }
    match protocol {
        // gRPC takes the scheme, the host and the port from the endpoint and sends the method
        // as the path, so anything else in the URL would be left out without an error.
        Protocol::Grpc => {
            let has_credentials = !endpoint.username().is_empty() || endpoint.password().is_some();
            let has_more = endpoint.path() != "/"
                || endpoint.query().is_some()
                || endpoint.fragment().is_some();
            if has_more || has_credentials {
                return Err(Error::InvalidConfigValue(
                    "endpoint must be http(s)://host:port for grpc, which sends no path, query, fragment or credentials from it: set credentials in headers".to_owned(),
                ));
            }
        }
        // The per-signal endpoint variable of OTLP exporters, OTEL_EXPORTER_OTLP_LOGS_ENDPOINT,
        // holds the full URL. Copied here, it would get the path a second time and every
        // export would fail with a 404.
        Protocol::HttpProtobuf => {
            if endpoint
                .path()
                .trim_end_matches('/')
                .ends_with(HTTP_LOGS_PATH)
            {
                return Err(Error::InvalidConfigValue(format!(
                    "endpoint must be the base URL without \"{HTTP_LOGS_PATH}\", which the sink appends"
                )));
            }
        }
    }
    Ok(endpoint)
}

fn parse_duration(value: Option<&str>, default: &str, field: &str) -> Result<Duration, Error> {
    let value = value.unwrap_or(default);
    humantime::parse_duration(value).map_err(|_| {
        Error::InvalidConfigValue(format!(
            "{field} \"{value}\" is not a duration such as \"10s\" or \"500ms\""
        ))
    })
}

/// The endpoint without credentials or query string, safe to log.
fn endpoint_for_log(endpoint: &Url) -> Url {
    let mut url = endpoint.clone();
    // Both only fail for URLs that cannot carry credentials in the first place.
    let _: Option<()> = url.set_username("").ok();
    let _: Option<()> = url.set_password(None).ok();
    url.set_query(None);
    url
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc_receiver::{
        Received, Reply, ScriptedReceiver, refusal, refusal_with_retry_info,
    };
    use iggy_connector_sdk::Schema;
    use opentelemetry_proto::tonic::collector::logs::v1::{
        ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
    };
    use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use prost::Message;
    use wiremock::matchers::{any, body_bytes};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_config() -> OtlpSinkConfig {
        OtlpSinkConfig {
            endpoint: "http://localhost:4318".to_owned(),
            protocol: None,
            encoding: None,
            compression: None,
            headers: None,
            timeout: None,
            max_retries: None,
            retry_delay: None,
            max_retry_delay: None,
            max_request_bytes: None,
            resource_attributes: None,
            include_metadata: None,
            verbose_logging: None,
        }
    }

    fn open(sink: &mut OtlpSink) -> Result<(), Error> {
        tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(sink.open())
    }

    fn topic() -> TopicMetadata {
        TopicMetadata {
            stream: "s".to_owned(),
            topic: "t".to_owned(),
        }
    }

    fn raw_metadata() -> MessagesMetadata {
        MessagesMetadata {
            partition_id: 0,
            current_offset: 0,
            schema: Schema::Raw,
        }
    }

    fn raw_message(payload: Vec<u8>) -> ConsumedMessage {
        ConsumedMessage {
            id: 1,
            offset: 0,
            checksum: 0,
            timestamp: 0,
            origin_timestamp: 0,
            headers: None,
            payload: iggy_connector_sdk::Payload::Raw(payload),
        }
    }

    /// An encoded export request of one log record with this body.
    fn request_with_body(body: &str) -> Vec<u8> {
        let record = LogRecord {
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(body.to_owned())),
            }),
            ..Default::default()
        };
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![record],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec()
    }

    #[test]
    fn given_minimal_config_should_apply_defaults() {
        let settings = Settings::resolve(1, &test_config()).expect("valid config");

        assert_eq!(settings.protocol, Protocol::HttpProtobuf);
        assert!(!settings.gzip);
        assert_eq!(settings.timeout, Duration::from_secs(10));
        assert_eq!(settings.retry.max_attempts, DEFAULT_MAX_RETRIES);
        assert_eq!(settings.retry.base_delay, Duration::from_secs(1));
        assert_eq!(settings.retry.max_delay, Duration::from_secs(10));
        assert_eq!(settings.max_request_bytes, DEFAULT_MAX_REQUEST_BYTES);
        assert!(matches!(settings.packing, Packing::OtlpProto));

        let mut config = test_config();
        config.encoding = Some(Encoding::LogRecord);
        let log_record_settings = Settings::resolve(1, &config).expect("valid config");

        assert!(matches!(
            &log_record_settings.packing,
            Packing::LogRecord(template) if template.include_metadata
        ));
    }

    #[test]
    fn given_toml_config_should_parse_every_field() {
        let config: OtlpSinkConfig = toml::from_str(
            r#"
            endpoint = "https://otlp.example.com:4317"
            protocol = "grpc"
            encoding = "log_record"
            compression = "gzip"
            timeout = "5s"
            max_retries = 5
            retry_delay = "200ms"
            max_retry_delay = "3s"
            max_request_bytes = 1048576
            include_metadata = false
            verbose_logging = true

            [headers]
            authorization = "Bearer secret-token"

            [resource_attributes]
            "service.name" = "checkout"
            "#,
        )
        .expect("valid config");

        assert_eq!(config.protocol, Some(Protocol::Grpc));
        assert_eq!(config.encoding, Some(Encoding::LogRecord));
        assert_eq!(config.include_metadata, Some(false));
        assert_eq!(
            config.resource_attributes,
            Some(BTreeMap::from([(
                "service.name".to_owned(),
                "checkout".to_owned()
            )]))
        );
        assert_eq!(config.compression, Some(Compression::Gzip));
        assert_eq!(config.max_retries, Some(5));
        assert_eq!(config.max_request_bytes, Some(1_048_576));
        let headers = config.headers.expect("headers");
        assert_eq!(
            headers["authorization"].expose_secret(),
            "Bearer secret-token"
        );
    }

    #[test]
    fn given_unknown_config_key_should_fail_to_parse() {
        let error = toml::from_str::<OtlpSinkConfig>(
            r#"
            endpoint = "http://localhost:4318"
            max_retry = 5
            "#,
        )
        .expect_err("max_retry is not a key");

        assert!(
            error.to_string().contains("unknown field `max_retry`"),
            "{error}"
        );
    }

    #[test]
    fn given_protocol_names_should_parse_as_the_otlp_exporter_variable_names_them() {
        #[derive(Deserialize)]
        struct Named {
            protocol: Protocol,
        }
        let parse = |name: &str| {
            toml::from_str::<Named>(&format!("protocol = \"{name}\"")).map(|named| named.protocol)
        };

        assert_eq!(parse("grpc"), Ok(Protocol::Grpc));
        assert_eq!(parse("http/protobuf"), Ok(Protocol::HttpProtobuf));
        assert_eq!(parse("http"), Ok(Protocol::HttpProtobuf));
        // The sink has no OTLP/JSON transport.
        assert!(parse("http/json").is_err());
        assert!(parse("GRPC").is_err());
        for protocol in [Protocol::Grpc, Protocol::HttpProtobuf] {
            assert_eq!(parse(&protocol.to_string()), Ok(protocol));
        }
    }

    #[test]
    fn given_header_secret_should_not_appear_in_debug_output() {
        for protocol in [Protocol::HttpProtobuf, Protocol::Grpc] {
            let mut config = test_config();
            config.protocol = Some(protocol);
            config.headers = Some(HashMap::from([(
                "authorization".to_owned(),
                SecretString::from("Bearer secret-token"),
            )]));
            let mut sink = OtlpSink::new(1, config);
            assert!(!format!("{sink:?}").contains("secret-token"));

            open(&mut sink).expect("valid config");

            assert!(sink.opened.is_some());
            assert!(
                !format!("{sink:?}").contains("secret-token"),
                "the {protocol} exporter shows the header value"
            );
        }
    }

    #[test]
    fn given_bundled_example_config_should_parse() {
        #[derive(Deserialize)]
        struct ConnectorFile {
            plugin_config: OtlpSinkConfig,
        }

        let file: ConnectorFile =
            toml::from_str(include_str!("../config.toml")).expect("config.toml parses");

        assert_eq!(file.plugin_config.endpoint, "http://localhost:4318");
    }

    #[test]
    fn given_zero_max_request_bytes_should_fail_open() {
        let mut config = test_config();
        config.max_request_bytes = Some(0);
        let mut sink = OtlpSink::new(1, config);

        assert!(matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))));
    }

    // A gRPC message states its length in four bytes.
    #[test]
    fn given_grpc_max_request_bytes_above_the_longest_grpc_message_should_fail_open() {
        let longest = usize::try_from(u32::MAX).expect("a usize of 32 bits or more");
        for (protocol, max_request_bytes, opens) in [
            (Protocol::Grpc, longest, true),
            (Protocol::Grpc, longest + 1, false),
            (Protocol::HttpProtobuf, longest + 1, true),
        ] {
            let mut config = test_config();
            config.protocol = Some(protocol);
            config.max_request_bytes = Some(max_request_bytes);
            let mut sink = OtlpSink::new(1, config);

            let result = open(&mut sink);

            if opens {
                assert!(
                    result.is_ok(),
                    "{protocol:?} {max_request_bytes}: {result:?}"
                );
            } else {
                assert!(
                    matches!(result, Err(Error::InvalidConfigValue(_))),
                    "{protocol:?} {max_request_bytes}: {result:?}"
                );
            }
        }
    }

    #[test]
    fn given_log_record_limit_without_room_for_a_record_should_fail_open() {
        let empty_request_len = LogRecordTemplate::new(&BTreeMap::new(), true).request_len(0);
        let mut config = test_config();
        config.encoding = Some(Encoding::LogRecord);
        config.max_request_bytes = Some(empty_request_len);
        let mut too_small = OtlpSink::new(1, config.clone());
        config.max_request_bytes = Some(empty_request_len + 1);
        let mut large_enough = OtlpSink::new(2, config);

        assert!(matches!(
            open(&mut too_small),
            Err(Error::InvalidConfigValue(_))
        ));
        assert!(open(&mut large_enough).is_ok());
    }

    #[test]
    fn given_empty_resource_attribute_key_should_fail_open() {
        let mut config = test_config();
        config.encoding = Some(Encoding::LogRecord);
        config.resource_attributes = Some(BTreeMap::from([(String::new(), "checkout".to_owned())]));
        let mut sink = OtlpSink::new(1, config);

        assert!(matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))));
    }

    #[test]
    fn given_otlp_proto_limit_below_log_record_overhead_should_open() {
        let mut config = test_config();
        config.max_request_bytes = Some(1);
        let mut sink = OtlpSink::new(1, config);

        assert!(open(&mut sink).is_ok());
    }

    #[test]
    fn given_log_record_fields_with_otlp_proto_should_open_and_ignore_them() {
        let mut config = test_config();
        config.include_metadata = Some(false);
        config.resource_attributes = Some(BTreeMap::from([(
            "service.name".to_owned(),
            "checkout".to_owned(),
        )]));

        let settings = Settings::resolve(1, &config).expect("ignored, not rejected");

        assert!(matches!(settings.packing, Packing::OtlpProto));
    }

    #[test]
    fn given_unreachable_endpoint_should_open_without_contacting_it() {
        for protocol in [Protocol::HttpProtobuf, Protocol::Grpc] {
            let mut config = test_config();
            config.protocol = Some(protocol);
            // Port 9 (discard) is closed on test hosts, so a connect would be refused.
            config.endpoint = "http://127.0.0.1:9".to_owned();
            let mut sink = OtlpSink::new(1, config);

            assert!(open(&mut sink).is_ok(), "{protocol}");
            let exporter = sink.opened.as_ref().map(|opened| &opened.exporter);
            assert_eq!(
                exporter.is_some_and(Exporter::is_grpc),
                protocol == Protocol::Grpc,
                "{protocol} opened {exporter:?}"
            );
        }
    }

    #[test]
    fn given_grpc_endpoint_with_more_than_host_and_port_should_fail_open() {
        for endpoint in [
            "http://localhost:4317/v1/logs",
            "https://otlp.example.com/otlp",
            "https://otlp.example.com:4317/?key=abc",
            "https://user:secret@otlp.example.com:4317",
            "https://token@otlp.example.com:4317",
            "https://:secret@otlp.example.com:4317",
            "http://localhost:4317/#logs",
        ] {
            let mut config = test_config();
            config.protocol = Some(Protocol::Grpc);
            config.endpoint = endpoint.to_owned();
            let mut sink = OtlpSink::new(1, config);

            let result = open(&mut sink);

            assert!(
                matches!(result, Err(Error::InvalidConfigValue(_))),
                "gRPC would send no path, query, fragment or credentials of {endpoint}"
            );
            assert!(
                !format!("{result:?}").contains("secret"),
                "the error shows the credentials"
            );
        }
    }

    #[test]
    fn given_grpc_endpoint_of_host_and_port_should_open() {
        for endpoint in [
            "http://localhost:4317",
            "http://localhost:4317/",
            "https://otlp.example.com",
        ] {
            let mut config = test_config();
            config.protocol = Some(Protocol::Grpc);
            config.endpoint = endpoint.to_owned();
            let mut sink = OtlpSink::new(1, config);

            assert!(open(&mut sink).is_ok(), "{endpoint}");
        }
    }

    #[test]
    fn given_endpoint_that_is_not_a_url_should_fail_open() {
        let mut config = test_config();
        config.endpoint = "not a url".to_owned();
        let mut sink = OtlpSink::new(1, config);

        assert!(matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))));
        assert!(sink.opened.is_none());
    }

    #[test]
    fn given_endpoint_that_ends_with_the_logs_path_should_fail_open() {
        for endpoint in [
            "http://localhost:4318/v1/logs",
            "https://otlp.example.com/otlp/v1/logs/",
        ] {
            let mut config = test_config();
            config.endpoint = endpoint.to_owned();
            let mut sink = OtlpSink::new(1, config);

            assert!(
                matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))),
                "{endpoint} would get the logs path twice"
            );
        }
    }

    #[test]
    fn given_header_names_that_differ_only_in_case_should_fail_open() {
        let mut config = test_config();
        config.headers = Some(HashMap::from([
            ("Authorization".to_owned(), SecretString::from("a")),
            ("authorization".to_owned(), SecretString::from("b")),
        ]));
        let mut sink = OtlpSink::new(1, config);

        assert!(matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))));
    }

    /// Open a sink of `protocol` with the header `name`.
    fn open_with_header(protocol: Protocol, name: &str) -> Result<(), Error> {
        let mut config = test_config();
        config.protocol = Some(protocol);
        config.headers = Some(HashMap::from([(
            name.to_owned(),
            SecretString::from("gzip"),
        )]));
        open(&mut OtlpSink::new(1, config))
    }

    #[test]
    fn given_reserved_header_should_point_to_compression_only_for_an_encoding() {
        for (protocol, name, names_compression) in [
            (Protocol::HttpProtobuf, "Content-Encoding", true),
            (Protocol::HttpProtobuf, "content-type", false),
            (Protocol::Grpc, "grpc-encoding", true),
            (Protocol::Grpc, "grpc-accept-encoding", true),
            // `compression` chooses the content encoding, and not the framing of HTTP/1.
            (Protocol::Grpc, "Transfer-Encoding", false),
            (Protocol::Grpc, "content-length", false),
            (Protocol::Grpc, "grpc-status", false),
        ] {
            let result = open_with_header(protocol, name);
            let Err(Error::InvalidConfigValue(message)) = result else {
                panic!("{name} must fail open, got {result:?}");
            };
            assert!(message.contains(name), "{message}");
            assert_eq!(
                message.contains("compression"),
                names_compression,
                "{message}"
            );
        }
    }

    #[test]
    fn given_header_that_the_sink_sets_itself_should_fail_open() {
        for name in ["Content-Type", "content-encoding"] {
            assert!(
                matches!(
                    open_with_header(Protocol::HttpProtobuf, name),
                    Err(Error::InvalidConfigValue(_))
                ),
                "{name} would contradict what the sink sends"
            );
        }
        for name in [
            "Content-Type",
            "content-length",
            "Connection",
            "Host",
            "keep-alive",
            "proxy-connection",
            "transfer-encoding",
            "upgrade",
            "TE",
            "grpc-timeout",
            "Grpc-Encoding",
            "grpc-status",
        ] {
            assert!(
                matches!(
                    open_with_header(Protocol::Grpc, name),
                    Err(Error::InvalidConfigValue(_))
                ),
                "gRPC sets or drops {name}, or fails the call for it"
            );
        }
        // A name that only one transport sets is an ordinary header for the other.
        for (protocol, name) in [
            (Protocol::HttpProtobuf, "grpc-timeout"),
            (Protocol::HttpProtobuf, "te"),
            (Protocol::HttpProtobuf, "host"),
            (Protocol::Grpc, "content-encoding"),
            (Protocol::Grpc, "x-grpc-tenant"),
        ] {
            assert!(
                open_with_header(protocol, name).is_ok(),
                "{protocol} leaves {name} to the config"
            );
        }
    }

    #[test]
    fn given_endpoint_without_scheme_should_fail_open() {
        for protocol in [Protocol::HttpProtobuf, Protocol::Grpc] {
            let mut config = test_config();
            config.protocol = Some(protocol);
            config.endpoint = "localhost:4318".to_owned();
            let mut sink = OtlpSink::new(1, config);

            assert!(
                matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))),
                "{protocol}"
            );
        }
    }

    /// Consume `messages` with a gRPC sink of `configure`'s config, against a receiver that
    /// gives `replies`. Returns the result, the requests received and the sink.
    fn consume_over_grpc(
        replies: impl IntoIterator<Item = Reply>,
        configure: impl FnOnce(&mut OtlpSinkConfig),
        messages: Vec<ConsumedMessage>,
    ) -> (Result<(), Error>, Vec<ExportLogsServiceRequest>, OtlpSink) {
        let (result, received, sink) = receive_over_grpc(replies, configure, messages);
        let requests = received
            .into_iter()
            .map(|received| received.request)
            .collect();
        (result, requests, sink)
    }

    /// The time from the first export that the receiver got to the second, which no setup of
    /// the test is part of.
    fn time_between_two_exports(received: &[Received]) -> Duration {
        let [first, second] = received else {
            panic!("the receiver got {} exports, not two", received.len());
        };
        second.at.duration_since(first.at)
    }

    /// Like `consume_over_grpc`, with the metadata and the time of each export.
    fn receive_over_grpc(
        replies: impl IntoIterator<Item = Reply>,
        configure: impl FnOnce(&mut OtlpSinkConfig),
        messages: Vec<ConsumedMessage>,
    ) -> (Result<(), Error>, Vec<Received>, OtlpSink) {
        tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(async {
                let receiver = ScriptedReceiver::new(replies);
                let running = receiver.start().await;
                let mut config = test_config();
                config.protocol = Some(Protocol::Grpc);
                config.endpoint = running.endpoint();
                config.max_retries = Some(3);
                config.retry_delay = Some("1ms".to_owned());
                config.max_retry_delay = Some("2ms".to_owned());
                configure(&mut config);
                let mut sink = OtlpSink::new(1, config);
                sink.open().await.expect("valid config");

                let result = sink.consume(&topic(), raw_metadata(), messages).await;
                (result, receiver.take_received(), sink)
            })
    }

    fn decoded(request: &[u8]) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest::decode(request).expect("valid request")
    }

    #[test]
    fn given_grpc_protocol_should_export_the_messages_of_a_batch() {
        let first = request_with_body("first");
        let second = request_with_body("second");
        let mut both = decoded(&first);
        both.resource_logs.extend(decoded(&second).resource_logs);

        let (result, received, sink) =
            consume_over_grpc([], |_| {}, vec![raw_message(first), raw_message(second)]);

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(received, [both]);
        assert_eq!(sink.counters.messages_sent.load(Ordering::Relaxed), 2);
        assert_eq!(sink.counters.retries.load(Ordering::Relaxed), 0);
    }

    // The sink compresses the gRPC message and tonic names its encoding, so the two must agree.
    // The receiver reads a request with or without compression, so the encoding is checked too.
    #[test]
    fn given_grpc_protocol_with_gzip_should_export_a_compressed_request_the_receiver_can_read() {
        let request = request_with_body("compressed");

        let (result, received, _) = receive_over_grpc(
            [],
            |config| config.compression = Some(Compression::Gzip),
            vec![raw_message(request.clone())],
        );

        assert!(result.is_ok(), "{result:?}");
        let [received] = received.as_slice() else {
            panic!("expected one export, got {}", received.len());
        };
        assert_eq!(received.request, decoded(&request));
        let encoding = received.metadata.get("grpc-encoding");
        assert_eq!(encoding.and_then(|value| value.to_str().ok()), Some("gzip"));
    }

    #[test]
    fn given_grpc_receiver_out_of_resources_that_asks_for_a_retry_should_send_the_same_request() {
        let request = request_with_body("retried");

        let (result, received, sink) = consume_over_grpc(
            [
                refusal_with_retry_info(tonic::Code::ResourceExhausted, Duration::ZERO),
                Ok(ExportLogsServiceResponse::default()),
            ],
            |_| {},
            vec![raw_message(request.clone())],
        );

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(received, [decoded(&request), decoded(&request)]);
        assert_eq!(sink.counters.retries.load(Ordering::Relaxed), 1);
    }

    // The specification retries `RESOURCE_EXHAUSTED` only when the receiver says that it can
    // recover. grpc-go receivers send it without a `RetryInfo` for a request above their size
    // limit, which they would refuse again.
    #[test]
    fn given_grpc_receiver_out_of_resources_that_asks_for_no_retry_should_not_retry() {
        let (result, received, sink) = consume_over_grpc(
            [refusal(tonic::Code::ResourceExhausted)],
            |_| {},
            vec![raw_message(request_with_body("refused"))],
        );

        assert!(
            matches!(result, Err(Error::PermanentHttpError(_))),
            "{result:?}"
        );
        assert_eq!(received.len(), 1);
        assert_eq!(sink.counters.retries.load(Ordering::Relaxed), 0);
    }

    // The runtime has committed the offsets, so giving up here loses the export. A receiver
    // that sends a `RetryInfo` has said that the request itself is fine.
    #[test]
    fn given_grpc_retry_info_for_a_message_above_max_request_bytes_should_retry() {
        for code in [tonic::Code::ResourceExhausted, tonic::Code::OutOfRange] {
            let request = request_with_body("larger than the limit");
            let limit = request.len() - 1;

            let (result, received, _) = consume_over_grpc(
                [
                    refusal_with_retry_info(code, Duration::ZERO),
                    Ok(ExportLogsServiceResponse::default()),
                ],
                |config| config.max_request_bytes = Some(limit),
                vec![raw_message(request)],
            );

            assert!(result.is_ok(), "{code:?}: {result:?}");
            assert_eq!(received.len(), 2, "{code:?}");
        }
    }

    #[test]
    fn given_grpc_retry_info_should_wait_for_the_delay_it_asks_for() {
        let asked = Duration::from_millis(300);

        let (result, received, _) = receive_over_grpc(
            [
                refusal_with_retry_info(tonic::Code::Unavailable, asked),
                Ok(ExportLogsServiceResponse::default()),
            ],
            |config| config.max_retry_delay = Some("1s".to_owned()),
            vec![raw_message(request_with_body("throttled"))],
        );

        assert!(result.is_ok(), "{result:?}");
        let waited = time_between_two_exports(&received);
        assert!(waited >= asked, "{waited:?}");
    }

    // `consume` does not return while it waits, so a receiver must not hold it for longer
    // than the operator allowed for one backoff.
    #[test]
    fn given_grpc_retry_info_above_max_retry_delay_should_retry_under_that_cap() {
        let (result, received, _) = receive_over_grpc(
            [
                refusal_with_retry_info(tonic::Code::Unavailable, Duration::from_secs(30)),
                Ok(ExportLogsServiceResponse::default()),
            ],
            |config| config.max_retry_delay = Some("100ms".to_owned()),
            vec![raw_message(request_with_body("throttled"))],
        );

        assert!(result.is_ok(), "{result:?}");
        let waited = time_between_two_exports(&received);
        // Past the cap the wait is drawn from the jitter window just below it.
        assert!(
            waited >= Duration::from_millis(80),
            "the RetryInfo must lengthen the 1ms backoff, waited {waited:?}"
        );
        assert!(
            waited < Duration::from_secs(5),
            "a RetryInfo of 30s must be capped at the 100ms max_retry_delay, waited {waited:?}"
        );
    }

    // The specification retries `OUT_OF_RANGE`. A tonic receiver sends it for a request above
    // its size limit, and the sink does not guess that from the size of its own request.
    #[test]
    fn given_grpc_out_of_range_should_use_every_attempt_whatever_the_size_of_the_request() {
        let request = request_with_body("refused");
        for limit in [request.len(), request.len() - 1] {
            let (result, received, sink) = consume_over_grpc(
                [refusal(tonic::Code::OutOfRange)],
                |config| config.max_request_bytes = Some(limit),
                vec![raw_message(request.clone())],
            );

            assert!(
                matches!(result, Err(Error::CannotStoreData(_))),
                "limit {limit}: {result:?}"
            );
            assert_eq!(received.len(), 3, "limit {limit}");
            assert_eq!(sink.counters.messages_failed.load(Ordering::Relaxed), 1);
        }
    }

    // The request that got the `RetryInfo` has no attempt left to wait before, so the next
    // request would reach a receiver that asked for a pause.
    #[test]
    fn given_grpc_retry_info_on_the_last_attempt_should_hold_the_next_request() {
        let asked = Duration::from_millis(300);
        let refused = request_with_body("to refuse");
        let accepted = request_with_body("to accept");
        // Room for one of the two messages, so each is a request of its own.
        let limit = refused.len();

        let (result, received, _) = receive_over_grpc(
            [
                refusal_with_retry_info(tonic::Code::Unavailable, asked),
                Ok(ExportLogsServiceResponse::default()),
            ],
            |config| {
                config.max_retries = Some(1);
                config.max_retry_delay = Some("1s".to_owned());
                config.max_request_bytes = Some(limit);
            },
            vec![raw_message(refused.clone()), raw_message(accepted.clone())],
        );

        assert!(
            matches!(result, Err(Error::CannotStoreData(_))),
            "{result:?}"
        );
        let waited = time_between_two_exports(&received);
        assert!(waited >= asked, "{waited:?}");
        let requests: Vec<_> = received.into_iter().map(|export| export.request).collect();
        assert_eq!(requests, [decoded(&refused), decoded(&accepted)]);
    }

    #[test]
    fn given_grpc_outage_during_a_message_above_max_request_bytes_should_retry() {
        let request = request_with_body("larger than the limit");
        let limit = request.len() - 1;

        let (result, received, _) = consume_over_grpc(
            [
                refusal(tonic::Code::Unavailable),
                Ok(ExportLogsServiceResponse::default()),
            ],
            |config| config.max_request_bytes = Some(limit),
            vec![raw_message(request)],
        );

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(received.len(), 2);
    }

    #[test]
    fn given_grpc_status_that_a_retry_cannot_fix_should_not_retry() {
        let (result, received, _) = consume_over_grpc(
            [refusal(tonic::Code::InvalidArgument)],
            |_| {},
            vec![raw_message(request_with_body("refused"))],
        );

        assert!(
            matches!(result, Err(Error::PermanentHttpError(_))),
            "{result:?}"
        );
        assert_eq!(received.len(), 1);
    }

    #[test]
    fn given_grpc_partial_success_should_count_the_rejected_records() {
        let partial = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 2,
                error_message: "dropped".to_owned(),
            }),
        };

        let (result, received, sink) = consume_over_grpc(
            [Ok(partial)],
            |_| {},
            vec![raw_message(request_with_body("partly rejected"))],
        );

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(received.len(), 1);
        assert_eq!(sink.counters.items_rejected.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn given_zero_timeout_should_fail_open() {
        let mut config = test_config();
        config.timeout = Some("0s".to_owned());
        let mut sink = OtlpSink::new(1, config);

        assert!(matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))));
    }

    #[test]
    fn given_grpc_timeout_longer_than_a_call_can_state_should_fail_open() {
        for protocol in [Protocol::Grpc, Protocol::HttpProtobuf] {
            let mut config = test_config();
            config.protocol = Some(protocol);
            config.timeout = Some("99999999h 1s".to_owned());
            let mut sink = OtlpSink::new(1, config);

            let result = open(&mut sink);

            match protocol {
                Protocol::Grpc => assert!(
                    matches!(result, Err(Error::InvalidConfigValue(_))),
                    "{result:?}"
                ),
                Protocol::HttpProtobuf => assert!(result.is_ok(), "{result:?}"),
            }
        }
    }

    // tonic panics on a timeout that takes more than eight digits of hours.
    #[test]
    fn given_longest_grpc_timeout_should_export_and_state_it_in_hours() {
        let (result, received, _) = receive_over_grpc(
            [Ok(ExportLogsServiceResponse::default())],
            |config| config.timeout = Some("99999999h".to_owned()),
            vec![raw_message(request_with_body("exported"))],
        );

        assert!(result.is_ok(), "{result:?}");
        let timeouts: Vec<_> = received
            .iter()
            .map(|received| received.metadata.get("grpc-timeout"))
            .collect();
        assert_eq!(timeouts.len(), 1);
        assert_eq!(
            timeouts[0].and_then(|timeout| timeout.to_str().ok()),
            Some("99999999H")
        );
    }

    // On one thread a cancelled task stops only when the runtime gets to run it, which it
    // cannot do before `close` returns unless `close` waits.
    #[test]
    fn given_close_should_return_after_the_tasks_of_the_grpc_channel_have_stopped() {
        let (unanswered, alive_before, alive_after) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(async {
                // It accepts no connection, so the export connects and gets no answer.
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind");
                let mut config = test_config();
                config.protocol = Some(Protocol::Grpc);
                config.endpoint = format!("http://{}", listener.local_addr().expect("address"));
                let mut sink = OtlpSink::new(1, config);
                sink.open().await.expect("valid config");
                let topic = topic();
                let export = sink.consume(
                    &topic,
                    raw_metadata(),
                    vec![raw_message(request_with_body("unanswered"))],
                );
                let unanswered = tokio::time::timeout(Duration::from_millis(200), export)
                    .await
                    .is_err();
                let metrics = tokio::runtime::Handle::current().metrics();
                let alive_before = metrics.num_alive_tasks();

                sink.close().await.expect("close");
                (unanswered, alive_before, metrics.num_alive_tasks())
            });

        assert!(unanswered, "the export ended");
        assert!(alive_before > 0, "the channel has no task");
        assert_eq!(alive_after, 0, "a task of the channel still runs");
    }

    #[test]
    fn given_unparsable_duration_should_fail_open() {
        let mut config = test_config();
        config.retry_delay = Some("fast".to_owned());
        let mut sink = OtlpSink::new(1, config);

        assert!(matches!(open(&mut sink), Err(Error::InvalidConfigValue(_))));
    }

    #[test]
    fn given_consume_before_open_should_fail() {
        let sink = OtlpSink::new(1, test_config());
        let result = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(sink.consume(&topic(), raw_metadata(), vec![raw_message(vec![])]));

        assert!(matches!(result, Err(Error::InitError(_))));
    }

    #[test]
    fn given_failed_export_and_dropped_message_should_return_the_export_failure() {
        let mut config = test_config();
        // Port 9 (discard) is closed on test hosts, so the export is refused.
        config.endpoint = "http://127.0.0.1:9".to_owned();
        config.max_retries = Some(1);
        let mut sink = OtlpSink::new(1, config);
        let valid = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs::default()],
        }
        .encode_to_vec();

        let result = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(async {
                sink.open().await.expect("valid config");
                sink.consume(
                    &topic(),
                    raw_metadata(),
                    vec![raw_message(vec![0xff, 0xff]), raw_message(valid)],
                )
                .await
            });

        assert!(
            matches!(result, Err(Error::CannotStoreData(_))),
            "{result:?}"
        );
    }

    #[test]
    fn given_failed_request_should_still_send_the_next_request_of_the_batch() {
        let refused = request_with_body("to refuse");
        let accepted = request_with_body("to accept");

        let (result, received) = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(async {
                let server = MockServer::start().await;
                Mock::given(body_bytes(refused.clone()))
                    .respond_with(ResponseTemplate::new(400))
                    .mount(&server)
                    .await;
                Mock::given(body_bytes(accepted.clone()))
                    .respond_with(ResponseTemplate::new(200))
                    .mount(&server)
                    .await;
                let mut config = test_config();
                config.endpoint = server.uri();
                // Room for one of the two messages, so each is a request of its own.
                config.max_request_bytes = Some(refused.len());
                let mut sink = OtlpSink::new(1, config);
                sink.open().await.expect("valid config");

                let result = sink
                    .consume(
                        &topic(),
                        raw_metadata(),
                        vec![raw_message(refused.clone()), raw_message(accepted.clone())],
                    )
                    .await;
                (result, server.received_requests().await.unwrap_or_default())
            });

        assert!(
            matches!(result, Err(Error::PermanentHttpError(_))),
            "{result:?}"
        );
        let bodies: Vec<_> = received.iter().map(|request| &request.body).collect();
        assert_eq!(bodies, [&refused, &accepted]);
    }

    /// Answers the first export with `status` and a `Retry-After` header, and the second with
    /// a 200. Returns how long `consume` took, which is the one wait between them.
    fn consume_through_one_throttled_export(
        status: u16,
        retry_after: &str,
        max_retry_delay: &str,
    ) -> Duration {
        let request = request_with_body("throttled");

        tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(async {
                let server = MockServer::start().await;
                Mock::given(body_bytes(request.clone()))
                    .respond_with(
                        ResponseTemplate::new(status).insert_header("Retry-After", retry_after),
                    )
                    .up_to_n_times(1)
                    .mount(&server)
                    .await;
                Mock::given(body_bytes(request.clone()))
                    .respond_with(ResponseTemplate::new(200))
                    .mount(&server)
                    .await;
                let mut config = test_config();
                config.endpoint = server.uri();
                config.max_retries = Some(2);
                config.retry_delay = Some("1ms".to_owned());
                config.max_retry_delay = Some(max_retry_delay.to_owned());
                let mut sink = OtlpSink::new(1, config);
                sink.open().await.expect("valid config");

                let started = Instant::now();
                sink.consume(&topic(), raw_metadata(), vec![raw_message(request.clone())])
                    .await
                    .expect("the retry should succeed");
                started.elapsed()
            })
    }

    // As over gRPC: the request that got the `Retry-After` has no attempt left to wait before.
    #[test]
    fn given_retry_after_on_the_last_attempt_should_hold_the_next_request() {
        let refused = request_with_body("to refuse");
        let accepted = request_with_body("to accept");

        let (result, elapsed, received) = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(async {
                let server = MockServer::start().await;
                Mock::given(body_bytes(refused.clone()))
                    .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "1"))
                    .mount(&server)
                    .await;
                Mock::given(body_bytes(accepted.clone()))
                    .respond_with(ResponseTemplate::new(200))
                    .mount(&server)
                    .await;
                let mut config = test_config();
                config.endpoint = server.uri();
                config.max_retries = Some(1);
                config.max_retry_delay = Some("5s".to_owned());
                // Room for one of the two messages, so each is a request of its own.
                config.max_request_bytes = Some(refused.len());
                let mut sink = OtlpSink::new(1, config);
                sink.open().await.expect("valid config");

                let started = Instant::now();
                let result = sink
                    .consume(
                        &topic(),
                        raw_metadata(),
                        vec![raw_message(refused.clone()), raw_message(accepted.clone())],
                    )
                    .await;
                let elapsed = started.elapsed();
                (
                    result,
                    elapsed,
                    server.received_requests().await.unwrap_or_default(),
                )
            });

        assert!(
            matches!(result, Err(Error::CannotStoreData(_))),
            "{result:?}"
        );
        let bodies: Vec<_> = received.iter().map(|request| &request.body).collect();
        assert_eq!(bodies, [&refused, &accepted]);
        assert!(elapsed >= Duration::from_secs(1), "{elapsed:?}");
    }

    #[test]
    fn given_retry_after_within_max_retry_delay_should_wait_the_requested_delay() {
        let elapsed = consume_through_one_throttled_export(503, "1", "5s");

        assert!(
            elapsed >= Duration::from_secs(1),
            "Retry-After: 1 must hold the retry for a second, waited {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(4),
            "Retry-After: 1 must not wait the 5s max_retry_delay, waited {elapsed:?}"
        );
    }

    #[test]
    fn given_retry_after_past_max_retry_delay_should_wait_no_longer_than_max_retry_delay() {
        for status in [429, 503] {
            let elapsed = consume_through_one_throttled_export(status, "30", "100ms");

            // Past the cap the wait is drawn from the jitter window just below it.
            assert!(
                elapsed >= Duration::from_millis(80),
                "Retry-After on {status} must lengthen the 1ms backoff, waited {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(5),
                "Retry-After: 30 on {status} must be capped at the 100ms max_retry_delay, waited {elapsed:?}"
            );
        }
    }

    #[test]
    fn given_log_record_encoding_should_export_a_message_as_a_log_record() {
        let (result, received) = tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(async {
                let server = MockServer::start().await;
                Mock::given(any())
                    .respond_with(ResponseTemplate::new(200))
                    .mount(&server)
                    .await;
                let mut config = test_config();
                config.endpoint = server.uri();
                config.encoding = Some(Encoding::LogRecord);
                config.resource_attributes = Some(BTreeMap::from([(
                    "service.name".to_owned(),
                    "checkout".to_owned(),
                )]));
                let mut sink = OtlpSink::new(1, config);
                sink.open().await.expect("valid config");

                // Not an export request: the `otlp_proto` encoding drops this message.
                let mut message = raw_message(Vec::new());
                message.payload = iggy_connector_sdk::Payload::Text("user signed in".to_owned());
                let result = sink.consume(&topic(), raw_metadata(), vec![message]).await;
                (result, server.received_requests().await.unwrap_or_default())
            });

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(received.len(), 1);
        let request = ExportLogsServiceRequest::decode(received[0].body.as_slice())
            .expect("the body is an export request");
        let resource_logs = &request.resource_logs[0];
        let resource = resource_logs.resource.as_ref().expect("resource is set");
        assert_eq!(resource.attributes[0].key, "service.name");
        let record = &resource_logs.scope_logs[0].log_records[0];
        assert_eq!(
            record.body.as_ref().and_then(|body| body.value.as_ref()),
            Some(&any_value::Value::StringValue("user signed in".to_owned()))
        );
        assert!(
            record
                .attributes
                .iter()
                .any(|attribute| attribute.key == "iggy.stream"),
            "{:?}",
            record.attributes
        );
    }

    #[test]
    fn given_endpoint_with_credentials_should_redact_them_for_logs() {
        let endpoint = Url::parse("https://user:pass@otlp.example.com:4318/otlp?key=abc")
            .expect("valid endpoint");

        let logged = endpoint_for_log(&endpoint);

        assert_eq!(logged.as_str(), "https://otlp.example.com:4318/otlp");
    }

    #[test]
    fn given_counters_should_report_average_batch_latency() {
        let counters = Counters::default();
        counters.batches_sent.store(2, Ordering::Relaxed);
        counters
            .batch_latency_micros
            .store(3_000, Ordering::Relaxed);

        assert!(
            counters
                .to_string()
                .contains("average_batch_latency_ms: 1.500")
        );
    }

    #[test]
    fn given_attempts_should_count_only_retries() {
        let counters = Counters::default();

        counters.record_attempts(3, Duration::from_millis(1));
        counters.record_attempts(1, Duration::from_millis(1));

        assert_eq!(counters.retries.load(Ordering::Relaxed), 2);
    }
}
