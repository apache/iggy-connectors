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

//! OTLP transports. A request is encoded once and the same bytes are reused on every retry.

use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use futures::FutureExt as _;
use http::uri::PathAndQuery;
use http_body::Frame;
use hyper::rt::Executor;
use iggy_connector_sdk::Error;
use iggy_connector_sdk::retry::{requested_retry_after, retry_after_delay};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use prost::Message;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{StatusCode, Url};
use std::any::Any;
use std::error::Error as StdError;
use std::fmt;
use std::io::Write as _;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::body::Body;
use tonic::codec::CompressionEncoding;
use tonic::codegen::Service;
use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue, MetadataMap};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic_prost::ProstCodec;

const PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";
const MAX_ERROR_BODY_BYTES: usize = 512;
/// A success response holds at most a `partial_success` report, so this is plenty.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
/// The header or trailer that holds the status of a gRPC call.
const GRPC_STATUS: &str = "grpc-status";
/// The most that the response headers of a gRPC call can hold, the status and its details
/// among them. The trailers have the same limit, and h2 drops their fields above it.
const MAX_GRPC_HEADER_BYTES: u32 = 1024 * 1024;

/// Why one export attempt failed, and whether trying again could help.
#[derive(Debug)]
pub enum ExportError {
    /// `retry_after` is the delay the response asked for: `Retry-After` with `http/protobuf`,
    /// a `RetryInfo` with gRPC. With `http/protobuf` it is kept for every retried status.
    Transient {
        message: String,
        retry_after: Option<Duration>,
    },
    Permanent(String),
}

impl ExportError {
    /// Whether another attempt can succeed.
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Transient { .. })
    }

    /// The delay that the receiver asked for before the next attempt.
    pub const fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Transient { retry_after, .. } => *retry_after,
            Self::Permanent(_) => None,
        }
    }

    /// Classify a gRPC status the way the OTLP/gRPC specification does. A refused connection
    /// reaches us as `Unavailable`, so it is retried as well.
    ///
    /// `sent` is the code that the receiver refused the call with, if it sent one. A status
    /// is the receiver's only when tonic reports that code. Any other one tonic built itself:
    /// for a connection that failed, for an HTTP answer without a gRPC status, or for a
    /// response that it could not read.
    fn from_status(status: &tonic::Status, sent: Option<tonic::Code>) -> Self {
        let code = status.code();
        let from_receiver = sent == Some(code);
        let head = match (status.source(), sent) {
            // tonic built this status on the client and took its message from the source.
            (Some(_), _) => format!("gRPC {code:?}"),
            (None, _) if from_receiver => format!("gRPC {code:?}: {}", excerpt(status.message())),
            // tonic could not read the status that the receiver sent.
            (None, Some(sent)) => format!(
                "gRPC {code:?}, set by the client in place of {sent:?}: {}",
                excerpt(status.message())
            ),
            // tonic built this one as well, for an answer without a status that it could read.
            (None, None) => format!(
                "gRPC {code:?}, set by the client: {}",
                excerpt(status.message())
            ),
        };
        let message = with_causes(head, status.source());
        match (code, requested_retry_delay(status)) {
            // The codes that the specification retries, `ResourceExhausted` only with a
            // `RetryInfo`.
            (
                tonic::Code::Cancelled
                | tonic::Code::DeadlineExceeded
                | tonic::Code::Aborted
                | tonic::Code::Unavailable
                | tonic::Code::DataLoss,
                retry_after,
            )
            | (tonic::Code::ResourceExhausted, retry_after @ Some(_)) => Self::Transient {
                message,
                retry_after,
            },
            // The specification retries this one as well. tonic builds a status with the same
            // code for a response above the size that it reads, and that receiver has the
            // request.
            (tonic::Code::OutOfRange, retry_after) if from_receiver => Self::Transient {
                message,
                retry_after,
            },
            // tonic reports a connection that breaks during a call with one of these, built on
            // the client with the cause as its source. A stream that the peer resets comes the
            // same way, as `Internal` for most resets and as `ResourceExhausted` for
            // `ENHANCE_YOUR_CALM`, and is retried like a broken connection, although the
            // specification does not retry `Internal`, nor `ResourceExhausted` without a
            // `RetryInfo`. A reset with `INADEQUATE_SECURITY` comes as `PermissionDenied`, which
            // no arm retries. A status the server sent has no source, and neither has the one
            // for a response that does not decode or that ends without a status. The receiver
            // has that request, so trying again would export it twice.
            (tonic::Code::Unknown | tonic::Code::Internal | tonic::Code::ResourceExhausted, _)
                if status.source().is_some() =>
            {
                Self::Transient {
                    message,
                    retry_after: None,
                }
            }
            // `ResourceExhausted` without a `RetryInfo` is what grpc-go receivers, the
            // Collector among them, answer to a request above their size limit.
            (
                tonic::Code::Ok
                | tonic::Code::Unknown
                | tonic::Code::InvalidArgument
                | tonic::Code::NotFound
                | tonic::Code::AlreadyExists
                | tonic::Code::PermissionDenied
                | tonic::Code::FailedPrecondition
                | tonic::Code::ResourceExhausted
                | tonic::Code::OutOfRange
                | tonic::Code::Unimplemented
                | tonic::Code::Internal
                | tonic::Code::Unauthenticated,
                _,
            ) => Self::Permanent(message),
        }
    }

    /// Classify an HTTP status: 429, 502, 503 and 504 are retryable, and every other 4xx or
    /// 5xx is not. The OTLP/HTTP specification retries 408 as well.
    fn from_http_status(status: StatusCode, retry_after: Option<Duration>, body: &[u8]) -> Self {
        let excerpt = String::from_utf8_lossy(&body[..body.len().min(MAX_ERROR_BODY_BYTES)]);
        let message = format!("HTTP {status}: {excerpt}");
        match status {
            StatusCode::TOO_MANY_REQUESTS
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => Self::Transient {
                message,
                retry_after,
            },
            _ => Self::Permanent(message),
        }
    }

    fn from_reqwest(error: reqwest::Error) -> Self {
        let permanent = error.is_builder();
        let message = format!("HTTP request: {}", describe(error));
        if permanent {
            Self::Permanent(message)
        } else {
            Self::Transient {
                message,
                retry_after: None,
            }
        }
    }

    /// The receiver answered with a success status, so it has the request, but its
    /// `partial_success` report is lost. Trying again would export the request twice.
    fn unreadable_response(problem: fmt::Arguments<'_>) -> Self {
        Self::Permanent(format!(
            "the receiver accepted the request, but its response {problem}"
        ))
    }
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (Self::Transient { message, .. } | Self::Permanent(message)) = self;
        f.write_str(message)
    }
}

impl From<ExportError> for Error {
    fn from(error: ExportError) -> Self {
        match error {
            ExportError::Permanent(message) => Self::PermanentHttpError(message),
            ExportError::Transient { message, .. } => Self::CannotStoreData(message),
        }
    }
}

/// Settings shared by both transports, resolved once at `open()`. No `Debug`: the header
/// values are exposed secrets.
pub struct ExporterSettings<'a> {
    pub endpoint: &'a Url,
    /// The gRPC method of the signal, or its OTLP/HTTP path, which is appended to the
    /// endpoint's own path.
    pub path: &'static str,
    pub gzip: bool,
    pub timeout: Duration,
    /// The longest wait that the exporter follows when a receiver asks for one.
    pub max_retry_delay: Duration,
    pub headers: Vec<(String, String)>,
}

#[derive(Debug)]
pub struct Exporter {
    transport: Transport,
    throttle: Throttle,
}

#[derive(Debug)]
enum Transport {
    /// Boxed because the endpoint that it keeps is several times the size of the HTTP client.
    Grpc(Box<GrpcExporter>),
    Http(HttpExporter),
}

/// The bytes of one request, made once and sent on every attempt. A clone copies none of them.
#[derive(Debug, Clone)]
pub struct ExportBody {
    /// The prefix of a gRPC message. Empty with OTLP/HTTP, which sends the payload alone.
    prefix: Bytes,
    payload: Bytes,
}

/// The wait that a receiver asked for. It holds every attempt that follows: the retries of
/// the request that it answered, and the requests after that one, of every topic.
#[derive(Debug)]
struct Throttle {
    longest: Duration,
    /// No attempt starts before this time. Locked only to read or set it, never across an
    /// await.
    until: Mutex<Option<Instant>>,
}

impl Exporter {
    pub fn grpc(settings: &ExporterSettings<'_>) -> Result<Self, Error> {
        let transport = Transport::Grpc(Box::new(GrpcExporter::new(settings)?));
        Ok(Self::new(transport, settings))
    }

    pub fn http(settings: &ExporterSettings<'_>) -> Result<Self, Error> {
        let transport = Transport::Http(HttpExporter::new(settings)?);
        Ok(Self::new(transport, settings))
    }

    /// Prepare the bytes sent on every attempt of one request, compressed here, once.
    /// OTLP/HTTP sends them as the body, and gRPC as the one message of the call.
    pub fn prepare_body(&self, encoded: Vec<u8>) -> Result<ExportBody, Error> {
        match &self.transport {
            Transport::Grpc(grpc) => ExportBody::grpc(payload(encoded, grpc.gzip)?, grpc.gzip),
            Transport::Http(http) => Ok(ExportBody {
                prefix: Bytes::new(),
                payload: payload(encoded, http.gzip)?,
            }),
        }
    }

    /// One attempt. It starts once the wait that the receiver last asked for is over.
    pub async fn export(&self, body: ExportBody) -> Result<ExportLogsServiceResponse, ExportError> {
        self.throttle.wait().await;
        let result = match &self.transport {
            Transport::Grpc(grpc) => grpc.export(body).await,
            Transport::Http(http) => http.export(body.payload).await,
        };
        if let Err(error) = &result
            && let Some(requested) = error.retry_after()
        {
            self.throttle.hold(requested);
        }
        result
    }

    /// How long the next attempt waits at least, when a receiver asked for a wait that is not
    /// over yet.
    pub fn held_for(&self) -> Option<Duration> {
        self.throttle.remaining()
    }

    #[cfg(test)]
    pub const fn is_grpc(&self) -> bool {
        matches!(self.transport, Transport::Grpc(_))
    }

    /// Stop the transport. A gRPC connection is closed when this returns.
    pub async fn close(&self) {
        match &self.transport {
            Transport::Grpc(grpc) => grpc.tasks.close().await,
            Transport::Http(_) => {}
        }
    }

    fn new(transport: Transport, settings: &ExporterSettings<'_>) -> Self {
        Self {
            transport,
            throttle: Throttle {
                longest: settings.max_retry_delay,
                until: Mutex::default(),
            },
        }
    }
}

impl ExportBody {
    /// One gRPC message: its prefix, then its bytes, which are not copied. The prefix is one
    /// byte that says whether the message is compressed, and four bytes of its length.
    fn grpc(payload: Bytes, compressed: bool) -> Result<Self, Error> {
        let length = u32::try_from(payload.len()).map_err(|_| {
            Error::PermanentHttpError(format!(
                "the request of {} bytes is above the 4 GiB limit of a gRPC message",
                payload.len()
            ))
        })?;
        let [first, second, third, fourth] = length.to_be_bytes();
        let prefix = [u8::from(compressed), first, second, third, fourth];
        Ok(Self {
            prefix: Bytes::copy_from_slice(&prefix),
            payload,
        })
    }
}

impl Throttle {
    /// Returns once no wait is in force. The exports of several topics share the exporter, so
    /// an answer to another of them can ask for a longer wait during the sleep. The time is
    /// therefore read again after it.
    async fn wait(&self) {
        while let Some(until) = self.in_force() {
            tokio::time::sleep_until(until).await;
        }
    }

    fn remaining(&self) -> Option<Duration> {
        self.in_force()
            .map(|until| until.saturating_duration_since(Instant::now()))
    }

    /// The time that attempts wait for, while it is ahead.
    fn in_force(&self) -> Option<Instant> {
        let until = *self.until.lock().unwrap_or_else(PoisonError::into_inner);
        until.filter(|until| *until > Instant::now())
    }

    /// Hold the attempts that follow for `requested`, capped the way the SDK caps the wait
    /// before a retry. A wait that is in force already is never shortened.
    fn hold(&self, requested: Duration) {
        let delay = retry_after_delay(Some(requested), Duration::ZERO, self.longest);
        // No `Instant` is that far ahead on some platforms.
        let Some(until) = Instant::now().checked_add(delay) else {
            return;
        };
        let mut current = self.until.lock().unwrap_or_else(PoisonError::into_inner);
        if current.is_none_or(|current| current < until) {
            *current = Some(until);
        }
    }
}

#[derive(Debug)]
struct GrpcExporter {
    endpoint: Endpoint,
    /// Locked only to read or replace the channel, never across an await.
    current: Mutex<CurrentChannel>,
    tasks: Arc<Tasks>,
    path: PathAndQuery,
    metadata: MetadataMap,
    gzip: bool,
    timeout: Duration,
}

/// The channel that exports use.
#[derive(Debug, Clone)]
struct CurrentChannel {
    channel: Channel,
    /// Held by the exporter and by every call on the channel, so the tasks of the channel
    /// are cancelled after the last of them.
    in_use: Arc<ChannelUse>,
}

/// The tasks that tonic and hyper spawned for the channels of one exporter. They are
/// detached, and hyper keeps a request that the receiver gave no stream, with its connection,
/// after the channel is gone. A cancelled task holds its connection until it has stopped.
#[derive(Debug, Default)]
struct Tasks(Mutex<TaskList>);

#[derive(Debug, Default)]
struct TaskList {
    /// Set by `close`, after which no task starts.
    closed: bool,
    /// Each task with the generation of its channel, until it has stopped.
    running: Vec<(u64, JoinHandle<()>)>,
}

/// Its drop cancels the tasks of one channel.
#[derive(Debug)]
struct ChannelUse {
    generation: u64,
    tasks: Arc<Tasks>,
}

/// Spawns the tasks of one channel. The tasks own a copy of it, so it must not keep the
/// channel in use.
#[derive(Debug, Clone)]
struct ChannelExecutor(Weak<ChannelUse>);

impl GrpcExporter {
    /// Build the channel without connecting it. It connects on the first export and again
    /// after a connection drops, so a collector that starts after the sink is still reached.
    fn new(settings: &ExporterSettings<'_>) -> Result<Self, Error> {
        let metadata = metadata(&settings.headers)?;

        let mut endpoint = Endpoint::from_shared(settings.endpoint.to_string())
            .map_err(|error| Error::InvalidConfigValue(format!("endpoint: {error}")))?
            .connect_timeout(settings.timeout)
            // A ping that goes unanswered ends a connection whose peer died without a reset.
            // The first export after a quiet period then fails half a `timeout` in. Pings go
            // out only while a request is open. grpc-go servers, the Collector
            // among them, count a ping on an idle connection and a ping within 5 minutes of
            // the last one, and close the connection after more than two of them.
            .http2_keep_alive_interval(settings.timeout)
            .keep_alive_timeout(settings.timeout / 2)
            // hyper reads 16 KiB of response headers and resets the stream above that, which
            // tonic reports like a connection that broke. A refusal with a long message or
            // long details would then be retried.
            .http2_max_header_list_size(MAX_GRPC_HEADER_BYTES);
        if endpoint.uri().scheme_str() == Some("https") {
            // Not `with_enabled_roots`, which also trusts the roots compiled into the binary
            // when another plugin of the same build turns that tonic feature on.
            let tls = ClientTlsConfig::new()
                .with_native_roots()
                .timeout(settings.timeout);
            endpoint = endpoint.tls_config(tls).map_err(|error| {
                Error::InitError(with_causes(
                    format!("OTLP gRPC TLS: {error}"),
                    error.source(),
                ))
            })?;
        }

        let tasks = Arc::new(Tasks::default());
        Ok(Self {
            current: Mutex::new(CurrentChannel::new(&endpoint, 0, &tasks)),
            tasks,
            endpoint,
            path: PathAndQuery::from_static(settings.path),
            metadata,
            gzip: settings.gzip,
            timeout: settings.timeout,
        })
    }

    async fn export(&self, body: ExportBody) -> Result<ExportLogsServiceResponse, ExportError> {
        let current = self.current();
        let generation = current.in_use.generation;
        // tonic reads the status details of a response with an `expect`. A panic that leaves
        // `consume` ends the runtime with every connector in it, so it stops here. The failure
        // is permanent, like every status that tonic could not read, even when the receiver
        // refused the request with a code that the sink retries.
        let attempt = AssertUnwindSafe(self.call(current, body)).catch_unwind();
        // tonic's own timeout ends when the response headers arrive, so a receiver that stalls
        // the body or the trailers would hold the attempt open without this one.
        match tokio::time::timeout(self.timeout, attempt).await {
            Ok(Ok(result)) => result,
            Ok(Err(panic)) => Err(ExportError::Permanent(format!(
                "gRPC client panicked on the response: {}",
                panic_message(panic.as_ref())
            ))),
            Err(_) => {
                self.replace_channel(generation);
                Err(ExportError::Transient {
                    message: format!("gRPC export timed out after {:?}", self.timeout),
                    retry_after: None,
                })
            }
        }
    }

    fn current(&self) -> CurrentChannel {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replace the channel that an attempt timed out on. tonic keeps a connect that the
    /// attempt left behind, and nothing polls it until the next export, which would get its
    /// failure at once without a connect of its own. A new channel starts from nothing, and
    /// the tasks of the old one are cancelled when its last call is over.
    ///
    /// Exports of several topics share the exporter, so an attempt that timed out on a
    /// channel that another one already replaced leaves the new channel alone.
    fn replace_channel(&self, timed_out: u64) {
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        if current.in_use.generation == timed_out {
            let next = timed_out.wrapping_add(1);
            *current = CurrentChannel::new(&self.endpoint, next, &self.tasks);
        }
    }

    /// `current` lives as long as the call, which keeps the tasks of its channel running.
    async fn call(
        &self,
        current: CurrentChannel,
        body: ExportBody,
    ) -> Result<ExportLogsServiceResponse, ExportError> {
        let refusal = Arc::new(OnceLock::new());
        let mut grpc = tonic::client::Grpc::new(ObservedChannel {
            channel: current.channel,
            message: [body.prefix, body.payload],
            refusal: Arc::clone(&refusal),
        });
        // tonic compresses no request here. It names the encoding of the message in
        // `grpc-encoding` and reads a compressed response.
        if self.gzip {
            grpc = grpc
                .send_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Gzip);
        }
        grpc.ready().await.map_err(|error| ExportError::Transient {
            message: with_causes(format!("gRPC channel not ready: {error}"), error.source()),
            retry_after: None,
        })?;

        // An empty stream, so tonic encodes no message: `ObservedChannel` sends the one that
        // `prepare_body` made.
        let mut request = tonic::Request::new(futures::stream::empty::<ExportLogsServiceRequest>());
        *request.metadata_mut() = self.metadata.clone();
        // Sent as `grpc-timeout`, so the receiver stops working on a call the sink gave up on.
        // It goes into the metadata, so it must come after the assignment above.
        request.set_timeout(self.timeout);
        grpc.client_streaming(request, self.path.clone(), ProstCodec::default())
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| {
                // tonic ends a call without response headers at the timeout it was given,
                // which is the one of `export`, so either of the two can come first.
                if ended_by_tonic_timeout(&status) {
                    self.replace_channel(current.in_use.generation);
                }
                ExportError::from_status(&status, refusal.get().copied())
            })
    }
}

impl CurrentChannel {
    /// A channel that is not connected yet.
    fn new(endpoint: &Endpoint, generation: u64, tasks: &Arc<Tasks>) -> Self {
        let in_use = Arc::new(ChannelUse {
            generation,
            tasks: Arc::clone(tasks),
        });
        let executor = ChannelExecutor(Arc::downgrade(&in_use));
        Self {
            channel: endpoint.clone().executor(executor).connect_lazy(),
            in_use,
        }
    }
}

impl Tasks {
    fn spawn(&self, generation: u64, task: impl Future<Output = ()> + Send + 'static) {
        let mut list = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if list.closed {
            return;
        }
        // hyper spawns tasks for every request, and they end with it.
        list.running.retain(|(_, started)| !started.is_finished());
        list.running.push((generation, tokio::spawn(task)));
    }

    fn cancel(&self, generation: u64) {
        let list = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for (_, task) in list.running.iter().filter(|(of, _)| *of == generation) {
            task.abort();
        }
    }

    /// Cancel every task and wait until each has stopped. tokio cancels a task the next time
    /// that it runs it, so the connections are still open when `abort` returns.
    async fn close(&self) {
        let running = {
            let mut list = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            list.closed = true;
            std::mem::take(&mut list.running)
        };
        for (_, task) in &running {
            task.abort();
        }
        for (_, task) in running {
            let _: Option<()> = task.await.ok();
        }
    }
}

impl Drop for ChannelUse {
    fn drop(&mut self) {
        self.tasks.cancel(self.generation);
    }
}

impl<Task> Executor<Task> for ChannelExecutor
where
    Task: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, task: Task) {
        // A channel that nothing uses anymore starts no task. This one stays in use until the
        // task is listed, so that the cancellation of the channel finds it.
        let Some(in_use) = self.0.upgrade() else {
            return;
        };
        in_use.tasks.spawn(in_use.generation, task);
    }
}

/// The start of a message from the receiver, at most as long as the excerpt of an HTTP
/// error body.
fn excerpt(message: &str) -> &str {
    &message[..message.floor_char_boundary(MAX_ERROR_BODY_BYTES)]
}

fn ended_by_tonic_timeout(status: &tonic::Status) -> bool {
    let mut source = status.source();
    while let Some(error) = source {
        if error.is::<tonic::TimeoutExpired>() {
            return true;
        }
        source = error.source();
    }
    false
}

/// The metadata of every call. gRPC allows less in it than tonic checks, and a receiver can
/// drop what is outside of that, or refuse the call.
fn metadata(headers: &[(String, String)]) -> Result<MetadataMap, Error> {
    let mut metadata = MetadataMap::with_capacity(headers.len());
    for (key, value) in headers {
        let refuse_name =
            |reason: &str| Error::InvalidConfigValue(format!("header name '{key}'{reason}"));
        // A metadata key is lowercase.
        let lowercase = key.to_ascii_lowercase();
        let in_grammar = |byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-');
        if lowercase.is_empty() || !lowercase.bytes().all(in_grammar) {
            return Err(refuse_name(
                ": gRPC allows letters, digits, '_', '.' and '-' in a name",
            ));
        }
        if lowercase.ends_with("-bin") {
            return Err(refuse_name(
                ": gRPC keeps names that end with -bin for binary values",
            ));
        }
        let name =
            AsciiMetadataKey::from_bytes(lowercase.as_bytes()).map_err(|_| refuse_name(""))?;

        // The value is a secret, so the error names the header only.
        let refuse_value = || {
            Error::InvalidConfigValue(format!(
                "value of header '{key}': gRPC allows printable ASCII in a value, which must not be empty or start or end with a space"
            ))
        };
        let printable = value.bytes().all(|byte| matches!(byte, b' '..=b'~'));
        // HTTP/2 calls a value malformed when it starts or ends with a space.
        if value.is_empty() || !printable || value.starts_with(' ') || value.ends_with(' ') {
            return Err(refuse_value());
        }
        let mut value = AsciiMetadataValue::try_from(value.as_str()).map_err(|_| refuse_value())?;
        value.set_sensitive(true);
        let _: Option<_> = metadata.insert(name, value);
    }
    Ok(metadata)
}

/// The channel of one call. It sends the message that `prepare_body` made, so that a retry
/// does not build it again. It notes the code that the receiver refused the call with, and
/// keeps tonic from reading a response that is not gRPC.
struct ObservedChannel {
    channel: Channel,
    /// The prefix of the message, then its bytes.
    message: [Bytes; 2],
    refusal: Arc<OnceLock<tonic::Code>>,
}

impl Service<http::Request<Body>> for ObservedChannel {
    type Response = http::Response<Body>;
    type Error = Box<dyn StdError + Send + Sync>;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let message = EncodedBody(self.message.clone().into_iter());
        let refusal = Arc::clone(&self.refusal);
        // The body that tonic made holds no message, and nothing reads it.
        let (head, _) = request.into_parts();
        let answer = self
            .channel
            .call(http::Request::from_parts(head, Body::new(message)));
        Box::pin(async move {
            let response = answer.await?;
            note_refusal(&refusal, response.headers());
            // A gRPC response has the HTTP status 200. Any other comes from a proxy or a load
            // balancer, with a body that tonic would read as a message and fail on with
            // `Internal`. Without the body, tonic maps the HTTP status to a code, and 429,
            // 502, 503 and 504 to `Unavailable`.
            if response.status() != StatusCode::OK {
                return Ok(response.map(|_| Body::empty()));
            }
            Ok(response.map(|body| Body::new(ObservedBody { body, refusal })))
        })
    }
}

/// Keep the code that the receiver refused the call with in these headers or trailers, read
/// the way tonic reads it. `OK` is no refusal: a status of that call is one that tonic built,
/// as for a response above the size that it reads.
fn note_refusal(refusal: &OnceLock<tonic::Code>, headers: &HeaderMap) {
    let Some(status) = headers.get(GRPC_STATUS) else {
        return;
    };
    let code = tonic::Code::from_bytes(status.as_bytes());
    if code != tonic::Code::Ok {
        let _: &tonic::Code = refusal.get_or_init(|| code);
    }
}

/// A request body of one gRPC message that is encoded already.
struct EncodedBody(std::array::IntoIter<Bytes, 2>);

impl http_body::Body for EncodedBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
        Poll::Ready(self.0.next().map(|data| Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.len() == 0
    }
}

/// A response body that notes a status in its trailers.
struct ObservedBody {
    body: Body,
    refusal: Arc<OnceLock<tonic::Code>>,
}

impl http_body::Body for ObservedBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && let Some(trailers) = frame.trailers_ref()
        {
            note_refusal(&self.refusal, trailers);
        }
        Poll::Ready(frame)
    }
}

/// `google.rpc.Status`, which a gRPC server sends in `grpc-status-details-bin`. The message
/// is in the status already.
#[derive(Clone, PartialEq, prost::Message)]
struct StatusDetails {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

/// `google.rpc.RetryInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct RetryInfo {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<prost_types::Duration>,
}

/// The delay of the `RetryInfo` in the details of `status`. A `RetryInfo` without a delay
/// that a wait can use still asks for a retry, so it gives zero.
fn requested_retry_delay(status: &tonic::Status) -> Option<Duration> {
    let details = StatusDetails::decode(status.details()).ok()?;
    // The gRPC specification has the reader check that a code in the details does not
    // contradict `grpc-status`. Details that do belong to another status.
    if details.code != 0 && details.code != i32::from(status.code()) {
        return None;
    }
    let retry_info = details
        .details
        .iter()
        .find(|detail| detail.type_url.rsplit('/').next() == Some("google.rpc.RetryInfo"))?;
    let retry_info = RetryInfo::decode(retry_info.value.as_slice()).ok()?;
    let delay = retry_info
        .retry_delay
        .and_then(|delay| Duration::try_from(delay).ok());
    Some(delay.unwrap_or_default())
}

/// The text of a panic, which is a `&str` or a `String` unless the code panicked with
/// another value.
fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

#[derive(Debug)]
struct HttpExporter {
    client: reqwest::Client,
    url: Url,
    gzip: bool,
}

impl HttpExporter {
    fn new(settings: &ExporterSettings<'_>) -> Result<Self, Error> {
        let mut headers = HeaderMap::with_capacity(settings.headers.len() + 2);
        for (key, value) in &settings.headers {
            let name = HeaderName::from_bytes(key.as_bytes())
                .map_err(|_| Error::InvalidConfigValue(format!("header name '{key}'")))?;
            let mut value = HeaderValue::from_str(value)
                .map_err(|_| Error::InvalidConfigValue(format!("value of header '{key}'")))?;
            value.set_sensitive(true);
            let _: Option<_> = headers.insert(name, value);
        }
        let _: Option<_> = headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static(PROTOBUF_CONTENT_TYPE),
        );
        if settings.gzip {
            let _: Option<_> = headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        }

        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(settings.timeout)
            .connect_timeout(settings.timeout)
            // A followed 301 or 302 turns the POST into a GET without a body, and a redirect
            // to another host would carry the configured headers, API keys among them.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| Error::InitError(format!("OTLP HTTP client: {error}")))?;

        Ok(Self {
            client,
            url: signal_url(settings.endpoint, settings.path),
            gzip: settings.gzip,
        })
    }

    async fn export(&self, body: Bytes) -> Result<ExportLogsServiceResponse, ExportError> {
        let response = self
            .client
            .post(self.url.clone())
            .body(body)
            .send()
            .await
            .map_err(ExportError::from_reqwest)?;

        let status = response.status();
        if !status.is_success() {
            let retry_after = requested_retry_after(response.headers());
            return Err(ExportError::from_http_status(
                status,
                retry_after,
                &error_excerpt(response).await,
            ));
        }
        let protobuf = response
            .headers()
            .get(CONTENT_TYPE)
            .is_some_and(is_protobuf);
        let response_body = success_body(response).await?;
        decode_http_response(protobuf, &response_body)
    }
}

/// The endpoint with the signal path appended to its own path. A query string is kept.
fn signal_url(endpoint: &Url, signal_path: &str) -> Url {
    let mut url = endpoint.clone();
    let path = format!("{}{signal_path}", url.path().trim_end_matches('/'));
    url.set_path(&path);
    url
}

/// The start of an error response, which is all `from_http_status` keeps of it.
async fn error_excerpt(mut response: reqwest::Response) -> Vec<u8> {
    let mut excerpt = Vec::new();
    while excerpt.len() < MAX_ERROR_BODY_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => excerpt.extend_from_slice(&chunk),
            Ok(None) | Err(_) => break,
        }
    }
    excerpt
}

/// The body of a success response, refused once it passes `MAX_RESPONSE_BYTES`.
async fn success_body(mut response: reqwest::Response) -> Result<Vec<u8>, ExportError> {
    let mut body = Vec::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => return Ok(body),
            Err(error) => {
                return Err(ExportError::unreadable_response(format_args!(
                    "could not be read: {}",
                    describe(error)
                )));
            }
        };
        if body.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err(ExportError::unreadable_response(format_args!(
                "is larger than {MAX_RESPONSE_BYTES} bytes"
            )));
        }
        body.extend_from_slice(&chunk);
    }
}

/// Whether a `Content-Type` is protobuf. A media type is case-insensitive and can carry
/// parameters, such as `; charset=binary`.
fn is_protobuf(content_type: &HeaderValue) -> bool {
    content_type.to_str().is_ok_and(|value| {
        let media_type = value
            .split_once(';')
            .map_or(value, |(media_type, _)| media_type);
        media_type
            .trim()
            .eq_ignore_ascii_case(PROTOBUF_CONTENT_TYPE)
    })
}

/// A success response carries `partial_success`, encoded as protobuf because the request was.
/// An empty body is a response without it. A backend that answers with another content type
/// reports nothing, so it accepted everything.
fn decode_http_response(
    protobuf: bool,
    body: &[u8],
) -> Result<ExportLogsServiceResponse, ExportError> {
    if !protobuf {
        return Ok(ExportLogsServiceResponse::default());
    }
    ExportLogsServiceResponse::decode(body).map_err(|error| {
        ExportError::unreadable_response(format_args!(
            "is not a protobuf ExportLogsServiceResponse: {error}"
        ))
    })
}

/// The error and its causes, without the URL, which can carry a query with credentials in it.
fn describe(error: reqwest::Error) -> String {
    let error = error.without_url();
    with_causes(error.to_string(), error.source())
}

/// `head`, then every cause in the chain that starts at `source`. A cause that the text
/// already ends with is skipped, because some errors copy the message of their source.
fn with_causes(head: String, mut source: Option<&(dyn StdError + 'static)>) -> String {
    let mut text = head;
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.ends_with(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

/// The bytes of a request as they go out.
fn payload(encoded: Vec<u8>, compress: bool) -> Result<Bytes, Error> {
    if compress {
        gzip(&encoded).map(Bytes::from)
    } else {
        Ok(Bytes::from(encoded))
    }
}

fn gzip(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let mut encoder = GzEncoder::new(Vec::with_capacity(bytes.len() / 2), Compression::default());
    encoder
        .write_all(bytes)
        .and_then(|()| encoder.finish())
        .map_err(|error| Error::Serialization(format!("gzip: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GRPC_LOGS_METHOD;
    use crate::grpc_receiver::{
        RETRY_INFO_TYPE, ScriptedReceiver, refusal, refusal_with_retry_info, status_with_detail,
    };
    use crate::logs::rejected_log_records;
    use axum::response::IntoResponse as _;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use std::convert::Infallible;
    use std::io::Read as _;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    fn run<F: Future>(future: F) -> F::Output {
        tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(future)
    }

    /// Where a task runs only when the future of the test waits.
    fn run_on_one_thread<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    /// Where a wait takes no time and the clock still moves by its length.
    fn run_on_a_paused_clock<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .expect("runtime")
            .block_on(future)
    }

    fn throttle(longest: Duration) -> Throttle {
        Throttle {
            longest,
            until: Mutex::default(),
        }
    }

    fn read_body(body: Vec<u8>) -> Result<Vec<u8>, ExportError> {
        let response = reqwest::Response::from(http::Response::new(body));
        run(success_body(response))
    }

    /// An export request of one empty log record.
    fn one_record() -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord::default()],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// The uncompressed gRPC message of `request`.
    fn encoded(request: &ExportLogsServiceRequest) -> ExportBody {
        ExportBody::grpc(Bytes::from(request.encode_to_vec()), false).expect("a short message")
    }

    fn gunzip(compressed: &[u8]) -> Vec<u8> {
        let mut decoded = Vec::new();
        let _: usize = flate2::read::GzDecoder::new(compressed)
            .read_to_end(&mut decoded)
            .expect("valid gzip");
        decoded
    }

    /// Settings that a test states only its own fields of.
    fn test_settings<'a>(endpoint: &'a Url, path: &'static str) -> ExporterSettings<'a> {
        ExporterSettings {
            endpoint,
            path,
            gzip: false,
            timeout: Duration::from_secs(1),
            max_retry_delay: Duration::from_secs(10),
            headers: vec![],
        }
    }

    /// A gRPC exporter for `address`. It must be built and used on one runtime, which runs
    /// the task of its channel.
    fn grpc_exporter(address: SocketAddr, gzip: bool, headers: &[(&str, &str)]) -> GrpcExporter {
        let endpoint = Url::parse(&format!("http://{address}")).expect("valid endpoint");
        GrpcExporter::new(&ExporterSettings {
            gzip,
            timeout: Duration::from_millis(500),
            headers: headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            ..test_settings(&endpoint, GRPC_LOGS_METHOD)
        })
        .expect("valid settings")
    }

    /// The address of a receiver that answers every call with response headers and then
    /// sends nothing.
    async fn stalled_receiver() -> SocketAddr {
        serve(axum::Router::new().fallback(|| async {
            let never = futures::stream::pending::<Result<Bytes, Infallible>>();
            (
                [(CONTENT_TYPE, "application/grpc")],
                axum::body::Body::from_stream(never),
            )
        }))
        .await
    }

    /// The address of a server that answers every request with `router`.
    async fn serve(router: axum::Router) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        drop(tokio::spawn(async move {
            axum::serve(listener, router).await.expect("serve");
        }));
        address
    }

    /// A response that is not an `ExportLogsServiceResponse`: its field 1 is a number, where
    /// the response of an export has a message.
    #[derive(Clone, PartialEq, prost::Message)]
    struct OtherResponse {
        #[prost(fixed64, tag = "1")]
        number: u64,
    }

    struct AnswerWithOtherResponse;

    impl tonic::server::UnaryService<ExportLogsServiceRequest> for AnswerWithOtherResponse {
        type Response = OtherResponse;
        type Future = std::future::Ready<Result<tonic::Response<OtherResponse>, tonic::Status>>;

        fn call(&mut self, _: tonic::Request<ExportLogsServiceRequest>) -> Self::Future {
            std::future::ready(Ok(tonic::Response::new(OtherResponse { number: 1 })))
        }
    }

    /// The address of a receiver that accepts every export and answers with an
    /// `OtherResponse`.
    async fn receiver_with_other_response() -> SocketAddr {
        serve(
            axum::Router::new().fallback(|request: axum::extract::Request| async {
                let codec =
                    tonic_prost::ProstCodec::<OtherResponse, ExportLogsServiceRequest>::default();
                tonic::server::Grpc::new(codec)
                    .unary(AnswerWithOtherResponse, request)
                    .await
                    .map(axum::body::Body::new)
            }),
        )
        .await
    }

    /// The address of a receiver that refuses every export with a message above the 16 KiB
    /// of response headers that hyper reads by default.
    async fn receiver_with_a_long_status_message() -> SocketAddr {
        serve(axum::Router::new().fallback(|| async {
            [
                (CONTENT_TYPE.as_str(), "application/grpc".to_owned()),
                ("grpc-status", "3".to_owned()),
                ("grpc-message", "x".repeat(20 * 1024)),
            ]
        }))
        .await
    }

    /// The address of a receiver that answers every export with these response headers and no
    /// message, which is how a gRPC receiver refuses a call.
    async fn receiver_with_headers<const N: usize>(
        headers: [(&'static str, &'static str); N],
    ) -> SocketAddr {
        serve(axum::Router::new().fallback(move || async move {
            ([(CONTENT_TYPE.as_str(), "application/grpc")], headers)
        }))
        .await
    }

    /// The address of a receiver that answers every export with a status whose details are not
    /// base64, which tonic reads with an `expect`.
    async fn receiver_with_unreadable_status_details() -> SocketAddr {
        serve(axum::Router::new().fallback(|| async {
            [
                (CONTENT_TYPE.as_str(), "application/grpc"),
                ("grpc-status", "3"),
                ("grpc-status-details-bin", "not base64!"),
            ]
        }))
        .await
    }

    struct Accept;

    impl tonic::server::UnaryService<ExportLogsServiceRequest> for Accept {
        type Response = ExportLogsServiceResponse;
        type Future =
            std::future::Ready<Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status>>;

        fn call(&mut self, _: tonic::Request<ExportLogsServiceRequest>) -> Self::Future {
            std::future::ready(Ok(tonic::Response::new(
                ExportLogsServiceResponse::default(),
            )))
        }
    }

    /// The address of a receiver behind a proxy. The proxy answers the first export itself,
    /// in plain HTTP, and passes every later one on to the receiver, which accepts it.
    async fn receiver_behind_a_proxy_that_cannot_reach_it_at_first() -> SocketAddr {
        let exports = Arc::new(AtomicUsize::new(0));
        serve(
            axum::Router::new().fallback(move |request: axum::extract::Request| {
                let exports = Arc::clone(&exports);
                async move {
                    if exports.fetch_add(1, Ordering::SeqCst) == 0 {
                        return (StatusCode::SERVICE_UNAVAILABLE, "upstream connect error")
                            .into_response();
                    }
                    let codec = tonic_prost::ProstCodec::<
                        ExportLogsServiceResponse,
                        ExportLogsServiceRequest,
                    >::default();
                    tonic::server::Grpc::new(codec)
                        .unary(Accept, request)
                        .await
                        .map(axum::body::Body::new)
                }
            }),
        )
        .await
    }

    /// The address of a receiver that accepts every export and announces a response of 5 MiB,
    /// which is above what the client reads.
    async fn receiver_with_a_response_above_the_limit() -> SocketAddr {
        serve(
            axum::Router::new()
                .fallback(|| async { ([(CONTENT_TYPE, "application/grpc")], message_of_5_mib()) }),
        )
        .await
    }

    /// Like `receiver_with_a_response_above_the_limit`, with the status `OK` in the response
    /// headers, where the gRPC specification allows a status only without a message.
    async fn receiver_with_ok_before_a_response_above_the_limit() -> SocketAddr {
        serve(axum::Router::new().fallback(|| async {
            (
                [
                    (CONTENT_TYPE.as_str(), "application/grpc"),
                    (GRPC_STATUS, "0"),
                ],
                message_of_5_mib(),
            )
        }))
        .await
    }

    /// The prefix of one gRPC message: not compressed, then its length.
    fn message_of_5_mib() -> Vec<u8> {
        let mut message = vec![0];
        message.extend_from_slice(&(5_u32 * 1024 * 1024).to_be_bytes());
        message
    }

    /// A response body that ends with a status in its trailers, which is how a receiver sends
    /// a status once the response headers are out. `before` is what it sends first.
    struct StatusInTrailers {
        before: Option<Bytes>,
        status: Option<tonic::Code>,
    }

    impl http_body::Body for StatusInTrailers {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            if let Some(before) = self.before.take() {
                return Poll::Ready(Some(Ok(Frame::data(before))));
            }
            Poll::Ready(self.status.take().map(|code| {
                let mut trailers = HeaderMap::new();
                let _: Option<_> = trailers.insert("grpc-status", i32::from(code).into());
                Ok(Frame::trailers(trailers))
            }))
        }
    }

    /// The address of a receiver that refuses every export with `code` in the trailers, after
    /// the bytes of `before`, which are no whole message.
    async fn receiver_with_status_in_trailers(
        code: tonic::Code,
        before: &'static [u8],
    ) -> SocketAddr {
        serve(axum::Router::new().fallback(move || async move {
            (
                [(CONTENT_TYPE, "application/grpc")],
                axum::body::Body::new(StatusInTrailers {
                    before: (!before.is_empty()).then(|| Bytes::from_static(before)),
                    status: Some(code),
                }),
            )
        }))
        .await
    }

    /// An HTTP/2 receiver that answers no call, on its first connection.
    struct UnansweringReceiver {
        address: SocketAddr,
        /// The client acknowledged the stream limit, which it does after it applies it.
        limit_applied: oneshot::Receiver<()>,
        closed: oneshot::Receiver<()>,
    }

    const HEADERS: u8 = 1;
    const RST_STREAM: u8 = 3;
    const SETTINGS: u8 = 4;
    const PING: u8 = 6;
    const ACK: u8 = 1;

    /// The header and the payload of the next HTTP/2 frame, or nothing once the peer is gone.
    /// A frame starts with its length in 3 bytes, its type, its flags and its stream. No frame
    /// of these exchanges is longer than 2 bytes can say.
    async fn read_frame(stream: &mut TcpStream) -> Option<([u8; 9], Vec<u8>)> {
        let mut header = [0; 9];
        let _: usize = stream.read_exact(&mut header).await.ok()?;
        let mut payload = vec![0; usize::from(u16::from_be_bytes([header[1], header[2]]))];
        let _: usize = stream.read_exact(&mut payload).await.ok()?;
        Some((header, payload))
    }

    /// What a live peer answers to `header`: it acknowledges the settings and every keep-alive
    /// ping.
    fn acknowledgement(header: [u8; 9], payload: &[u8]) -> Vec<u8> {
        match (header[3], header[4] & ACK) {
            (SETTINGS, 0) => vec![0, 0, 0, SETTINGS, ACK, 0, 0, 0, 0],
            (PING, 0) => [&[0, 0, 8, PING, ACK, 0, 0, 0, 0][..], payload].concat(),
            _ => Vec::new(),
        }
    }

    /// How a receiver ends a call without a status.
    #[derive(Clone, Copy, Debug)]
    enum Ending {
        /// A `RST_STREAM` frame in answer to the request headers.
        Reset,
        /// Response headers, then a `RST_STREAM` frame.
        ResetAfterHeaders,
        /// A `GOAWAY` frame that says that the receiver handled no stream.
        GoAway,
    }

    /// The address of an HTTP/2 receiver that ends every call as `ending` says, with `reason`
    /// as the error code, and keeps the socket open.
    async fn receiver_that_ends_every_call(ending: Ending, reason: u8) -> SocketAddr {
        const GOAWAY: u8 = 7;
        const END_HEADERS: u8 = 4;
        // HPACK: `:status: 200` from the static table, then `content-type` by its index there
        // with the 16 bytes of its value.
        const RESPONSE_HEADERS: &[u8] = b"\x88\x0f\x10\x10application/grpc";
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        drop(tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            // An empty SETTINGS frame.
            let settings = [0, 0, 0, SETTINGS, 0, 0, 0, 0, 0];
            stream.write_all(&settings).await.expect("settings");
            let mut preface = [0; 24];
            let mut open = stream.read_exact(&mut preface).await.is_ok();
            while open && let Some((header, payload)) = read_frame(&mut stream).await {
                let call = &header[5..];
                // A RST_STREAM frame of 4 bytes, the error code, on the stream of the call.
                let reset = [&[0, 0, 4, RST_STREAM, 0][..], call, &[0, 0, 0, reason]].concat();
                let answer = match (header[3] == HEADERS, ending) {
                    (false, _) => acknowledgement(header, &payload),
                    (true, Ending::Reset) => reset,
                    (true, Ending::ResetAfterHeaders) => [
                        &[0, 0, 20, HEADERS, END_HEADERS][..],
                        call,
                        RESPONSE_HEADERS,
                        &reset,
                    ]
                    .concat(),
                    // A GOAWAY frame of 8 bytes on stream 0: the last stream that the receiver
                    // handled, which is none, and the error code.
                    (true, Ending::GoAway) => {
                        vec![0, 0, 8, GOAWAY, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, reason]
                    }
                };
                open = stream.write_all(&answer).await.is_ok();
            }
        }));
        address
    }

    /// A receiver that allows `max_streams` streams at a time and answers no call.
    async fn receiver_that_answers_no_call(max_streams: u8) -> UnansweringReceiver {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (applied, limit_applied) = oneshot::channel();
        let mut applied = Some(applied);
        let (closed, wait_for_close) = oneshot::channel();
        drop(tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            // A SETTINGS frame of 6 bytes on stream 0: SETTINGS_MAX_CONCURRENT_STREAMS (3).
            let limit = [0, 0, 6, SETTINGS, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, max_streams];
            stream.write_all(&limit).await.expect("settings");
            let mut preface = [0; 24];
            let mut open = stream.read_exact(&mut preface).await.is_ok();
            while open && let Some((header, payload)) = read_frame(&mut stream).await {
                if (header[3], header[4] & ACK) == (SETTINGS, ACK)
                    && let Some(applied) = applied.take()
                {
                    let _: Option<()> = applied.send(()).ok();
                }
                let answer = acknowledgement(header, &payload);
                open = stream.write_all(&answer).await.is_ok();
            }
            let _: Option<()> = closed.send(()).ok();
        }));
        UnansweringReceiver {
            address,
            limit_applied,
            closed: wait_for_close,
        }
    }

    /// The address of a receiver that accepts connections and never answers on them, and the
    /// number of connections it has accepted.
    async fn silent_receiver() -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        drop(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let _: usize = counter.fetch_add(1, Ordering::SeqCst);
                drop(tokio::spawn(async move {
                    let _open = stream;
                    std::future::pending::<()>().await;
                }));
            }
        }));
        (address, accepted)
    }

    /// The address of a receiver that closes every connection as soon as it has read from it.
    async fn closing_receiver() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        drop(tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _: Option<usize> = stream.read(&mut [0u8; 64]).await.ok();
            }
        }));
        address
    }

    #[test]
    fn given_retryable_grpc_codes_should_be_transient() {
        for code in [
            tonic::Code::Cancelled,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Aborted,
            tonic::Code::Unavailable,
            tonic::Code::DataLoss,
        ] {
            let error = ExportError::from_status(&tonic::Status::new(code, "x"), Some(code));
            assert!(error.is_retryable(), "{code:?} should be retried");
            assert!(matches!(Error::from(error), Error::CannotStoreData(_)));
        }
    }

    #[test]
    fn given_out_of_range_from_the_receiver_should_be_transient_with_or_without_a_retry_info() {
        let code = tonic::Code::OutOfRange;
        let asked = Duration::from_millis(1_500);
        let with = refusal_with_retry_info(code, asked).expect_err("a failure");
        let without = tonic::Status::new(code, "x");

        for (status, retry_after) in [(with, Some(asked)), (without, None)] {
            let error = ExportError::from_status(&status, Some(status.code()));

            assert!(error.is_retryable(), "{status:?}");
            assert_eq!(error.retry_after(), retry_after);
            assert!(matches!(Error::from(error), Error::CannotStoreData(_)));
        }
    }

    // tonic gives these codes to a status whose message is not UTF-8, to a response in an
    // encoding that it does not know and to a response that ends inside a message.
    #[test]
    fn given_status_that_tonic_built_in_place_of_a_refusal_should_be_permanent() {
        for code in [
            tonic::Code::Unknown,
            tonic::Code::Unimplemented,
            tonic::Code::Internal,
            tonic::Code::OutOfRange,
        ] {
            let status = tonic::Status::new(code, "x");

            let error = ExportError::from_status(&status, Some(tonic::Code::Unavailable));

            let ExportError::Permanent(message) = &error else {
                panic!("{code:?} is not the code that the receiver sent: {error:?}");
            };
            assert_eq!(
                *message,
                format!("gRPC {code:?}, set by the client in place of Unavailable: x")
            );
        }
    }

    #[test]
    fn given_retry_info_under_another_code_than_the_status_should_not_be_followed() {
        let asked = Duration::from_secs(2);
        let unavailable =
            refusal_with_retry_info(tonic::Code::Unavailable, asked).expect_err("a failure");
        let details = Bytes::copy_from_slice(unavailable.details());
        let status = tonic::Status::with_details(tonic::Code::ResourceExhausted, "x", details);

        let own = ExportError::from_status(&unavailable, Some(tonic::Code::Unavailable));
        let other = ExportError::from_status(&status, Some(tonic::Code::ResourceExhausted));

        assert_eq!(own.retry_after(), Some(asked));
        assert!(!other.is_retryable(), "{other:?}");
    }

    // Every field of `google.rpc.Status` is optional, so details can come without a code.
    #[test]
    fn given_retry_info_in_details_without_a_code_should_be_followed() {
        let asked = Duration::from_secs(2);
        let unavailable =
            refusal_with_retry_info(tonic::Code::Unavailable, asked).expect_err("a failure");
        // The code is the first field: its tag, then `UNAVAILABLE` (14).
        let (code, rest) = unavailable.details().split_at(2);
        assert_eq!(code, [8, 14]);
        let details = Bytes::copy_from_slice(rest);
        let status = tonic::Status::with_details(tonic::Code::Unavailable, "x", details);

        let error = ExportError::from_status(&status, Some(tonic::Code::Unavailable));

        assert_eq!(error.retry_after(), Some(asked));
    }

    // The gRPC specification tells a client not to fail on a status message that it cannot
    // decode. tonic does, and reports `Unknown` in place of the code of the receiver.
    #[test]
    fn given_grpc_message_that_is_not_utf8_should_be_permanent_whatever_the_code() {
        for (sent, code) in [("14", "Unavailable"), ("3", "InvalidArgument")] {
            let result = run(async {
                let headers = [("grpc-status", sent), ("grpc-message", "%FF")];
                let exporter = grpc_exporter(receiver_with_headers(headers).await, false, &[]);

                exporter.export(encoded(&one_record())).await
            });

            let Err(ExportError::Permanent(message)) = &result else {
                panic!("tonic could not read the status of {sent}: {result:?}");
            };
            let head = format!("gRPC Unknown, set by the client in place of {code}: ");
            assert!(message.starts_with(&head), "{message}");
        }
    }

    // tonic reads no status next to a `grpc-encoding` that the sink did not offer, and reports
    // `Unimplemented`.
    #[test]
    fn given_refusal_in_an_encoding_that_the_sink_did_not_offer_should_be_permanent() {
        let result = run(async {
            let headers = [("grpc-status", "14"), ("grpc-encoding", "gzip")];
            let exporter = grpc_exporter(receiver_with_headers(headers).await, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = &result else {
            panic!("tonic read no status: {result:?}");
        };
        let head = "gRPC Unimplemented, set by the client in place of Unavailable: ";
        assert!(message.starts_with(head), "{message}");
    }

    // tonic gives `INTERNAL` to a response that ends inside a message, whatever status
    // follows it, and that receiver can have the request.
    #[test]
    fn given_grpc_response_that_ends_inside_a_message_should_be_permanent_whatever_the_trailers() {
        let result = run(async {
            // Three of the five bytes of a message prefix.
            let cut = &[0, 0, 0];
            let address = receiver_with_status_in_trailers(tonic::Code::Unavailable, cut).await;
            let exporter = grpc_exporter(address, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = &result else {
            panic!("the response does not decode: {result:?}");
        };
        let head = "gRPC Internal, set by the client in place of Unavailable: ";
        assert!(message.starts_with(head), "{message}");
    }

    // tonic reports a stream that the receiver resets with the code that the gRPC
    // specification maps the HTTP/2 error to. It uses the same mapping for a connection that
    // the receiver closes, where the specification says `UNAVAILABLE`.
    #[test]
    fn given_grpc_call_that_the_receiver_ends_should_be_transient_but_for_inadequate_security() {
        const NO_ERROR: u8 = 0x0;
        const INTERNAL_ERROR: u8 = 0x2;
        const ENHANCE_YOUR_CALM: u8 = 0xb;
        const INADEQUATE_SECURITY: u8 = 0xc;
        const DENIED: &str = "PermissionDenied";
        // hyper names the place of the error: the response headers or the response body.
        const IN_HEADERS: &str = "http2 error";
        const IN_BODY: &str = "error reading a body from connection";
        for (ending, reason, code, place, retried) in [
            (Ending::Reset, INTERNAL_ERROR, "Internal", IN_HEADERS, true),
            (
                Ending::Reset,
                ENHANCE_YOUR_CALM,
                "ResourceExhausted",
                IN_HEADERS,
                true,
            ),
            (
                Ending::Reset,
                INADEQUATE_SECURITY,
                DENIED,
                IN_HEADERS,
                false,
            ),
            (
                Ending::ResetAfterHeaders,
                INTERNAL_ERROR,
                "Internal",
                IN_BODY,
                true,
            ),
            (
                Ending::ResetAfterHeaders,
                INADEQUATE_SECURITY,
                DENIED,
                IN_BODY,
                false,
            ),
            (Ending::GoAway, NO_ERROR, "Internal", IN_HEADERS, true),
            (
                Ending::GoAway,
                INADEQUATE_SECURITY,
                DENIED,
                IN_HEADERS,
                false,
            ),
        ] {
            let result = run(async {
                let address = receiver_that_ends_every_call(ending, reason).await;
                let exporter = grpc_exporter(address, false, &[]);

                exporter.export(encoded(&one_record())).await
            });

            let error = result.expect_err("the receiver ended the call");
            let (ExportError::Transient { message, .. } | ExportError::Permanent(message)) = &error;
            // The timeout of the exporter is transient as well, so the code tells them apart.
            assert!(
                message.starts_with(&format!("gRPC {code}")),
                "{ending:?} {reason}: {message}"
            );
            assert!(message.contains(place), "{ending:?} {reason}: {message}");
            assert_eq!(
                error.is_retryable(),
                retried,
                "{ending:?} {reason}: {error:?}"
            );
        }
    }

    // tonic gives its own `OutOfRange` to a response above the size that it reads.
    #[test]
    fn given_out_of_range_that_the_receiver_did_not_send_should_be_permanent() {
        let status = tonic::Status::new(tonic::Code::OutOfRange, "x");

        let error = ExportError::from_status(&status, None);

        assert!(!error.is_retryable());
        assert!(matches!(Error::from(error), Error::PermanentHttpError(_)));
    }

    #[test]
    fn given_resource_exhausted_should_be_retried_only_with_a_retry_info() {
        let code = tonic::Code::ResourceExhausted;
        let asked = Duration::from_millis(1_500);
        let with = refusal_with_retry_info(code, asked).expect_err("a failure");
        let without = tonic::Status::new(code, "x");
        let other = status_with_detail(code, "type.googleapis.com/google.rpc.DebugInfo", &[]);
        let unreadable = tonic::Status::with_details(code, "x", Bytes::from_static(&[0xff; 4]));

        let throttled = ExportError::from_status(&with, Some(with.code()));
        assert!(throttled.is_retryable());
        assert_eq!(throttled.retry_after(), Some(asked));
        assert!(matches!(Error::from(throttled), Error::CannotStoreData(_)));

        for status in [without, other, unreadable] {
            let error = ExportError::from_status(&status, Some(status.code()));
            assert!(!error.is_retryable(), "{status:?}");
            assert_eq!(error.retry_after(), None);
            assert!(matches!(Error::from(error), Error::PermanentHttpError(_)));
        }
    }

    #[test]
    fn given_retry_info_without_a_usable_delay_should_retry_with_the_backoff_alone() {
        let code = tonic::Code::Unavailable;
        // google.rpc.RetryInfo with retry_delay = 1 holding a Duration of -1 seconds.
        let negative = [
            0x0a, 0x0b, 0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ];
        for retry_info in [&[][..], &negative[..]] {
            let status = status_with_detail(code, RETRY_INFO_TYPE, retry_info);

            let error = ExportError::from_status(&status, Some(status.code()));

            assert!(error.is_retryable());
            assert_eq!(error.retry_after(), Some(Duration::ZERO), "{retry_info:?}");
        }
    }

    #[test]
    fn given_retry_info_on_a_status_that_is_not_retryable_should_stay_permanent() {
        let code = tonic::Code::InvalidArgument;
        let status = refusal_with_retry_info(code, Duration::from_secs(1)).expect_err("a failure");

        let error = ExportError::from_status(&status, Some(status.code()));

        assert!(!error.is_retryable());
        assert_eq!(error.retry_after(), None);
    }

    #[test]
    fn given_other_grpc_codes_should_be_permanent() {
        for code in [
            tonic::Code::Unknown,
            tonic::Code::InvalidArgument,
            tonic::Code::NotFound,
            tonic::Code::AlreadyExists,
            tonic::Code::PermissionDenied,
            tonic::Code::FailedPrecondition,
            tonic::Code::Unimplemented,
            tonic::Code::Internal,
            tonic::Code::Unauthenticated,
        ] {
            let error = ExportError::from_status(&tonic::Status::new(code, "x"), Some(code));
            assert!(!error.is_retryable(), "{code:?} should not be retried");
            assert!(matches!(Error::from(error), Error::PermanentHttpError(_)));
        }
    }

    // tonic gives `ResourceExhausted` to a stream that the peer resets with
    // `ENHANCE_YOUR_CALM`, which no receiver sent as the status of the call.
    #[test]
    fn given_resource_exhausted_from_a_broken_connection_should_be_transient() {
        let reset = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "stream reset");
        let mut status = tonic::Status::new(tonic::Code::ResourceExhausted, "stream reset");
        let _: &mut tonic::Status = status.set_source(Arc::new(reset));

        let error = ExportError::from_status(&status, None);

        assert!(error.is_retryable(), "{error:?}");
    }

    #[test]
    fn given_status_from_a_broken_connection_should_be_transient_and_name_the_cause() {
        let reset = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "connection reset");
        let status = tonic::Status::from_error(Box::new(reset));
        assert_eq!(status.code(), tonic::Code::Unknown);

        let error = ExportError::from_status(&status, None);

        assert!(error.is_retryable());
        assert_eq!(error.to_string().matches("connection reset").count(), 1);
    }

    #[test]
    fn given_grpc_export_should_send_the_request_the_headers_and_the_timeout() {
        let request = one_record();

        let (response, received) = run(async {
            let receiver = ScriptedReceiver::default();
            let running = receiver.start().await;
            let exporter = grpc_exporter(
                running.address(),
                false,
                &[("Authorization", "Bearer token"), ("x-scope", "a")],
            );

            let response = exporter.export(encoded(&request)).await;
            (response, receiver.take_received())
        });

        let response = response.expect("the receiver accepts the export");
        assert!(rejected_log_records(&response).is_none());
        let [received] = received.as_slice() else {
            panic!("expected one export, got {}", received.len());
        };
        assert_eq!(received.request, request);
        let metadata = |name| {
            received
                .metadata
                .get(name)
                .and_then(|value| value.to_str().ok())
        };
        assert_eq!(metadata("authorization"), Some("Bearer token"));
        assert_eq!(metadata("x-scope"), Some("a"));
        // tonic writes the timeout in the smallest unit that fits in the 8 digits of the header.
        assert_eq!(metadata("grpc-timeout"), Some("500000u"));
        assert_eq!(metadata("grpc-encoding"), None);
    }

    #[test]
    fn given_grpc_partial_success_should_read_the_rejected_records() {
        let partial = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 2,
                error_message: "dropped".to_owned(),
            }),
        };

        let response = run(async {
            let receiver = ScriptedReceiver::new([Ok(partial.clone())]);
            let running = receiver.start().await;
            let exporter = grpc_exporter(running.address(), false, &[]);

            exporter.export(encoded(&one_record())).await
        })
        .expect("the receiver accepts the export");

        assert_eq!(rejected_log_records(&response), Some((2, "dropped")));
    }

    #[test]
    fn given_grpc_status_from_the_receiver_should_be_classified_by_its_code() {
        let (unavailable, invalid) = run(async {
            let receiver = ScriptedReceiver::new([
                refusal(tonic::Code::Unavailable),
                refusal(tonic::Code::InvalidArgument),
            ]);
            let running = receiver.start().await;
            let exporter = grpc_exporter(running.address(), false, &[]);

            let unavailable = exporter.export(encoded(&one_record())).await;
            let invalid = exporter.export(encoded(&one_record())).await;
            (unavailable, invalid)
        });

        assert!(matches!(unavailable, Err(ExportError::Transient { .. })));
        assert!(matches!(invalid, Err(ExportError::Permanent(_))));
    }

    // The sink opens before its receiver is up, and a receiver restarts.
    #[test]
    fn given_grpc_receiver_that_is_down_should_fail_the_attempt_and_be_reached_once_it_is_up() {
        let (down_at_first, first, down_again, second) = run(async {
            let receiver = ScriptedReceiver::default();
            let address = {
                let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
                listener.local_addr().expect("address")
            };
            let exporter = grpc_exporter(address, false, &[]);

            let down_at_first = exporter.export(encoded(&one_record())).await;
            let running = receiver.start_on(address).await;
            let first = exporter.export(encoded(&one_record())).await;
            running.stop().await;
            let down_again = exporter.export(encoded(&one_record())).await;
            let _running = receiver.start_on(address).await;
            let second = exporter.export(encoded(&one_record())).await;
            (down_at_first, first, down_again, second)
        });

        for down in [down_at_first, down_again] {
            let Err(ExportError::Transient { message, .. }) = down else {
                panic!("expected a transient failure, got {down:?}");
            };
            // The text of the cause comes from the system, so only its place is checked.
            assert_eq!(message.matches("tcp connect error").count(), 1, "{message}");
        }
        assert!(first.is_ok(), "{first:?}");
        assert!(second.is_ok(), "{second:?}");
    }

    #[test]
    fn given_grpc_receiver_that_closes_the_connection_should_fail_the_attempt_as_transient() {
        let result = run(async {
            let exporter = grpc_exporter(closing_receiver().await, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Transient { message, .. }) = &result else {
            panic!("expected a transient failure, got {result:?}");
        };
        // The timeout of the exporter and the one of tonic are transient as well.
        assert!(!message.contains("timed out"), "{message}");
        assert!(!message.contains("Timeout expired"), "{message}");
    }

    // The receiver has the request, so another attempt would export it twice.
    #[test]
    fn given_grpc_response_that_does_not_decode_should_fail_the_attempt_as_permanent() {
        let result = run(async {
            let exporter = grpc_exporter(receiver_with_other_response().await, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = &result else {
            panic!("expected a permanent failure, got {result:?}");
        };
        assert!(
            message.starts_with("gRPC Internal, set by the client: "),
            "{message}"
        );
    }

    // A proxy or a load balancer answers for a receiver it cannot reach in plain HTTP. tonic
    // reads the text as a gRPC message and reports `Internal`, which is not retried.
    #[test]
    fn given_http_503_without_a_grpc_status_should_be_transient_and_the_next_export_succeed() {
        let (refused, accepted) = run(async {
            let address = receiver_behind_a_proxy_that_cannot_reach_it_at_first().await;
            let exporter = grpc_exporter(address, false, &[]);

            let refused = exporter.export(encoded(&one_record())).await;
            let accepted = exporter.export(encoded(&one_record())).await;
            (refused, accepted)
        });

        assert!(
            matches!(refused, Err(ExportError::Transient { .. })),
            "{refused:?}"
        );
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    // tonic gives up on a response above 4 MiB with `OutOfRange`, the code of a tonic receiver
    // for a request above its limit. This one answered, so it has the request.
    #[test]
    fn given_grpc_response_above_the_size_limit_should_fail_the_attempt_as_permanent() {
        let result = run(async {
            let address = receiver_with_a_response_above_the_limit().await;
            let exporter = grpc_exporter(address, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = &result else {
            panic!("the sink could not read the response: {result:?}");
        };
        // The receiver has the request, so the log must not read like a refusal of it.
        assert!(
            message.starts_with("gRPC OutOfRange, set by the client: "),
            "{message}"
        );
    }

    // The receiver has the request here as well, and `OUT_OF_RANGE` is the code that tonic
    // gives the response, not an answer to the request.
    #[test]
    fn given_grpc_response_above_the_size_limit_after_an_ok_status_should_be_permanent() {
        let result = run(async {
            let address = receiver_with_ok_before_a_response_above_the_limit().await;
            let exporter = grpc_exporter(address, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = &result else {
            panic!("the sink could not read the response: {result:?}");
        };
        assert!(
            message.starts_with("gRPC OutOfRange, set by the client: "),
            "{message}"
        );
    }

    #[test]
    fn given_grpc_refusal_with_a_long_message_should_keep_the_status_of_the_receiver() {
        let result = run(async {
            let address = receiver_with_a_long_status_message().await;
            let exporter = grpc_exporter(address, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = &result else {
            panic!("the receiver refused the request: {result:?}");
        };
        assert_eq!(
            *message,
            format!("gRPC InvalidArgument: {}", "x".repeat(MAX_ERROR_BODY_BYTES))
        );
    }

    #[test]
    fn given_message_of_wide_characters_should_cut_the_excerpt_at_the_byte_limit() {
        let whole_characters = MAX_ERROR_BODY_BYTES / "€".len();

        assert_eq!(
            excerpt(&"€".repeat(MAX_ERROR_BODY_BYTES)),
            "€".repeat(whole_characters)
        );
        assert_eq!(excerpt("€"), "€");
    }

    #[test]
    fn given_out_of_range_in_the_trailers_should_be_read_as_sent_by_the_receiver() {
        let result = run(async {
            let address = receiver_with_status_in_trailers(tonic::Code::OutOfRange, &[]).await;
            let exporter = grpc_exporter(address, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Transient { message, .. }) = &result else {
            panic!("expected a transient failure, got {result:?}");
        };
        assert!(message.starts_with("gRPC OutOfRange: "), "{message}");
    }

    // tonic ends a call that got no response headers with the timeout of `export`, so either of
    // them can come first. The receiver answers pings, so only the sink ends the connection.
    #[test]
    fn given_grpc_call_that_tonic_timed_out_should_close_its_connection() {
        let (result, generation, closed) = run(async {
            let receiver = receiver_that_answers_no_call(1).await;
            let exporter = grpc_exporter(receiver.address, false, &[]);
            // Without the timeout of `export`, so that tonic's ends the call.
            let result = exporter
                .call(exporter.current(), encoded(&one_record()))
                .await;
            let closed = tokio::time::timeout(Duration::from_secs(2), receiver.closed).await;
            (result, exporter.current().in_use.generation, closed)
        });

        assert!(
            matches!(result, Err(ExportError::Transient { .. })),
            "{result:?}"
        );
        assert_eq!(generation, 1);
        assert!(
            matches!(closed, Ok(Ok(()))),
            "the receiver did not see the connection close: {closed:?}"
        );
    }

    // hyper holds a request that got no stream, and does not see that its channel is gone.
    #[test]
    fn given_grpc_call_without_a_stream_should_close_its_connection_after_the_last_call() {
        let (results, open_between_calls, closed) = run(async {
            let mut receiver = receiver_that_answers_no_call(0).await;
            let exporter = grpc_exporter(receiver.address, false, &[]);
            let shared = exporter.current();
            // The first call connects, and the exporter replaces the channel after it.
            let first = exporter.call(shared.clone(), encoded(&one_record())).await;
            receiver.limit_applied.await.expect("the client applies");
            let open_between_calls = receiver.closed.try_recv().is_err();
            // The limit applies by now, so this call gets no stream for certain.
            let second = exporter.call(shared, encoded(&one_record())).await;
            let closed = tokio::time::timeout(Duration::from_secs(2), receiver.closed).await;
            ([first, second], open_between_calls, closed)
        });

        for result in results {
            assert!(
                matches!(result, Err(ExportError::Transient { .. })),
                "{result:?}"
            );
        }
        assert!(open_between_calls, "a call still uses the channel");
        assert!(
            matches!(closed, Ok(Ok(()))),
            "the receiver did not see the connection close: {closed:?}"
        );
    }

    /// A channel of `generation` that is in use, and the executor of its tasks.
    fn channel_in_use(tasks: &Arc<Tasks>, generation: u64) -> (Arc<ChannelUse>, ChannelExecutor) {
        let in_use = Arc::new(ChannelUse {
            generation,
            tasks: Arc::clone(tasks),
        });
        let executor = ChannelExecutor(Arc::downgrade(&in_use));
        (in_use, executor)
    }

    /// Start a task that never ends and holds `held` for as long as it exists.
    fn start_endless_task(executor: &ChannelExecutor, held: &Arc<()>) {
        let held_by_task = Arc::clone(held);
        executor.execute(async move {
            std::future::pending::<()>().await;
            drop(held_by_task);
        });
    }

    // A task that is in a poll when its channel goes away can still ask for another one.
    #[test]
    fn given_channel_that_nothing_uses_should_start_no_task() {
        let held = Arc::new(());
        let holders = run(async {
            let (in_use, executor) = channel_in_use(&Arc::default(), 0);
            drop(in_use);
            start_endless_task(&executor, &held);
            Arc::strong_count(&held)
        });

        assert_eq!(holders, 1, "the task was started");
    }

    // On one thread a cancelled task stops only when the runtime gets to run it, which it
    // cannot do before `close` returns unless `close` waits.
    #[test]
    fn given_close_should_return_after_every_task_has_stopped() {
        let held = Arc::new(());
        let (holders_before, holders_after, listed) = run_on_one_thread(async {
            let tasks = Arc::new(Tasks::default());
            let (_first_in_use, first) = channel_in_use(&tasks, 0);
            let (second_in_use, second) = channel_in_use(&tasks, 1);
            start_endless_task(&first, &held);
            start_endless_task(&second, &held);
            // The tasks of a channel whose last call is over are cancelled already.
            drop(second_in_use);
            let holders_before = Arc::strong_count(&held);

            tasks.close().await;
            let listed = tasks.0.lock().expect("lock").running.len();
            (holders_before, Arc::strong_count(&held), listed)
        });

        assert_eq!(
            holders_before, 3,
            "a cancelled task stops when it runs next"
        );
        assert_eq!(holders_after, 1, "a task still holds what it owns");
        assert_eq!(listed, 0);
    }

    #[test]
    fn given_closed_exporter_should_start_no_task() {
        let held = Arc::new(());
        let holders = run(async {
            let tasks = Arc::new(Tasks::default());
            let (_in_use, executor) = channel_in_use(&tasks, 0);
            tasks.close().await;
            start_endless_task(&executor, &held);
            Arc::strong_count(&held)
        });

        assert_eq!(holders, 1, "the task was started");
    }

    #[test]
    fn given_channel_whose_last_call_is_over_should_cancel_its_own_tasks_only() {
        let (old, current) = (Arc::new(()), Arc::new(()));
        let (old_holders, current_holders) = run_on_one_thread(async {
            let tasks = Arc::new(Tasks::default());
            let (old_in_use, old_executor) = channel_in_use(&tasks, 0);
            let (_current_in_use, current_executor) = channel_in_use(&tasks, 1);
            start_endless_task(&old_executor, &old);
            start_endless_task(&current_executor, &current);

            drop(old_in_use);
            let stopped = async {
                while Arc::strong_count(&old) > 1 {
                    tokio::task::yield_now().await;
                }
            };
            let _: Option<()> = tokio::time::timeout(Duration::from_secs(2), stopped)
                .await
                .ok();
            (Arc::strong_count(&old), Arc::strong_count(&current))
        });

        assert_eq!(old_holders, 1, "the task of the old channel still runs");
        assert_eq!(
            current_holders, 2,
            "the task of the current channel was cancelled"
        );
    }

    // The receiver answers pings and no call, so only the sink ends the connection.
    #[test]
    fn given_grpc_exporter_that_closes_should_close_the_connection_of_its_channel() {
        let (open_before, closed) = run(async {
            let mut receiver = receiver_that_answers_no_call(1).await;
            let endpoint = Url::parse(&format!("http://{}", receiver.address)).expect("endpoint");
            let exporter = Exporter::grpc(&ExporterSettings {
                timeout: Duration::from_secs(30),
                ..test_settings(&endpoint, GRPC_LOGS_METHOD)
            })
            .expect("valid settings");
            {
                let export = exporter.export(encoded(&one_record()));
                tokio::pin!(export);
                tokio::select! {
                    result = &mut export => panic!("the receiver answers no call: {result:?}"),
                    applied = &mut receiver.limit_applied => applied.expect("the client connects"),
                }
            }
            let open_before = receiver.closed.try_recv().is_err();

            exporter.close().await;
            let closed = tokio::time::timeout(Duration::from_secs(2), receiver.closed).await;
            (open_before, closed)
        });

        assert!(open_before, "the exporter still uses the channel");
        assert!(
            matches!(closed, Ok(Ok(()))),
            "the receiver did not see the connection close: {closed:?}"
        );
    }

    #[test]
    fn given_requested_delay_should_hold_the_next_attempt_until_it_is_over() {
        let waited = run_on_a_paused_clock(async {
            let throttle = throttle(Duration::from_secs(10));
            throttle.hold(Duration::from_secs(3));
            let started = Instant::now();
            throttle.wait().await;
            let first = started.elapsed();
            throttle.wait().await;
            (first, started.elapsed())
        });

        assert_eq!(waited, (Duration::from_secs(3), Duration::from_secs(3)));
    }

    #[test]
    fn given_no_requested_delay_should_start_the_attempt_at_once() {
        let waited = run_on_a_paused_clock(async {
            let throttle = throttle(Duration::from_secs(10));
            let started = Instant::now();
            throttle.wait().await;
            throttle.hold(Duration::ZERO);
            throttle.wait().await;
            started.elapsed()
        });

        assert_eq!(waited, Duration::ZERO);
    }

    // `consume` does not return while it waits, so a receiver must not hold it for longer
    // than the operator allowed. Past the cap the SDK draws the wait from the window of
    // 20 % below it.
    #[test]
    fn given_requested_delay_above_max_retry_delay_should_hold_no_longer_than_it() {
        let cap = Duration::from_secs(10);
        let waited = run_on_a_paused_clock(async {
            let throttle = throttle(cap);
            throttle.hold(Duration::from_secs(3_600));
            let started = Instant::now();
            throttle.wait().await;
            started.elapsed()
        });

        assert!(waited <= cap, "{waited:?}");
        assert!(waited >= cap * 4 / 5, "{waited:?}");
    }

    #[test]
    fn given_shorter_requested_delay_should_not_shorten_a_wait_in_force() {
        let waited = run_on_a_paused_clock(async {
            let throttle = throttle(Duration::from_secs(10));
            throttle.hold(Duration::from_secs(5));
            throttle.hold(Duration::from_secs(1));
            let started = Instant::now();
            throttle.wait().await;
            started.elapsed()
        });

        assert_eq!(waited, Duration::from_secs(5));
    }

    // The exports of several topics share the throttle, so the answer to one can ask for a
    // longer wait while the attempt of another sleeps.
    #[test]
    fn given_longer_requested_delay_during_a_wait_should_hold_the_waiting_attempt_too() {
        let waited = run_on_a_paused_clock(async {
            let throttle = throttle(Duration::from_secs(10));
            throttle.hold(Duration::from_secs(2));
            let started = Instant::now();
            tokio::join!(throttle.wait(), async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                throttle.hold(Duration::from_secs(8));
            });
            started.elapsed()
        });

        assert_eq!(waited, Duration::from_secs(9));
    }

    #[test]
    fn given_wait_in_force_should_report_what_is_left_of_it_and_nothing_once_it_is_over() {
        let (at_first, later, over) = run_on_a_paused_clock(async {
            let throttle = throttle(Duration::from_secs(10));
            let at_first = throttle.remaining();
            throttle.hold(Duration::from_secs(4));
            tokio::time::sleep(Duration::from_secs(1)).await;
            let later = throttle.remaining();
            tokio::time::sleep(Duration::from_secs(3)).await;
            (at_first, later, throttle.remaining())
        });

        assert_eq!(at_first, None);
        assert_eq!(later, Some(Duration::from_secs(3)));
        assert_eq!(over, None);
    }

    #[test]
    fn given_requested_delay_that_no_instant_can_hold_should_start_the_attempt_at_once() {
        let waited = run_on_a_paused_clock(async {
            let throttle = throttle(Duration::MAX);
            throttle.hold(Duration::MAX);
            let started = Instant::now();
            throttle.wait().await;
            started.elapsed()
        });

        assert_eq!(waited, Duration::ZERO);
    }

    /// A request body that notes whether it was read.
    struct ProbedBody {
        read: Arc<AtomicBool>,
    }

    impl http_body::Body for ProbedBody {
        type Data = Bytes;
        type Error = tonic::Status;

        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
            self.read.store(true, Ordering::Relaxed);
            Poll::Ready(None)
        }
    }

    // tonic encodes and compresses a message when its body is read, on every attempt.
    #[test]
    fn given_grpc_call_should_send_the_prepared_message_and_not_read_the_body_of_tonic() {
        let request = one_record();

        let (response, received, read) = run(async {
            let receiver = ScriptedReceiver::default();
            let running = receiver.start().await;
            let exporter = grpc_exporter(running.address(), false, &[]);
            let read = Arc::new(AtomicBool::new(false));
            let call = http::Request::post(GRPC_LOGS_METHOD)
                .header(CONTENT_TYPE, "application/grpc")
                .body(Body::new(ProbedBody {
                    read: Arc::clone(&read),
                }))
                .expect("valid request");
            let message = encoded(&request);
            let mut channel = ObservedChannel {
                channel: exporter.current().channel,
                message: [message.prefix, message.payload],
                refusal: Arc::default(),
            };

            std::future::poll_fn(|cx| channel.poll_ready(cx))
                .await
                .expect("ready");
            let response = channel.call(call).await;
            (
                response.map(|response| response.status()),
                receiver.take_received(),
                read.load(Ordering::Relaxed),
            )
        });

        assert!(matches!(response, Ok(StatusCode::OK)), "{response:?}");
        let [received] = received.as_slice() else {
            panic!("expected one export, got {}", received.len());
        };
        assert_eq!(received.request, request);
        assert!(!read, "the body of tonic was read");
    }

    // A panic that leaves `consume` ends the whole runtime, with every connector in it. The
    // receiver answered, so another attempt could export the request twice.
    #[test]
    fn given_grpc_response_that_panics_the_client_should_fail_the_attempt_as_permanent() {
        let result = run(async {
            let address = receiver_with_unreadable_status_details().await;
            let exporter = grpc_exporter(address, false, &[]);

            exporter.export(encoded(&one_record())).await
        });

        let Err(ExportError::Permanent(message)) = result else {
            panic!("expected a permanent failure, got {result:?}");
        };
        assert!(message.contains("expected base64"), "{message}");
    }

    #[test]
    fn given_grpc_receiver_that_stalls_after_headers_should_time_out_the_attempt() {
        let result = run(async {
            let exporter = grpc_exporter(stalled_receiver().await, false, &[]);

            tokio::time::timeout(
                Duration::from_secs(5),
                exporter.export(encoded(&one_record())),
            )
            .await
            .expect("the attempt ends at its own timeout")
        });

        let Err(ExportError::Transient { message, .. }) = &result else {
            panic!("expected a transient failure, got {result:?}");
        };
        // Only the timeout of the exporter ends a call that has its response headers.
        assert!(
            message.starts_with("gRPC export timed out after"),
            "{message}"
        );
    }

    #[test]
    fn given_grpc_header_that_metadata_cannot_hold_should_fail_construction() {
        for (name, value) in [
            ("bad header", "v"),
            ("trace-bin", "v"),
            ("x+tenant", "v"),
            ("x-key", "line\nbreak"),
            ("x-key", "tab\tinside"),
            ("x-key", "z\u{fc}rich"),
            ("x-key", ""),
            ("x-key", "west "),
            ("x-key", " west"),
        ] {
            let endpoint = Url::parse("http://localhost:4317").expect("valid endpoint");
            let settings = ExporterSettings {
                headers: vec![(name.to_owned(), value.to_owned())],
                ..test_settings(&endpoint, GRPC_LOGS_METHOD)
            };

            let result = run(async { GrpcExporter::new(&settings) });

            let Err(Error::InvalidConfigValue(message)) = result else {
                panic!("{name}: {value:?} must fail construction");
            };
            assert_eq!(
                message.contains("binary values"),
                name == "trace-bin",
                "{message}"
            );
            assert!(message.contains(name), "{message}");
            // The value is a secret.
            assert!(value.len() < 2 || !message.contains(value), "{message}");
        }
    }

    #[test]
    fn given_grpc_header_within_the_metadata_grammar_should_be_sent_as_configured() {
        let headers = [("X-Scope.Org_ID-1", "two words"), ("authorization", "~!")];

        let received = run(async {
            let receiver = ScriptedReceiver::default();
            let running = receiver.start().await;
            let exporter = grpc_exporter(running.address(), false, &headers);

            let response = exporter.export(encoded(&one_record())).await;
            assert!(response.is_ok(), "{response:?}");
            receiver.take_received()
        });

        let metadata = |name| {
            received[0]
                .metadata
                .get(name)
                .and_then(|value| value.to_str().ok())
        };
        assert_eq!(metadata("x-scope.org_id-1"), Some("two words"));
        assert_eq!(metadata("authorization"), Some("~!"));
    }

    // tonic keeps a connection attempt that the timed-out export left behind. Its handshake
    // timer runs out with nobody waiting, and the next export would get that failure at once,
    // without a connection of its own.
    #[test]
    fn given_grpc_attempt_that_timed_out_in_the_tls_handshake_should_connect_again_on_the_next() {
        let (first, second, second_took, accepted) = run(async {
            let (address, accepted) = silent_receiver().await;
            let endpoint = Url::parse(&format!("https://{address}")).expect("valid endpoint");
            let exporter = GrpcExporter::new(&ExporterSettings {
                timeout: Duration::from_millis(300),
                ..test_settings(&endpoint, GRPC_LOGS_METHOD)
            })
            .expect("valid settings");

            let first = exporter.export(encoded(&one_record())).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let started = std::time::Instant::now();
            let second = exporter.export(encoded(&one_record())).await;
            (
                first,
                second,
                started.elapsed(),
                accepted.load(Ordering::SeqCst),
            )
        });

        assert!(
            matches!(first, Err(ExportError::Transient { .. })),
            "{first:?}"
        );
        assert!(
            matches!(second, Err(ExportError::Transient { .. })),
            "{second:?}"
        );
        assert_eq!(accepted, 2, "second: {second:?} after {second_took:?}");
        assert!(second_took >= Duration::from_millis(250), "{second_took:?}");
    }

    #[test]
    fn given_grpc_attempts_that_time_out_on_one_channel_should_replace_it_once() {
        let generation = run(async {
            let exporter = grpc_exporter(stalled_receiver().await, false, &[]);
            let export = || exporter.export(encoded(&one_record()));

            let (first, second) = tokio::join!(export(), export());

            assert!(
                matches!(first, Err(ExportError::Transient { .. })),
                "{first:?}"
            );
            assert!(
                matches!(second, Err(ExportError::Transient { .. })),
                "{second:?}"
            );
            exporter.current().in_use.generation
        });

        assert_eq!(generation, 1);
    }

    // A TLS record starts with its type, and 22 is a handshake.
    #[test]
    fn given_https_grpc_endpoint_should_start_a_tls_handshake() {
        let (first_byte, result) = run(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let address = listener.local_addr().expect("address");
            let first_byte = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.expect("accept");
                stream.read_u8().await.expect("read")
            });
            let endpoint = Url::parse(&format!("https://{address}")).expect("valid endpoint");
            let exporter = GrpcExporter::new(&ExporterSettings {
                timeout: Duration::from_millis(500),
                ..test_settings(&endpoint, GRPC_LOGS_METHOD)
            })
            .expect("valid settings");

            let result = exporter.export(encoded(&one_record())).await;
            (first_byte.await.expect("receiver task"), result)
        });

        assert_eq!(first_byte, 22);
        assert!(
            matches!(result, Err(ExportError::Transient { .. })),
            "{result:?}"
        );
    }

    #[test]
    fn given_retryable_http_statuses_should_be_transient() {
        for status in [429, 502, 503, 504] {
            let status = StatusCode::from_u16(status).expect("valid status");
            assert!(ExportError::from_http_status(status, None, b"").is_retryable());
        }
    }

    #[test]
    fn given_other_http_errors_should_be_permanent() {
        for status in [400, 401, 403, 404, 413, 500, 501] {
            let status = StatusCode::from_u16(status).expect("valid status");
            let error = ExportError::from_http_status(status, None, b"bad request");
            assert!(!error.is_retryable(), "{status} should not be retried");
            assert!(matches!(Error::from(error), Error::PermanentHttpError(_)));
        }
    }

    #[test]
    fn given_retry_after_should_be_kept_on_transient_errors_only() {
        let requested = Some(Duration::from_secs(7));

        for status in [429, 502, 503, 504] {
            let status = StatusCode::from_u16(status).expect("valid status");
            let error = ExportError::from_http_status(status, requested, b"");
            assert_eq!(error.retry_after(), requested, "{status}");
        }
        let refused = ExportError::from_http_status(StatusCode::BAD_REQUEST, requested, b"");
        assert_eq!(refused.retry_after(), None);
    }

    #[test]
    fn given_transient_error_should_map_to_retryable_sdk_error() {
        let error = ExportError::from_http_status(StatusCode::SERVICE_UNAVAILABLE, None, b"");
        assert!(matches!(Error::from(error), Error::CannotStoreData(_)));
    }

    #[test]
    fn given_long_error_body_should_be_truncated_in_message() {
        let body = vec![b'x'; MAX_ERROR_BODY_BYTES * 4];
        let error = ExportError::from_http_status(StatusCode::BAD_REQUEST, None, &body);
        assert!(error.to_string().len() < MAX_ERROR_BODY_BYTES + 64);
    }

    #[test]
    fn given_protobuf_success_body_should_read_partial_success() {
        let response = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 3,
                error_message: "dropped".to_owned(),
            }),
        };

        let decoded =
            decode_http_response(true, &response.encode_to_vec()).expect("valid response");

        assert_eq!(rejected_log_records(&decoded), Some((3, "dropped")));
    }

    #[test]
    fn given_empty_protobuf_success_body_should_mean_nothing_rejected() {
        let empty = decode_http_response(true, b"").expect("an empty body is a valid response");

        assert!(rejected_log_records(&empty).is_none());
    }

    #[test]
    fn given_undecodable_protobuf_success_body_should_fail_without_retry() {
        let error = decode_http_response(true, &[0xff, 0xff, 0xff])
            .expect_err("the partial-success report is lost");

        assert!(
            !error.is_retryable(),
            "a retry would export the request twice"
        );
    }

    #[test]
    fn given_non_protobuf_success_body_should_mean_nothing_rejected() {
        let text = decode_http_response(false, b"OK").expect("not a protobuf response");
        let json = decode_http_response(false, br#"{"partialSuccess":{"rejectedLogRecords":"2"}}"#)
            .expect("not a protobuf response");

        assert!(rejected_log_records(&text).is_none());
        assert!(rejected_log_records(&json).is_none());
    }

    #[test]
    fn given_protobuf_content_types_should_match_case_insensitively_with_parameters() {
        for value in [
            "application/x-protobuf",
            "Application/X-Protobuf",
            "application/x-protobuf; charset=binary",
            " application/x-protobuf ;",
        ] {
            assert!(is_protobuf(&HeaderValue::from_static(value)), "{value}");
        }
        for value in ["application/json", "application/x-protobufs", "text/plain"] {
            assert!(!is_protobuf(&HeaderValue::from_static(value)), "{value}");
        }
    }

    #[test]
    fn given_success_body_within_limit_should_read_it() {
        let body = vec![1u8; MAX_RESPONSE_BYTES];

        assert_eq!(read_body(body.clone()).expect("within the limit"), body);
    }

    #[test]
    fn given_success_body_above_limit_should_fail_without_retry() {
        let error = read_body(vec![1u8; MAX_RESPONSE_BYTES + 1]).expect_err("above the limit");

        assert!(
            !error.is_retryable(),
            "a retry would export the request twice"
        );
    }

    /// The body that an exporter of this transport prepares for `encoded`.
    fn prepared(grpc: bool, gzip: bool, encoded: &[u8]) -> ExportBody {
        let endpoint = Url::parse("http://localhost:4318").expect("valid endpoint");
        let settings = ExporterSettings {
            gzip,
            ..test_settings(&endpoint, "/v1/logs")
        };
        // A gRPC exporter starts the task of its channel.
        run(async {
            let exporter = if grpc {
                Exporter::grpc(&settings)
            } else {
                Exporter::http(&settings)
            };
            exporter
                .expect("valid settings")
                .prepare_body(encoded.to_vec())
                .expect("body")
        })
    }

    #[test]
    fn given_gzip_should_compress_the_body_once_for_http_and_for_grpc() {
        let body = b"otlp payload";

        for grpc in [false, true] {
            assert_eq!(
                prepared(grpc, false, body).payload,
                body[..],
                "grpc: {grpc}"
            );
            assert_eq!(
                gunzip(&prepared(grpc, true, body).payload),
                body,
                "grpc: {grpc}"
            );
        }
    }

    #[test]
    fn given_prepared_body_should_hold_the_prefix_of_a_grpc_message_and_none_for_http() {
        let body = b"otlp payload";

        let plain = prepared(true, false, body);
        let compressed = prepared(true, true, body);
        let http = prepared(false, false, body);

        assert_eq!(plain.prefix[..], [0, 0, 0, 0, 12]);
        let compressed_len = u8::try_from(compressed.payload.len()).expect("a short message");
        assert_eq!(compressed.prefix[..], [1, 0, 0, 0, compressed_len]);
        assert!(http.prefix.is_empty());
    }

    // The retry loop clones the body for every attempt.
    #[test]
    fn given_prepared_body_should_share_its_bytes_with_every_clone() {
        let body = prepared(true, false, b"otlp payload");

        let again = body.clone();

        assert_eq!(again.prefix.as_ptr(), body.prefix.as_ptr());
        assert_eq!(again.payload.as_ptr(), body.payload.as_ptr());
    }

    #[test]
    fn given_gzip_should_round_trip() {
        let compressed = gzip(b"otlp payload").expect("gzip succeeds");

        assert_eq!(gunzip(&compressed), b"otlp payload");
    }

    #[test]
    fn given_invalid_http_header_name_should_fail_construction() {
        let endpoint = Url::parse("http://localhost:4318").expect("valid endpoint");
        let settings = ExporterSettings {
            headers: vec![("bad header".to_owned(), "v".to_owned())],
            ..test_settings(&endpoint, "/v1/logs")
        };

        assert!(matches!(
            HttpExporter::new(&settings),
            Err(Error::InvalidConfigValue(_))
        ));
    }

    #[test]
    fn given_endpoint_with_trailing_slash_should_build_signal_url() {
        let endpoint = Url::parse("http://collector:4318/").expect("valid endpoint");
        let settings = ExporterSettings {
            gzip: true,
            ..test_settings(&endpoint, "/v1/logs")
        };

        let exporter = HttpExporter::new(&settings).expect("valid settings");

        assert_eq!(exporter.url.as_str(), "http://collector:4318/v1/logs");
        assert!(exporter.gzip);
    }

    #[test]
    fn given_endpoint_with_path_and_query_should_append_signal_path_before_query() {
        let endpoint =
            Url::parse("https://otlp.example.com/otlp/?key=abc").expect("valid endpoint");

        let url = signal_url(&endpoint, "/v1/logs");

        assert_eq!(
            url.as_str(),
            "https://otlp.example.com/otlp/v1/logs?key=abc"
        );
    }
}
