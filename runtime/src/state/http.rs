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

use crate::configs::runtime::{HttpStateConfig, HttpStateMethod, RetryConfig};
use crate::error::RuntimeError;
use crate::state::{StateProvider, StateStorage, StateStorageFactory};
use bytes::Bytes;
use dashmap::DashMap;
use iggy_connector_sdk::{ConnectorState, Error};
use reqwest::header::{
    CONTENT_TYPE, ETAG, HeaderMap, HeaderName, HeaderValue, IF_MATCH, IF_NONE_MATCH, RETRY_AFTER,
};
use reqwest::{Method, StatusCode, Url};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware, RequestBuilder};
use reqwest_tracing::{SpanBackendWithUrl, TracingMiddleware};
use secrecy::ExposeSecret;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const IDEMPOTENCY_KEY_HEADER: HeaderName = HeaderName::from_static("idempotency-key");
const OCTET_STREAM: &str = "application/octet-stream";
const ERROR_BODY_SNIPPET_CHARS: usize = 256;

/// Builds [`HttpStateProvider`]s that store source state at
/// `{url}/source_{connector_key}` on a generic HTTP state server. The shared
/// client (connection pool, static headers, timeout) is built eagerly so a
/// bad URL, TLS, or header configuration fails at boot.
pub struct HttpStateFactory {
    client: ClientWithMiddleware,
    base_url: Url,
    base_url_label: String,
    load_method: Method,
    save_method: Method,
    timeout: Duration,
    retry: RetryPolicy,
    unsettled_saves: UnsettledSaves,
}

/// The saves that a stopped provider left without an outcome, by connector key. The server may
/// still store such a save after the next instance of the source loaded its state, so that
/// instance settles the save before it writes.
type UnsettledSaves = Arc<DashMap<String, PendingSave>>;

impl HttpStateFactory {
    pub fn new(config: &HttpStateConfig) -> Result<Self, RuntimeError> {
        if config.url.trim().is_empty() {
            return Err(RuntimeError::InvalidConfiguration(
                "state.http.url is required when state.storage = \"http\"".to_string(),
            ));
        }
        let base_url = Url::parse(&config.url).map_err(|parse_error| {
            RuntimeError::InvalidConfiguration(format!("Invalid state.http.url: {parse_error}"))
        })?;
        if base_url.cannot_be_a_base() || !matches!(base_url.scheme(), "http" | "https") {
            return Err(RuntimeError::InvalidConfiguration(
                "state.http.url must be an http(s) URL".to_string(),
            ));
        }
        if !base_url.username().is_empty() || base_url.password().is_some() {
            return Err(RuntimeError::InvalidConfiguration(
                "state.http.url must not contain user credentials; use request_headers instead"
                    .to_string(),
            ));
        }
        if base_url.fragment().is_some() {
            return Err(RuntimeError::InvalidConfiguration(
                "state.http.url must not contain a fragment".to_string(),
            ));
        }
        let base_url_label = url_label(&base_url);
        let load_method = load_method(config.load_method)?;
        let save_method = save_method(config.save_method)?;

        let mut headers = HeaderMap::new();
        for (name, value) in &config.request_headers {
            let header_name = HeaderName::from_str(name).map_err(|header_error| {
                RuntimeError::InvalidConfiguration(format!(
                    "Invalid state.http header name '{name}': {header_error}"
                ))
            })?;
            if is_runtime_managed_header(&header_name) {
                return Err(RuntimeError::InvalidConfiguration(format!(
                    "state.http.request_headers cannot override runtime-managed header '{name}'"
                )));
            }
            // The parse error never echoes the value, and marking it
            // sensitive keeps it out of any Debug output downstream.
            let mut header_value =
                HeaderValue::from_str(value.expose_secret()).map_err(|header_error| {
                    RuntimeError::InvalidConfiguration(format!(
                        "Invalid state.http header value for '{name}': {header_error}"
                    ))
                })?;
            header_value.set_sensitive(true);
            let _: Option<_> = headers.insert(header_name, header_value);
        }

        let timeout = config.timeout.get_duration();
        // Redirects are disabled: a redirected conditional PUT could drop the
        // body or method, so any 3xx is surfaced as a protocol violation.
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|client_error| {
                RuntimeError::InvalidConfiguration(format!(
                    "Failed to build the state HTTP client: {client_error}"
                ))
            })?;
        let client = ClientBuilder::new(client)
            .with(TracingMiddleware::<SpanBackendWithUrl>::new())
            .build();

        Ok(Self {
            client,
            base_url,
            base_url_label,
            load_method,
            save_method,
            timeout,
            retry: RetryPolicy::from(&config.retry),
            unsettled_saves: UnsettledSaves::default(),
        })
    }
}

impl StateStorageFactory for HttpStateFactory {
    fn storage_for(&self, connector_key: &str) -> Result<StateStorage, RuntimeError> {
        let mut resource_url = self.base_url.clone();
        {
            let mut segments = resource_url.path_segments_mut().map_err(|()| {
                RuntimeError::InvalidConfiguration(format!(
                    "State URL cannot host per-connector resources: {}",
                    self.base_url_label
                ))
            })?;
            // push() percent-encodes the segment, so any connector key is safe
            // in the path. pop_if_empty() tolerates a trailing slash in the
            // configured base URL.
            let _: &mut _ = segments.pop_if_empty();
            let _: &mut _ = segments.push(&format!("source_{connector_key}"));
        }
        let provider = HttpStateProvider::new(self, connector_key, resource_url);
        Ok(StateStorage::Http(Box::new(provider)))
    }
}

impl fmt::Debug for HttpStateFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpStateFactory")
            .field("base_url", &self.base_url_label)
            .field("load_method", &self.load_method)
            .field("save_method", &self.save_method)
            .field("timeout", &self.timeout)
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}

/// Stores one source connector's state on an HTTP state server with
/// optimistic concurrency: every read remembers the returned `ETag`, every
/// write is conditional (`If-Match`, or `If-None-Match: *` before the first
/// write), and every write carries an `Idempotency-Key` that is stable across
/// the retries of one logical save.
///
/// Errors are classified per the state protocol contract: `5xx`, timeouts and
/// connect failures are [`Error::TransientState`] after bounded retries;
/// version conflicts, lost authorization and protocol violations are
/// [`Error::PermanentState`]. Any permanent save error latches the provider,
/// so later saves fail fast with [`Error::StateLatched`] without touching the
/// network.
pub struct HttpStateProvider {
    client: ClientWithMiddleware,
    resource_label: String,
    resource_url: Url,
    load_method: Method,
    save_method: Method,
    timeout: Duration,
    retry: RetryPolicy,
    tracker: Mutex<StateTracker>,
    latched: AtomicBool,
    connector_key: String,
    unsettled_saves: UnsettledSaves,
}

impl HttpStateProvider {
    fn new(factory: &HttpStateFactory, connector_key: &str, resource_url: Url) -> Self {
        let pending = factory
            .unsettled_saves
            .remove(connector_key)
            .map(|(_, pending)| pending);
        Self {
            client: factory.client.clone(),
            resource_label: url_label(&resource_url),
            resource_url,
            load_method: factory.load_method.clone(),
            save_method: factory.save_method.clone(),
            timeout: factory.timeout,
            retry: factory.retry.clone(),
            tracker: Mutex::new(StateTracker {
                pending,
                ..StateTracker::default()
            }),
            latched: AtomicBool::new(false),
            connector_key: connector_key.to_owned(),
            unsettled_saves: Arc::clone(&factory.unsettled_saves),
        }
    }

    /// Settles the save that a previous provider left without an outcome before the load
    /// reads the state. A save that may still run returns a transient error and stays pending,
    /// so the restarted source does not load stale state and later overwrite the late commit.
    /// Only a version conflict, which the previous instance's save can never pass, lets this
    /// instance start from the stored state. Any other failure fails the load, and a save that
    /// may still be stored stays pending for the next instance.
    async fn settle_inherited_save(&self, tracker: &mut StateTracker) -> Result<(), Error> {
        match self.commit_pending(tracker).await {
            Ok(()) => {
                info!(
                    "Settled the save to {} that the previous instance of the source left without an answer",
                    self.resource_label
                );
                Ok(())
            }
            Err(SaveError::Conflict(refusal)) => {
                warn!(
                    "The save to {} that the previous instance of the source left without an answer was refused, so this instance starts from the stored state: {refusal}",
                    self.resource_label
                );
                Ok(())
            }
            Err(SaveError::Failed(Error::TransientState(reason))) => {
                warn!(
                    "The save to {} that the previous instance of the source left without an answer is not settled yet and stays pending: {reason}",
                    self.resource_label
                );
                Err(Error::TransientState(reason))
            }
            Err(SaveError::Failed(failure)) => {
                warn!(
                    "The save to {} that the previous instance of the source left without an answer could not be settled: {failure}",
                    self.resource_label
                );
                Err(failure)
            }
        }
    }

    pub(crate) fn is_latched(&self) -> bool {
        self.latched.load(Ordering::Acquire)
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the guard through the complete state transition and its reporting"
    )]
    pub(crate) async fn resolve_pending(&self) -> Result<(), Error> {
        if self.is_latched() {
            return Err(Error::StateLatched);
        }
        let mut tracker = self.tracker.lock().await;
        // The forwarding loop resolves before each batch, so only the batch that resolved a save
        // may reuse its outcome. A later batch writes again, and a checkpoint that another writer
        // replaced in between answers with a conflict.
        tracker.resolved = None;
        if self.is_latched() {
            return Err(Error::StateLatched);
        }
        let Some(body) = tracker.pending.as_ref().map(|pending| pending.body.clone()) else {
            return Ok(());
        };
        self.commit_pending_and_latch(&mut tracker).await?;
        tracker.resolved = Some(body);
        Ok(())
    }

    async fn load_with_version(
        &self,
        version: &mut TrackedVersion,
    ) -> Result<Option<Bytes>, Error> {
        match self.execute_load_with_retry().await? {
            LoadResponse::Found { etag, bytes } => {
                debug!(
                    "Loaded state from {} ({} bytes)",
                    self.resource_label,
                    bytes.len()
                );
                *version = TrackedVersion::Etag(etag);
                // A zero-length body is valid state, unlike the file backend
                // where an empty file means "no state yet".
                Ok(Some(bytes))
            }
            LoadResponse::NotFound => {
                info!("No state stored at {}, starting fresh", self.resource_label);
                *version = TrackedVersion::Absent;
                Ok(None)
            }
            LoadResponse::Failure(response) => {
                let status = response.status();
                Err(Error::PermanentState(
                    describe_failure("load", status, &self.resource_label, response).await,
                ))
            }
        }
    }

    async fn execute_load_with_retry(&self) -> Result<LoadResponse, Error> {
        let max_attempts = if self.retry.enabled {
            self.retry.max_attempts
        } else {
            0
        };
        let mut attempt = 0u32;
        loop {
            let failure = match self
                .client
                .request(self.load_method.clone(), self.resource_url.clone())
                .send()
                .await
            {
                Ok(response) if is_transient_status(response.status()) => {
                    TransientFailure::Status(response)
                }
                Ok(response) if response.status() == StatusCode::OK => {
                    let etag = required_etag(&response, "load", &self.resource_label)?;
                    match response.bytes().await {
                        Ok(bytes) => return Ok(LoadResponse::Found { etag, bytes }),
                        Err(read_error) => {
                            TransientFailure::Read(read_error.without_url().to_string())
                        }
                    }
                }
                Ok(response) if response.status() == StatusCode::NOT_FOUND => {
                    return Ok(LoadResponse::NotFound);
                }
                Ok(response) => return Ok(LoadResponse::Failure(response)),
                Err(send_error) => TransientFailure::Send(send_error.without_url()),
            };
            if attempt >= max_attempts {
                return Err(Error::TransientState(failure.describe(
                    "load",
                    &self.resource_label,
                    attempt + 1,
                )));
            }
            let delay = self.retry.delay_for(attempt, failure.retry_after());
            warn!(
                "load against {} hit a transient failure, retrying in {delay:?} (attempt {} of {})",
                self.resource_label,
                attempt + 1,
                max_attempts + 1
            );
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
    }

    fn build_save_request(&self, pending: &PendingSave) -> RequestBuilder {
        self.client
            .request(self.save_method.clone(), self.resource_url.clone())
            .header(
                pending.condition_name.clone(),
                pending.condition_value.clone(),
            )
            .header(IDEMPOTENCY_KEY_HEADER, pending.idempotency_key.as_str())
            .header(CONTENT_TYPE, OCTET_STREAM)
            .body(pending.body.clone())
    }

    async fn execute_save_with_retry(
        &self,
        pending: &mut PendingSave,
    ) -> Result<reqwest::Response, Error> {
        let max_attempts = if self.retry.enabled {
            self.retry.max_attempts
        } else {
            0
        };
        let mut attempt = 0u32;
        loop {
            pending.wait_for_retry_at().await;
            let failure = match self.build_save_request(pending).send().await {
                Ok(response) => {
                    self.record_retry_at(pending, &response);
                    if !is_transient_status(response.status()) {
                        return Ok(response);
                    }
                    TransientFailure::Status(response)
                }
                Err(send_error) => TransientFailure::Send(send_error.without_url()),
            };
            // Not reset on a failed connect: an earlier try of unknown outcome still counts.
            pending.unsettled |= failure.may_have_reached_server();
            if attempt >= max_attempts {
                return Err(Error::TransientState(failure.describe(
                    "save",
                    &self.resource_label,
                    attempt + 1,
                )));
            }
            let delay = self.retry.delay_for(attempt, failure.retry_after());
            warn!(
                "save against {} hit a transient failure, retrying in {delay:?} (attempt {} of {})",
                self.resource_label,
                attempt + 1,
                max_attempts + 1
            );
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
    }

    async fn send_save_once(&self, pending: &mut PendingSave) -> Result<reqwest::Response, Error> {
        pending.wait_for_retry_at().await;
        match self.build_save_request(pending).send().await {
            Ok(response) => {
                self.record_retry_at(pending, &response);
                if is_transient_status(response.status()) {
                    pending.unsettled = true;
                }
                Ok(response)
            }
            Err(send_error) => {
                let failure = TransientFailure::Send(send_error.without_url());
                pending.unsettled |= failure.may_have_reached_server();
                Err(Error::TransientState(failure.describe(
                    "save",
                    &self.resource_label,
                    1,
                )))
            }
        }
    }

    /// Records when the server allows the next try of `pending`, from the `Retry-After` of
    /// `response` capped at `max_backoff`.
    fn record_retry_at(&self, pending: &mut PendingSave, response: &reqwest::Response) {
        pending.retry_at = retry_after_header(response)
            .map(|retry_after| Instant::now() + retry_after.min(self.retry.max_backoff));
    }

    async fn commit_pending_and_latch(&self, tracker: &mut StateTracker) -> Result<(), Error> {
        self.commit_pending(tracker).await.map_err(|save_error| {
            let error = Error::from(save_error);
            if matches!(error, Error::PermanentState(_)) {
                self.latch();
            }
            error
        })
    }

    async fn commit_pending(&self, tracker: &mut StateTracker) -> Result<(), SaveError> {
        let Some(pending) = tracker.pending.as_mut() else {
            return Err(Error::PermanentState(format!(
                "No pending state write exists for {}",
                self.resource_label
            ))
            .into());
        };
        let response = self.execute_save_with_retry(pending).await?;
        let status = response.status();
        let unsettled = pending.unsettled;

        match status {
            StatusCode::OK | StatusCode::CREATED | StatusCode::NO_CONTENT => self
                .finish_save_response(tracker, &response)
                .map_err(SaveError::Failed),
            StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT if unsettled => {
                let refusal =
                    describe_failure("save", status, &self.resource_label, response).await;
                self.settle_refused_repeat(tracker, refusal).await
            }
            StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT => {
                let message = self.permanent_save_error(status, response).await;
                Err(tracker.refuse_conflict(message))
            }
            _ => {
                let message = self.permanent_save_error(status, response).await;
                Err(tracker.refuse_save(message))
            }
        }
    }

    fn finish_save_response(
        &self,
        tracker: &mut StateTracker,
        response: &reqwest::Response,
    ) -> Result<(), Error> {
        match required_etag(response, "save", &self.resource_label) {
            Ok(etag) => {
                let body_len = tracker
                    .pending
                    .as_ref()
                    .map_or(0, |pending| pending.body.len());
                debug!("Saved state to {} ({body_len} bytes)", self.resource_label);
                tracker.version = TrackedVersion::Etag(etag);
                tracker.pending = None;
                Ok(())
            }
            Err(etag_error) => {
                // The server stored the save, so no later instance repeats it.
                tracker.pending = None;
                Err(etag_error)
            }
        }
    }

    async fn permanent_save_error(
        &self,
        status: StatusCode,
        response: reqwest::Response,
    ) -> String {
        let mut message = describe_failure("save", status, &self.resource_label, response).await;
        if matches!(
            status,
            StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT
        ) {
            message.push_str(
                "; the stored state changed under this writer or its write authority was revoked",
            );
        }
        message
    }

    /// Settles a save that the server refused with 409 or 412 after an earlier try of it got no
    /// answer. That try may have stored the state, or may still run at the server, so the stored
    /// state decides: the version that the save is conditioned on means nothing committed yet,
    /// a new version holding the bytes of this save means an earlier try stored them, and
    /// anything else is another writer. While the version stays unchanged, the runtime waits
    /// within a bounded budget and then repeats once under a new key so a stuck 409 key cannot
    /// block the source indefinitely. No repeat goes out before the time that the server's
    /// capped `Retry-After` allows, not even past the budget or under the new key.
    async fn settle_refused_repeat(
        &self,
        tracker: &mut StateTracker,
        mut refusal: String,
    ) -> Result<(), SaveError> {
        let budget = self.in_flight_wait_budget();
        let deadline = Instant::now() + budget;
        let mut wait_attempt = 0u32;
        let mut rotated_key = false;

        loop {
            let outcome = {
                let pending = tracker.pending.as_ref().ok_or_else(|| {
                    Error::PermanentState(format!(
                        "No pending state write exists for {}",
                        self.resource_label
                    ))
                })?;
                self.inspect_refused_repeat(pending).await?
            };
            match outcome {
                RepeatOutcome::Committed(stored_version) => {
                    info!(
                        "{refusal}, but {} holds the state of this save, so an earlier try stored it",
                        self.resource_label
                    );
                    tracker.version = stored_version;
                    tracker.pending = None;
                    return Ok(());
                }
                RepeatOutcome::Conflict => {
                    return Err(tracker.refuse_conflict(format!(
                        "{refusal}; the stored state changed under this writer or its write authority was revoked"
                    )));
                }
                RepeatOutcome::Unchanged => {}
            }

            if rotated_key {
                warn!(
                    "{refusal}, and {} still holds the version that the save expects after repeating under a new idempotency key; the save stays pending",
                    self.resource_label
                );
                return Err(Error::TransientState(format!(
                    "{refusal}; an earlier try of this save may still run"
                ))
                .into());
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                let delay = self.in_flight_poll_delay(wait_attempt).min(remaining);
                tokio::time::sleep(delay).await;
                wait_attempt = wait_attempt.saturating_add(1);
            }
            let Some(pending) = tracker.pending.as_mut() else {
                return Err(Error::PermanentState(format!(
                    "No pending state write exists for {}",
                    self.resource_label
                ))
                .into());
            };
            if remaining.is_zero() {
                pending.rotate_idempotency_key();
                rotated_key = true;
                warn!(
                    "{refusal}, and {} still holds the version that the save expects after waiting {budget:?}; repeating the save under a new idempotency key",
                    self.resource_label
                );
            }
            let response = self.send_save_once(pending).await?;

            match response.status() {
                StatusCode::OK | StatusCode::CREATED | StatusCode::NO_CONTENT => {
                    return self
                        .finish_save_response(tracker, &response)
                        .map_err(SaveError::Failed);
                }
                status @ (StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT) => {
                    refusal =
                        describe_failure("save", status, &self.resource_label, response).await;
                }
                status if is_transient_status(status) => {
                    let failure = TransientFailure::Status(response);
                    return Err(Error::TransientState(failure.describe(
                        "save",
                        &self.resource_label,
                        1,
                    ))
                    .into());
                }
                status => {
                    let message = self.permanent_save_error(status, response).await;
                    return Err(tracker.refuse_save(message));
                }
            }
        }
    }

    async fn inspect_refused_repeat(&self, pending: &PendingSave) -> Result<RepeatOutcome, Error> {
        let mut stored_version = TrackedVersion::Unknown;
        let stored = self.load_with_version(&mut stored_version).await?;
        // Check the version before the bytes: saving unchanged bytes while the first try still
        // runs matches the pre-commit body at the expected version.
        if pending.expects_version(&stored_version) {
            return Ok(RepeatOutcome::Unchanged);
        }
        if stored.is_some_and(|stored| stored == pending.body) {
            return Ok(RepeatOutcome::Committed(stored_version));
        }
        Ok(RepeatOutcome::Conflict)
    }

    const fn in_flight_wait_budget(&self) -> Duration {
        self.timeout
    }

    fn in_flight_poll_delay(&self, attempt: u32) -> Duration {
        let delay = self.retry.delay_for(attempt, None);
        if delay.is_zero() {
            Duration::from_millis(10).min(self.in_flight_wait_budget())
        } else {
            delay
        }
    }

    fn latch(&self) {
        self.latched.store(true, Ordering::Release);
        error!(
            "State provider for {} latched after a permanent save error; further saves fail fast until restart",
            self.resource_label
        );
    }
}

impl StateProvider for HttpStateProvider {
    async fn load(&self) -> Result<Option<ConnectorState>, Error> {
        let mut tracker = self.tracker.lock().await;
        if tracker.pending.is_some() {
            self.settle_inherited_save(&mut tracker).await?;
        }
        let stored = self.load_with_version(&mut tracker.version).await?;
        tracker.resolved = None;
        drop(tracker);
        Ok(stored.map(|bytes| ConnectorState(bytes.into())))
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "Keep the guard through the complete state transition and its reporting"
    )]
    async fn save(&self, state: ConnectorState) -> Result<(), Error> {
        if self.is_latched() {
            return Err(Error::StateLatched);
        }
        let mut tracker = self.tracker.lock().await;
        // Re-check under the lock: a concurrent save may have latched while
        // this one was waiting.
        if self.is_latched() {
            return Err(Error::StateLatched);
        }
        if matches!(tracker.version, TrackedVersion::Unknown) {
            // Never issue an unconditional write. The runtime always loads at
            // init, so this safety net should not trigger in practice.
            warn!(
                "Saving state to {} before any load; loading first to resolve the stored version",
                self.resource_label
            );
            if let Err(load_error) = self.load_with_version(&mut tracker.version).await {
                if matches!(load_error, Error::PermanentState(_)) {
                    self.latch();
                }
                return Err(load_error);
            }
        }
        let body = Bytes::from(state.0);
        if tracker
            .resolved
            .take()
            .is_some_and(|resolved| resolved == body)
        {
            // `resolve_pending` already stored these bytes under the key of their save.
            return Ok(());
        }
        if let Some(pending) = tracker.pending.as_ref() {
            if pending.body == body {
                return self.commit_pending_and_latch(&mut tracker).await;
            }
            self.commit_pending_and_latch(&mut tracker).await?;
        }
        tracker.pending = Some(PendingSave::new(
            &tracker.version,
            body,
            &self.resource_label,
        )?);
        self.commit_pending_and_latch(&mut tracker).await
    }
}

impl Drop for HttpStateProvider {
    fn drop(&mut self) {
        // Also from a latched provider: a save leaves the tracker only once the server confirmed
        // its outcome, so one that is still here may be stored later.
        if let Some(mut pending) = self.tracker.get_mut().pending.take() {
            pending.unsettled = true;
            let connector_key = std::mem::take(&mut self.connector_key);
            let _: Option<PendingSave> = self.unsettled_saves.insert(connector_key, pending);
        }
    }
}

impl fmt::Debug for HttpStateProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpStateProvider")
            .field("resource_url", &self.resource_label)
            .field("load_method", &self.load_method)
            .field("save_method", &self.save_method)
            .field("timeout", &self.timeout)
            .field("retry", &self.retry)
            .field("latched", &self.latched.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct StateTracker {
    version: TrackedVersion,
    pending: Option<PendingSave>,
    /// The bytes of the save that `resolve_pending` stored before the current batch. The
    /// forwarding loop saves the same bytes again after the send of that batch, and that is the
    /// same logical save.
    resolved: Option<Bytes>,
}

impl StateTracker {
    /// Drops a save that can never be stored because the stored state changed under this writer.
    fn refuse_conflict(&mut self, message: String) -> SaveError {
        self.pending = None;
        SaveError::Conflict(message)
    }

    /// Drops a save without a try of unknown outcome after a permanent failure other than a
    /// version conflict. Otherwise an earlier try may still be stored, so the save stays and a
    /// stopped provider hands it to the next instance.
    fn refuse_save(&mut self, message: String) -> SaveError {
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| !pending.unsettled)
        {
            self.pending = None;
        }
        SaveError::Failed(Error::PermanentState(message))
    }
}

#[derive(Debug)]
struct PendingSave {
    condition_name: HeaderName,
    condition_value: HeaderValue,
    idempotency_key: String,
    body: Bytes,
    /// A try of this save got no answer, so the server may have stored it or may still run it.
    unsettled: bool,
    /// The earliest time that the server allows another try, from the capped `Retry-After` of
    /// its last answer. It also holds for a later call and for a try under a new key.
    retry_at: Option<Instant>,
}

enum RepeatOutcome {
    Committed(TrackedVersion),
    Unchanged,
    Conflict,
}

/// A failed save. A version conflict is told apart because the save can never be stored, so an
/// instance that inherited it starts from the stored state instead of failing its load.
enum SaveError {
    Conflict(String),
    Failed(Error),
}

impl From<Error> for SaveError {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

impl From<SaveError> for Error {
    fn from(error: SaveError) -> Self {
        match error {
            SaveError::Conflict(message) => Self::PermanentState(message),
            SaveError::Failed(error) => error,
        }
    }
}

impl PendingSave {
    fn new(version: &TrackedVersion, body: Bytes, url: &str) -> Result<Self, Error> {
        let (condition_name, condition_value) = match version {
            TrackedVersion::Etag(etag) => (
                IF_MATCH,
                HeaderValue::from_str(etag).map_err(|_| {
                    Error::PermanentState(format!(
                        "Tracked ETag for {url} is not a valid header value"
                    ))
                })?,
            ),
            TrackedVersion::Absent => (IF_NONE_MATCH, HeaderValue::from_static("*")),
            TrackedVersion::Unknown => {
                return Err(Error::PermanentState(format!(
                    "State version for {url} is unresolved after load"
                )));
            }
        };
        Ok(Self {
            condition_name,
            condition_value,
            idempotency_key: Uuid::new_v4().to_string(),
            body,
            unsettled: false,
            retry_at: None,
        })
    }

    fn expects_version(&self, version: &TrackedVersion) -> bool {
        match version {
            TrackedVersion::Absent => {
                self.condition_name == IF_NONE_MATCH && self.condition_value.as_bytes() == b"*"
            }
            TrackedVersion::Etag(etag) => {
                self.condition_name == IF_MATCH
                    && self.condition_value.as_bytes() == etag.as_bytes()
            }
            TrackedVersion::Unknown => false,
        }
    }

    fn rotate_idempotency_key(&mut self) {
        self.idempotency_key = Uuid::new_v4().to_string();
    }

    async fn wait_for_retry_at(&self) {
        if let Some(retry_at) = self.retry_at {
            tokio::time::sleep_until(retry_at.into()).await;
        }
    }
}

enum LoadResponse {
    Found { etag: String, bytes: Bytes },
    NotFound,
    Failure(reqwest::Response),
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
enum TrackedVersion {
    #[default]
    Unknown,
    Absent,
    Etag(String),
}

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    enabled: bool,
    max_attempts: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    backoff_multiplier: u32,
}

impl RetryPolicy {
    fn delay_for(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        // Retry-After is honored but capped at max_backoff so a hostile or
        // misconfigured server cannot stall the forwarding loop indefinitely.
        if let Some(retry_after) = retry_after {
            return retry_after.min(self.max_backoff);
        }
        let factor = self
            .backoff_multiplier
            .checked_pow(attempt)
            .unwrap_or(u32::MAX);
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

impl From<&RetryConfig> for RetryPolicy {
    fn from(config: &RetryConfig) -> Self {
        Self {
            enabled: config.enabled,
            max_attempts: config.max_attempts,
            initial_backoff: config.initial_backoff.get_duration(),
            max_backoff: config.max_backoff.get_duration(),
            backoff_multiplier: config.backoff_multiplier,
        }
    }
}

enum TransientFailure {
    Status(reqwest::Response),
    Send(reqwest_middleware::Error),
    Read(String),
}

impl TransientFailure {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Status(response) => retry_after_header(response),
            Self::Send(_) | Self::Read(_) => None,
        }
    }

    /// Whether the server may have received the request. A failed connect sent nothing, so a
    /// refusal that follows it cannot come from this request.
    fn may_have_reached_server(&self) -> bool {
        match self {
            Self::Send(send_error) => !send_error.is_connect(),
            Self::Status(_) | Self::Read(_) => true,
        }
    }

    fn describe(&self, operation: &str, url: &str, attempts: u32) -> String {
        match self {
            Self::Status(response) => format!(
                "{operation} against {url} still failing with HTTP {} after {attempts} attempts",
                response.status()
            ),
            Self::Send(send_error) => {
                format!(
                    "{operation} against {url} still failing after {attempts} attempts: {send_error}"
                )
            }
            Self::Read(read_error) => format!(
                "{operation} against {url} still failing while reading the response body after {attempts} attempts: {read_error}"
            ),
        }
    }
}

fn url_label(url: &Url) -> String {
    let mut label = url.clone();
    if label.query().is_some() {
        label.set_query(Some("redacted"));
    }
    label.to_string()
}

fn load_method(method: HttpStateMethod) -> Result<Method, RuntimeError> {
    match method {
        HttpStateMethod::Get => Ok(Method::GET),
        HttpStateMethod::Post => Ok(Method::POST),
        other @ (HttpStateMethod::Put | HttpStateMethod::Patch) => {
            Err(RuntimeError::InvalidConfiguration(format!(
                "state.http.load_method must be GET or POST, got {other}"
            )))
        }
    }
}

fn save_method(method: HttpStateMethod) -> Result<Method, RuntimeError> {
    match method {
        HttpStateMethod::Put => Ok(Method::PUT),
        HttpStateMethod::Post => Ok(Method::POST),
        HttpStateMethod::Patch => Ok(Method::PATCH),
        other @ HttpStateMethod::Get => Err(RuntimeError::InvalidConfiguration(format!(
            "state.http.save_method must be PUT, POST, or PATCH, got {other}"
        ))),
    }
}

fn retry_after_header(response: &reqwest::Response) -> Option<Duration> {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
}

fn is_transient_status(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_EARLY
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

fn required_etag(
    response: &reqwest::Response,
    operation: &str,
    url: &str,
) -> Result<String, Error> {
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            Error::PermanentState(format!(
                "{operation} against {url} succeeded with HTTP {} but returned no usable ETag; \
                 the state server violates the protocol contract",
                response.status()
            ))
        })?;
    if !is_strong_etag(etag) {
        return Err(Error::PermanentState(format!(
            "{operation} against {url} succeeded with HTTP {} but returned invalid strong ETag '{etag}'; the state server violates the protocol contract",
            response.status()
        )));
    }
    Ok(etag.to_owned())
}

fn is_strong_etag(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() >= 2
        && bytes.first() == Some(&b'"')
        && bytes.last() == Some(&b'"')
        && bytes[1..bytes.len() - 1]
            .iter()
            .all(|byte| *byte == 0x21 || (0x23..=0x7e).contains(byte))
}

fn is_runtime_managed_header(name: &HeaderName) -> bool {
    name == IF_MATCH
        || name == IF_NONE_MATCH
        || name == IDEMPOTENCY_KEY_HEADER
        || name == CONTENT_TYPE
}

async fn describe_failure(
    operation: &str,
    status: StatusCode,
    url: &str,
    response: reqwest::Response,
) -> String {
    let detail = match response.text().await {
        Ok(body) if !body.is_empty() => {
            let snippet: String = body.chars().take(ERROR_BODY_SNIPPET_CHARS).collect();
            format!(" - {snippet}")
        }
        _ => String::new(),
    };
    format!("{operation} against {url} returned HTTP {status}{detail}")
}

#[cfg(test)]
#[expect(
    clippy::significant_drop_tightening,
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use super::*;
    use iggy_common::IggyDuration;
    use secrecy::SecretString;
    use std::collections::{HashMap, HashSet};
    use std::fmt::Write as _;
    use std::sync::atomic::AtomicU64;
    use std::sync::{Arc, Mutex as StdMutex};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpSocket};
    use tracing::Level;
    use tracing::field::{Field, Visit};
    use tracing::subscriber::DefaultGuard;
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::filter::LevelFilter;
    use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt};
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    const RESOURCE_PATH: &str = "/source_test";
    const STATE_URL_QUERY_SECRET: &str = "state-query-secret-not-for-logs";

    fn test_config(url: &str) -> HttpStateConfig {
        HttpStateConfig {
            url: url.to_string(),
            load_method: HttpStateMethod::Get,
            save_method: HttpStateMethod::Put,
            timeout: IggyDuration::new(Duration::from_secs(5)),
            request_headers: HashMap::new(),
            retry: RetryConfig {
                enabled: true,
                max_attempts: 2,
                initial_backoff: IggyDuration::new(Duration::from_millis(1)),
                max_backoff: IggyDuration::new(Duration::from_millis(5)),
                backoff_multiplier: 2,
            },
        }
    }

    fn storage_for(config: &HttpStateConfig) -> StateStorage {
        HttpStateFactory::new(config)
            .expect("test factory should build")
            .storage_for("test")
            .expect("test storage should build")
    }

    fn storage(server: &MockServer) -> StateStorage {
        storage_for(&test_config(&server.uri()))
    }

    fn ok_with_etag(etag: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).insert_header(ETAG, etag)
    }

    async fn requests_of(server: &MockServer, http_method: Method) -> Vec<Request> {
        server
            .received_requests()
            .await
            .expect("request recording is enabled")
            .into_iter()
            .filter(|request| request.method == http_method)
            .collect()
    }

    #[tokio::test]
    async fn given_stored_state_when_loaded_should_return_bytes_and_track_etag() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\"").set_body_bytes(vec![1, 2, 3]))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .and(header(IF_MATCH.as_str(), "\"v1\""))
            .respond_with(ok_with_etag("\"v2\""))
            .mount(&server)
            .await;

        let storage = storage(&server);
        let loaded = storage.load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![1, 2, 3]);
        storage
            .save(ConnectorState(vec![4, 5]))
            .await
            .expect("save with the tracked ETag should hit the If-Match mock");
    }

    #[tokio::test]
    async fn given_empty_body_when_loaded_should_return_empty_state() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\""))
            .mount(&server)
            .await;

        let loaded = storage(&server).load().await.unwrap();
        assert_eq!(
            loaded.expect("zero-length body is valid state").0,
            Vec::<u8>::new()
        );
    }

    #[tokio::test]
    async fn given_missing_state_when_loaded_should_return_none_then_create_on_save() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .and(header(IF_NONE_MATCH.as_str(), "*"))
            .and(header(CONTENT_TYPE.as_str(), OCTET_STREAM))
            .respond_with(ResponseTemplate::new(201).insert_header(ETAG, "\"v1\""))
            .mount(&server)
            .await;

        let storage = storage(&server);
        assert!(storage.load().await.unwrap().is_none());
        storage
            .save(ConnectorState(vec![7]))
            .await
            .expect("first save should create via If-None-Match: *");
        let puts = requests_of(&server, Method::PUT).await;
        assert_eq!(puts.len(), 1);
        assert!(puts[0].headers.get(&IDEMPOTENCY_KEY_HEADER).is_some());
    }

    #[tokio::test]
    async fn given_success_without_etag_when_loaded_should_classify_permanent() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![1]))
            .mount(&server)
            .await;

        let result = storage(&server).load().await;
        assert!(
            matches!(result, Err(Error::PermanentState(_))),
            "missing ETag on load must be a protocol violation, got {result:?}"
        );
    }

    #[tokio::test]
    async fn given_non_strong_etag_when_loaded_should_classify_permanent() {
        for etag in ["W/\"v1\"", "*"] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(RESOURCE_PATH))
                .respond_with(ResponseTemplate::new(200).insert_header(ETAG, etag))
                .mount(&server)
                .await;

            let result = storage(&server).load().await;
            assert!(
                matches!(result, Err(Error::PermanentState(_))),
                "ETag {etag} must not be accepted for optimistic concurrency, got {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_terminal_statuses_when_loaded_should_classify_permanent() {
        for status in [401u16, 403, 400] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(RESOURCE_PATH))
                .respond_with(ResponseTemplate::new(status))
                .mount(&server)
                .await;

            let result = storage(&server).load().await;
            assert!(
                matches!(result, Err(Error::PermanentState(_))),
                "HTTP {status} on load must be permanent, got {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_server_error_then_success_when_loaded_should_retry() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\"").set_body_bytes(vec![9]))
            .mount(&server)
            .await;

        let loaded = storage(&server).load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![9]);
    }

    #[tokio::test]
    async fn given_persistent_server_errors_when_loaded_should_exhaust_as_transient() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(503))
            .expect(3) // initial try + max_attempts retries
            .mount(&server)
            .await;

        let result = storage(&server).load().await;
        assert!(
            matches!(result, Err(Error::TransientState(_))),
            "exhausted retries must be transient, got {result:?}"
        );
    }

    #[tokio::test]
    async fn given_retry_after_when_retrying_should_wait_at_least_that_long() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "1"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\""))
            .mount(&server)
            .await;

        let mut config = test_config(&server.uri());
        config.retry.max_backoff = IggyDuration::new(Duration::from_secs(2));
        let started = Instant::now();
        storage_for(&config).load().await.unwrap();
        assert!(
            started.elapsed() >= Duration::from_secs(1),
            "Retry-After: 1 should delay the retry, elapsed {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn given_unresponsive_server_when_loaded_should_classify_transient() {
        // Bound but never accepted: the request times out instead of racing
        // other tests for a recycled port.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut config = test_config(&format!("http://127.0.0.1:{port}"));
        config.timeout = IggyDuration::new(Duration::from_millis(200));
        config.retry.enabled = false;

        let result = storage_for(&config).load().await;
        assert!(
            matches!(result, Err(Error::TransientState(_))),
            "a timed-out request must be transient, got {result:?}"
        );
    }

    #[tokio::test]
    async fn given_truncated_body_when_loaded_should_redact_url_secrets() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind state server");
        let address = listener.local_addr().expect("state server address");
        let mut config = test_config(&format!("http://{address}?token={STATE_URL_QUERY_SECRET}"));
        config.retry.enabled = false;
        let storage = storage_for(&config);
        let respond = async {
            let (socket, _) = listener.accept().await.expect("accept state request");
            let mut connection = BufReader::new(socket);
            let mut line = String::new();
            loop {
                line.clear();
                let read = connection
                    .read_line(&mut line)
                    .await
                    .expect("read request headers");
                assert_ne!(read, 0, "request must include complete headers");
                if line == "\r\n" {
                    break;
                }
            }
            connection
                .write_all(b"HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nx")
                .await
                .expect("send truncated state body");
            connection.shutdown().await.expect("close state response");
        };
        let ((), result) = tokio::time::timeout(config.timeout.get_duration(), async {
            tokio::join!(respond, storage.load())
        })
        .await
        .expect("state request must finish");
        let Err(Error::TransientState(message)) = result else {
            panic!("body-read failure must be transient, got {result:?}");
        };
        assert!(
            message.contains("while reading the response body"),
            "{message}"
        );
        assert!(message.contains(RESOURCE_PATH), "{message}");
        assert!(!message.contains(STATE_URL_QUERY_SECRET), "{message}");
    }

    #[tokio::test]
    async fn given_version_conflict_when_saved_should_latch() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(412))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        let result = storage.save(ConnectorState(vec![1])).await;
        assert!(matches!(result, Err(Error::PermanentState(_))));

        let requests_before = requests_of(&server, Method::PUT).await.len();
        let latched = storage.save(ConnectorState(vec![2])).await;
        assert!(
            matches!(latched, Err(Error::StateLatched)),
            "expected StateLatched, got {latched:?}"
        );
        assert_eq!(
            requests_of(&server, Method::PUT).await.len(),
            requests_before,
            "a latched save must not touch the network"
        );
    }

    #[tokio::test]
    async fn given_forbidden_save_should_latch() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        assert!(matches!(
            storage.save(ConnectorState(vec![1])).await,
            Err(Error::PermanentState(_))
        ));
        assert!(matches!(
            storage.save(ConnectorState(vec![2])).await,
            Err(Error::StateLatched)
        ));
    }

    #[tokio::test]
    async fn given_save_success_without_etag_should_latch() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        assert!(matches!(
            storage.save(ConnectorState(vec![1])).await,
            Err(Error::PermanentState(_))
        ));
        assert!(matches!(
            storage.save(ConnectorState(vec![2])).await,
            Err(Error::StateLatched)
        ));
    }

    #[tokio::test]
    async fn given_transient_save_failures_when_retried_should_reuse_idempotency_key_and_body() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\""))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        storage.save(ConnectorState(vec![1, 2, 3])).await.unwrap();

        let puts = requests_of(&server, Method::PUT).await;
        assert_eq!(puts.len(), 3, "one initial try plus two retries");
        let first_key = puts[0]
            .headers
            .get(&IDEMPOTENCY_KEY_HEADER)
            .expect("idempotency key must be present")
            .clone();
        for put in &puts {
            assert_eq!(
                put.headers.get(&IDEMPOTENCY_KEY_HEADER),
                Some(&first_key),
                "every retry of one logical save must reuse the same key"
            );
            assert_eq!(put.body, vec![1u8, 2, 3], "retries must be byte-identical");
            assert_eq!(
                put.headers
                    .get(IF_NONE_MATCH)
                    .map(reqwest::header::HeaderValue::as_bytes),
                Some(b"*".as_slice())
            );
        }
    }

    struct CommitThenTimeout {
        committed_key: StdMutex<Option<String>>,
    }

    impl Respond for CommitThenTimeout {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let key = request
                .headers
                .get(&IDEMPOTENCY_KEY_HEADER)
                .and_then(|value| value.to_str().ok())
                .expect("idempotency key must be present")
                .to_string();
            let mut committed_key = self.committed_key.lock().expect("commit lock");
            if committed_key.as_ref() == Some(&key) {
                return ok_with_etag("\"v1\"");
            }
            assert!(
                committed_key.is_none(),
                "a new key must not overwrite the unresolved write"
            );
            *committed_key = Some(key);
            ok_with_etag("\"v1\"").set_delay(Duration::from_millis(200))
        }
    }

    #[tokio::test]
    async fn given_committed_save_with_lost_response_when_resolved_should_reuse_pending_key() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(CommitThenTimeout {
                committed_key: StdMutex::new(None),
            })
            .mount(&server)
            .await;

        let mut config = test_config(&format!("{}?token={STATE_URL_QUERY_SECRET}", server.uri()));
        config.timeout = IggyDuration::new(Duration::from_millis(50));
        config.retry.enabled = false;
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        let result = storage.save(ConnectorState(vec![1, 2, 3])).await;
        assert!(
            matches!(result, Err(Error::TransientState(_))),
            "{result:?}"
        );
        let error_log = format!("{result:?}");
        assert!(!error_log.contains(STATE_URL_QUERY_SECRET), "{error_log}");
        storage
            .resolve_pending()
            .await
            .expect("pending resolution should replay the committed outcome");

        let puts = requests_of(&server, Method::PUT).await;
        assert_eq!(puts.len(), 2);
        assert_eq!(
            puts[0].headers.get(&IDEMPOTENCY_KEY_HEADER),
            puts[1].headers.get(&IDEMPOTENCY_KEY_HEADER),
            "the unresolved logical save must retain its idempotency key across calls"
        );
    }

    #[tokio::test]
    async fn given_two_logical_saves_should_mint_fresh_idempotency_keys() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\""))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        storage.save(ConnectorState(vec![1])).await.unwrap();
        storage.save(ConnectorState(vec![2])).await.unwrap();

        let puts = requests_of(&server, Method::PUT).await;
        assert_eq!(puts.len(), 2);
        assert_ne!(
            puts[0].headers.get(&IDEMPOTENCY_KEY_HEADER),
            puts[1].headers.get(&IDEMPOTENCY_KEY_HEADER),
            "a new state value must get a new idempotency key"
        );
    }

    #[tokio::test]
    async fn given_persistent_save_errors_should_be_transient_and_not_latch() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        assert!(matches!(
            storage.save(ConnectorState(vec![1])).await,
            Err(Error::TransientState(_))
        ));
        let puts_after_first = requests_of(&server, Method::PUT).await.len();
        assert!(
            matches!(
                storage.save(ConnectorState(vec![1])).await,
                Err(Error::TransientState(_))
            ),
            "retrying the same unresolved state must not latch"
        );
        assert!(
            requests_of(&server, Method::PUT).await.len() > puts_after_first,
            "the next save must reach the network after a transient failure"
        );
    }

    #[tokio::test]
    async fn given_unloaded_provider_when_saved_should_load_before_writing() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .and(header(IF_NONE_MATCH.as_str(), "*"))
            .respond_with(ok_with_etag("\"v1\""))
            .mount(&server)
            .await;

        storage(&server)
            .save(ConnectorState(vec![1]))
            .await
            .expect("save before load should resolve the version first");

        let all = server.received_requests().await.unwrap();
        assert_eq!(
            all[0].method,
            Method::GET,
            "version must be resolved before writing"
        );
        assert_eq!(all[1].method, Method::PUT);
    }

    #[tokio::test]
    async fn given_request_timeout_then_success_when_saved_should_retry_with_the_same_key() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(408))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(VersionedPut(Arc::new(AtomicU64::new(0))))
            .mount(&server)
            .await;

        let storage = storage(&server);
        storage.load().await.unwrap();
        storage
            .save(ConnectorState(vec![1]))
            .await
            .expect("a 408 means the request can be sent again");
        storage
            .save(ConnectorState(vec![2]))
            .await
            .expect("the store must accept further saves");

        let puts = requests_of(&server, Method::PUT).await;
        assert_eq!(puts.len(), 3);
        assert_eq!(
            puts[0].headers.get(&IDEMPOTENCY_KEY_HEADER),
            puts[1].headers.get(&IDEMPOTENCY_KEY_HEADER)
        );
        assert_eq!(puts[0].body, puts[1].body);
        assert!(!storage.is_latched());
    }

    #[tokio::test]
    async fn given_request_timeout_then_success_when_loaded_should_retry() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(408))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\"").set_body_bytes(vec![9]))
            .mount(&server)
            .await;

        let loaded = storage(&server).load().await.unwrap().unwrap();
        assert_eq!(loaded.0, vec![9]);
    }

    #[tokio::test]
    async fn given_unloaded_provider_when_its_load_fails_for_good_should_latch() {
        for load_response in [
            ResponseTemplate::new(401),
            ResponseTemplate::new(403),
            ResponseTemplate::new(200),
            ResponseTemplate::new(200).insert_header(ETAG, "W/\"v1\""),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(RESOURCE_PATH))
                .respond_with(load_response)
                .mount(&server)
                .await;
            let storage = storage(&server);

            let first = storage.save(ConnectorState(vec![1])).await;
            let second = storage.save(ConnectorState(vec![1])).await;

            assert!(matches!(first, Err(Error::PermanentState(_))), "{first:?}");
            assert!(storage.is_latched());
            assert!(matches!(second, Err(Error::StateLatched)), "{second:?}");
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn given_a_repeat_while_the_first_try_still_runs_when_saved_should_not_latch() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.commit_next_write_after(Duration::from_millis(600));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(150));
        let storage = storage_for(&config);
        storage.load().await.unwrap();

        let saved = storage.save(ConnectorState(vec![1])).await;

        assert!(
            matches!(saved, Ok(()) | Err(Error::TransientState(_))),
            "a 409 for a repeat of a save that may still run is no conflict, got {saved:?}"
        );
        assert!(!storage.is_latched());
        tokio::time::sleep(Duration::from_millis(700)).await;
        storage
            .resolve_pending()
            .await
            .expect("the repeat after the first try ended should replay its outcome");
        storage
            .save(ConnectorState(vec![2]))
            .await
            .expect("the store must accept the next save");
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_a_save_slower_than_timeout_when_saved_should_wait_and_commit_without_rejecting()
    {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        // Mirror a 7 s save with a 5 s timeout: the first try times out while the server still
        // runs it, and repeats answer 409 until it commits.
        store.commit_next_write_after(Duration::from_millis(140));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        config.retry.max_attempts = 4;
        config.retry.initial_backoff = IggyDuration::new(Duration::from_millis(10));
        config.retry.max_backoff = IggyDuration::new(Duration::from_millis(30));
        let storage = storage_for(&config);
        storage.load().await.unwrap();

        storage.save(ConnectorState(vec![1])).await.expect(
            "the save should wait for the running try within its budget instead of rejecting",
        );
        assert!(!storage.is_latched());
        assert_eq!(store.body(), vec![1]);
        storage
            .save(ConnectorState(vec![2]))
            .await
            .expect("the next save must advance from the settled ETag");
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_unchanged_bytes_while_first_try_still_runs_when_saved_should_not_drop_save_or_latch()
     {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![1]);
        store.commit_next_write_after(Duration::from_millis(500));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(80));
        let storage = storage_for(&config);
        storage.load().await.unwrap();

        // Saving identical bytes while the first try still runs at the expected version must not
        // mistake the pre-commit body for a completed write.
        let saved = storage.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(saved, Err(Error::TransientState(_))),
            "unchanged bytes at the expected version must stay pending, got {saved:?}"
        );
        assert!(!storage.is_latched());

        tokio::time::sleep(Duration::from_millis(600)).await;
        storage
            .resolve_pending()
            .await
            .expect("once the first try commits, resolve_pending should capture its ETag");
        storage
            .save(ConnectorState(vec![2]))
            .await
            .expect("the next save must use the post-commit ETag without latching");
        assert!(!storage.is_latched());
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_a_server_stuck_on_409_for_one_key_when_saved_should_recover_with_a_new_key() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        store.stick_first_key_on_409();
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(80));
        config.retry.initial_backoff = IggyDuration::new(Duration::from_millis(5));
        config.retry.max_backoff = IggyDuration::new(Duration::from_millis(15));
        let storage = storage_for(&config);
        storage.load().await.unwrap();

        storage.save(ConnectorState(vec![1])).await.expect(
            "repeating under a new key after a bounded wait should recover from a stuck 409",
        );

        let keys: HashSet<String> = requests_of(&server, Method::PUT)
            .await
            .into_iter()
            .map(|request| {
                request
                    .headers
                    .get(&IDEMPOTENCY_KEY_HEADER)
                    .and_then(|value| value.to_str().ok())
                    .expect("idempotency key header")
                    .to_owned()
            })
            .collect();
        assert_eq!(
            keys.len(),
            2,
            "the save must rotate to a fresh key once the bounded wait expires"
        );
        assert!(!storage.is_latched());
        assert_eq!(store.body(), vec![1]);
        storage
            .save(ConnectorState(vec![2]))
            .await
            .expect("further saves must continue cleanly");
        assert_eq!(store.body(), vec![2]);
    }

    /// Answers the first save with 503 and every later one with a 409 that asks for a second
    /// before the next try, until `accept` is set. Records when each save arrived.
    struct ThrottledSaves {
        arrivals: StdMutex<Vec<Instant>>,
        accept: AtomicBool,
    }

    impl ThrottledSaves {
        fn reply(&self) -> ResponseTemplate {
            let mut arrivals = self.arrivals.lock().expect("arrivals lock");
            arrivals.push(Instant::now());
            if arrivals.len() == 1 {
                return ResponseTemplate::new(503);
            }
            if self.accept.load(Ordering::SeqCst) {
                return ok_with_etag("\"v2\"");
            }
            ResponseTemplate::new(409).insert_header(RETRY_AFTER, "1")
        }
    }

    #[tokio::test]
    async fn given_a_409_with_retry_after_longer_than_the_wait_budget_should_not_repeat_the_save_earlier()
     {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ok_with_etag("\"v1\"").set_body_bytes(vec![0]))
            .mount(&server)
            .await;
        let saves = Arc::new(ThrottledSaves {
            arrivals: StdMutex::new(Vec::new()),
            accept: AtomicBool::new(false),
        });
        let responder = Arc::clone(&saves);
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(move |_: &Request| responder.reply())
            .mount(&server)
            .await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(150));
        config.retry.enabled = false;
        config.retry.max_backoff = IggyDuration::new(Duration::from_millis(400));
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        let unanswered = storage.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(unanswered, Err(Error::TransientState(_))),
            "{unanswered:?}"
        );

        let throttled = storage.resolve_pending().await;
        assert!(
            matches!(throttled, Err(Error::TransientState(_))),
            "{throttled:?}"
        );
        saves.accept.store(true, Ordering::SeqCst);
        storage
            .resolve_pending()
            .await
            .expect("the save goes through once the server accepts it");

        let arrivals = saves.arrivals.lock().expect("arrivals lock").clone();
        assert_eq!(
            arrivals.len(),
            5,
            "the first try, two repeats under the same key, one under a new key and one in the next call"
        );
        for (index, pair) in arrivals.windows(2).enumerate().skip(1) {
            let gap = pair[1].duration_since(pair[0]);
            assert!(
                gap >= Duration::from_millis(400),
                "try {} went out {gap:?} after a 409 that asked for the capped 400 ms",
                index + 2
            );
        }
    }

    #[tokio::test]
    async fn given_a_save_that_still_runs_when_repeated_again_should_not_latch() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        store.commit_next_write_after(Duration::from_millis(1_000));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(80));
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        let unanswered = storage.save(ConnectorState(vec![1])).await;
        assert!(unanswered.is_err(), "the first save gets no answer in time");

        let repeated = storage.resolve_pending().await;

        assert!(
            matches!(repeated, Err(Error::TransientState(_))),
            "the save may still run, got {repeated:?}"
        );
        assert!(!storage.is_latched());
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        storage
            .resolve_pending()
            .await
            .expect("the repeat after the first try ended should replay its outcome");
    }

    #[tokio::test]
    async fn given_an_unsettled_inherited_save_when_restarted_source_loads_should_return_transient_error()
     {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        store.commit_next_write_after(Duration::from_millis(900));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(80));
        let factory = HttpStateFactory::new(&config).expect("test factory should build");
        let stopped = factory.storage_for("test").expect("storage should build");
        stopped.load().await.unwrap();
        let unanswered = stopped.save(ConnectorState(vec![1])).await;
        assert!(unanswered.is_err(), "the first save gets no answer in time");
        drop(stopped);

        let restarted = factory.storage_for("test").expect("storage should build");
        let early_load = restarted.load().await;
        assert!(
            matches!(early_load, Err(Error::TransientState(_))),
            "load must fail transiently instead of returning stale state while the inherited save runs, got {early_load:?}"
        );
        drop(restarted);

        tokio::time::sleep(Duration::from_millis(900)).await;
        let recovered = factory.storage_for("test").expect("storage should build");
        let loaded = recovered
            .load()
            .await
            .expect("load should succeed once the inherited save settles");
        assert_eq!(
            loaded.map(|state| state.0),
            Some(vec![1]),
            "the restarted source must observe the settled state rather than the stale one"
        );
        let saved = recovered.save(ConnectorState(vec![2])).await;
        assert!(
            saved.is_ok(),
            "the earlier instance wrote the state, not another writer, got {saved:?}"
        );
        assert!(!recovered.is_latched());
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_a_409_for_an_inherited_save_when_the_stored_state_cannot_be_read_should_keep_it_pending()
     {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        store.commit_next_write_after(Duration::from_millis(900));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(80));
        config.retry.enabled = false;
        let factory = HttpStateFactory::new(&config).expect("test factory should build");
        let stopped = factory.storage_for("test").expect("storage should build");
        stopped.load().await.unwrap();
        let unanswered = stopped.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(unanswered, Err(Error::TransientState(_))),
            "{unanswered:?}"
        );
        drop(stopped);
        store.refuse_next_reads(1);

        let unreadable = factory.storage_for("test").expect("storage should build");
        let failed = unreadable.load().await;
        assert!(
            matches!(failed, Err(Error::PermanentState(_))),
            "a failed read must fail the load instead of dropping the inherited save, got {failed:?}"
        );
        drop(unreadable);

        let restarted = factory.storage_for("test").expect("storage should build");
        let early = restarted.load().await;
        assert!(
            matches!(early, Err(Error::TransientState(_))),
            "the inherited save may still run, so the stale state must not load, got {early:?}"
        );
        drop(restarted);

        tokio::time::sleep(Duration::from_millis(900)).await;
        let recovered = factory.storage_for("test").expect("storage should build");
        let loaded = recovered
            .load()
            .await
            .expect("load should succeed once the inherited save settles");
        assert_eq!(loaded.map(|state| state.0), Some(vec![1]));
    }

    #[tokio::test]
    async fn given_an_inherited_save_when_the_store_refuses_writes_should_fail_each_load_until_it_settles()
     {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        config.retry.enabled = false;
        let factory = HttpStateFactory::new(&config).expect("test factory should build");
        let stopped = factory.storage_for("test").expect("storage should build");
        stopped.load().await.unwrap();
        store.lose_next_reply();
        let unanswered = stopped.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(unanswered, Err(Error::TransientState(_))),
            "{unanswered:?}"
        );
        store.forbid_writes(true);
        let refused_before_stop = stopped.resolve_pending().await;
        assert!(
            matches!(refused_before_stop, Err(Error::PermanentState(_))),
            "{refused_before_stop:?}"
        );
        assert!(stopped.is_latched());
        drop(stopped);

        for _ in 0..2 {
            let restarted = factory.storage_for("test").expect("storage should build");
            let refused = restarted.load().await;
            assert!(
                matches!(refused, Err(Error::PermanentState(_))),
                "a store that refuses the inherited save must fail the load, got {refused:?}"
            );
            assert!(!restarted.is_latched());
        }
        store.forbid_writes(false);

        let recovered = factory.storage_for("test").expect("storage should build");
        let loaded = recovered
            .load()
            .await
            .expect("the inherited save settles once the store accepts writes");
        assert_eq!(loaded.map(|state| state.0), Some(vec![1]));
        recovered
            .save(ConnectorState(vec![2]))
            .await
            .expect("the next save follows the settled one");
        assert_eq!(store.body(), vec![2]);
    }

    type CapturedEvents = Arc<StdMutex<Vec<(Level, String)>>>;

    fn capture_events() -> (DefaultGuard, CapturedEvents) {
        let captured: CapturedEvents = Arc::new(StdMutex::new(Vec::new()));
        let layer = CaptureEvents {
            captured: Arc::clone(&captured),
        }
        .with_filter(LevelFilter::WARN);
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        (guard, captured)
    }

    struct CaptureEvents {
        captured: CapturedEvents,
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureEvents {
        fn on_event(&self, event: &tracing::Event<'_>, _context: LayerContext<'_, S>) {
            let mut recorded = Recorded(String::new());
            event.record(&mut recorded);
            self.captured
                .lock()
                .expect("capture lock")
                .push((*event.metadata().level(), recorded.0));
        }
    }

    struct Recorded(String);

    impl Visit for Recorded {
        fn record_debug(&mut self, _field: &Field, value: &dyn fmt::Debug) {
            write!(self.0, "{value:?} ").expect("writing to String cannot fail");
        }
    }

    #[tokio::test]
    async fn given_an_inherited_save_refused_by_a_conflict_when_restarted_source_loads_should_not_log_latch_error()
     {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        config.retry.enabled = false;
        let factory = HttpStateFactory::new(&config).expect("test factory should build");
        let stopped = factory.storage_for("test").expect("storage should build");
        stopped.load().await.unwrap();
        store.refuse_next_writes(1);
        let unanswered = stopped.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(unanswered, Err(Error::TransientState(_))),
            "{unanswered:?}"
        );
        drop(stopped);
        store.seed(vec![9]);

        let (_capture, captured) = capture_events();
        let restarted = factory.storage_for("test").expect("storage should build");
        let loaded = restarted.load().await.expect(
            "a conflicting inherited save should be dropped so the restart loads the stored state",
        );
        assert_eq!(loaded.map(|state| state.0), Some(vec![9]));
        assert!(!restarted.is_latched());
        {
            let events = captured.lock().expect("capture lock");
            assert!(
                events.iter().any(|(level, message)| {
                    *level == Level::WARN
                        && message
                            .contains("was refused, so this instance starts from the stored state")
                }),
                "expected conflict recovery warning during load, got {events:?}"
            );
            assert!(
                !events.iter().any(|(level, message)| {
                    *level == Level::ERROR && message.contains("fail fast until restart")
                }),
                "settling a conflicting inherited save must not log a latch error, got {events:?}"
            );
        }

        // `resolve_pending` must still latch and log the error on a conflict.
        store.lose_next_reply();
        let pending_save = restarted.save(ConnectorState(vec![2])).await;
        assert!(
            matches!(pending_save, Err(Error::TransientState(_))),
            "{pending_save:?}"
        );
        store.forget_keys();
        store.seed(vec![10]);
        captured.lock().expect("capture lock").clear();
        let resolved = restarted.resolve_pending().await;
        assert!(
            matches!(resolved, Err(Error::PermanentState(_))),
            "{resolved:?}"
        );
        assert!(restarted.is_latched());
        {
            let events = captured.lock().expect("capture lock");
            assert!(
                events.iter().any(|(level, message)| {
                    *level == Level::ERROR && message.contains("fail fast until restart")
                }),
                "resolve_pending conflict must log the latch error, got {events:?}"
            );
        }
        drop(restarted);

        // `save` must still latch and log the error on a conflict.
        let fresh = factory.storage_for("test").expect("storage should build");
        let reloaded = fresh.load().await.expect("fresh load should succeed");
        assert_eq!(reloaded.map(|state| state.0), Some(vec![10]));
        store.seed(vec![11]);
        captured.lock().expect("capture lock").clear();
        let conflicted = fresh.save(ConnectorState(vec![3])).await;
        assert!(
            matches!(conflicted, Err(Error::PermanentState(_))),
            "{conflicted:?}"
        );
        assert!(fresh.is_latched());
        {
            let events = captured.lock().expect("capture lock");
            assert!(
                events.iter().any(|(level, message)| {
                    *level == Level::ERROR && message.contains("fail fast until restart")
                }),
                "save conflict must log the latch error, got {events:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_a_save_that_committed_before_a_restart_when_loaded_should_return_its_state() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        store.commit_next_write_after(Duration::from_millis(500));
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(80));
        let factory = HttpStateFactory::new(&config).expect("test factory should build");
        let stopped = factory.storage_for("test").expect("storage should build");
        stopped.load().await.unwrap();
        let unanswered = stopped.save(ConnectorState(vec![1])).await;
        assert!(unanswered.is_err(), "the first save gets no answer in time");
        drop(stopped);
        tokio::time::sleep(Duration::from_millis(600)).await;

        let restarted = factory.storage_for("test").expect("storage should build");
        let loaded = restarted.load().await.expect("the state should load");

        assert_eq!(loaded.map(|state| state.0), Some(vec![1]));
        restarted
            .save(ConnectorState(vec![2]))
            .await
            .expect("the next save should follow the stored one");
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_a_lost_reply_when_the_server_forgot_the_key_should_recognize_its_own_write() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        store.lose_next_reply();
        store.refuse_next_writes(2);

        let saved = storage.save(ConnectorState(vec![1])).await;
        assert!(matches!(saved, Err(Error::TransientState(_))), "{saved:?}");
        store.forget_keys();

        storage
            .resolve_pending()
            .await
            .expect("the stored bytes are those of the pending save");
        storage
            .save(ConnectorState(vec![2]))
            .await
            .expect("the store must accept the next save");
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_a_lost_reply_when_another_writer_saved_since_should_latch() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        store.lose_next_reply();
        store.refuse_next_writes(2);

        let saved = storage.save(ConnectorState(vec![1])).await;
        assert!(matches!(saved, Err(Error::TransientState(_))), "{saved:?}");
        store.forget_keys();
        store.seed(vec![9]);

        let resolved = storage.resolve_pending().await;
        assert!(
            matches!(resolved, Err(Error::PermanentState(_))),
            "{resolved:?}"
        );
        assert!(storage.is_latched());
    }

    #[tokio::test]
    async fn given_a_refused_connection_when_a_412_answers_the_next_try_with_the_same_bytes_should_latch()
     {
        // Bound but not listening, the port refuses connections without another test taking it.
        let socket = TcpSocket::new_v4().expect("state server socket");
        socket
            .bind("127.0.0.1:0".parse().expect("loopback address"))
            .expect("bind state server");
        let address = socket.local_addr().expect("state server address");
        let mut config = test_config(&format!("http://{address}"));
        config.retry.enabled = false;
        let storage = storage_for(&config);
        let StateStorage::Http(provider) = &storage else {
            panic!("http factory must build http storage");
        };
        provider.tracker.lock().await.version = TrackedVersion::Etag(etag_of(1));
        let refused = storage.save(ConnectorState(vec![1])).await;
        assert!(
            matches!(refused, Err(Error::TransientState(_))),
            "{refused:?}"
        );

        let listener = socket
            .listen(16)
            .and_then(TcpListener::into_std)
            .expect("listen on the state server port");
        let server = MockServer::builder().listener(listener).start().await;
        let store = Arc::new(ScriptedStore::default());
        store.seed(vec![0]);
        // Another writer stored the same bytes over the version that this writer loaded.
        store.seed(vec![1]);
        mount_scripted_store(&server, &store).await;

        let resolved = storage.resolve_pending().await;

        assert!(
            matches!(resolved, Err(Error::PermanentState(_))),
            "the refused connection sent nothing, so the 412 is another writer's, got {resolved:?}"
        );
        assert!(storage.is_latched());
    }

    #[tokio::test]
    async fn given_a_resolved_save_when_the_same_state_is_saved_again_should_write_it_once() {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        config.retry.enabled = false;
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        store.lose_next_reply();
        let saved = storage.save(ConnectorState(vec![1])).await;
        assert!(matches!(saved, Err(Error::TransientState(_))), "{saved:?}");

        // The order of the forwarding loop: resolve before the send, save after it.
        storage.resolve_pending().await.unwrap();
        storage.save(ConnectorState(vec![1])).await.unwrap();

        let puts = requests_of(&server, Method::PUT).await;
        assert_eq!(puts.len(), 2, "one logical save, sent and then repeated");
        assert_eq!(
            puts[0].headers.get(&IDEMPOTENCY_KEY_HEADER),
            puts[1].headers.get(&IDEMPOTENCY_KEY_HEADER)
        );
        storage.save(ConnectorState(vec![2])).await.unwrap();
        assert_eq!(store.body(), vec![2]);
    }

    #[tokio::test]
    async fn given_a_resolved_save_when_a_later_batch_saves_the_same_bytes_should_write_them_again()
    {
        let server = MockServer::start().await;
        let store = Arc::new(ScriptedStore::default());
        mount_scripted_store(&server, &store).await;
        let mut config = test_config(&server.uri());
        config.timeout = IggyDuration::new(Duration::from_millis(100));
        config.retry.enabled = false;
        let storage = storage_for(&config);
        storage.load().await.unwrap();
        store.lose_next_reply();
        let saved = storage.save(ConnectorState(vec![1])).await;
        assert!(matches!(saved, Err(Error::TransientState(_))), "{saved:?}");
        // The batch that resolves the save carries no state, so no save follows it.
        storage.resolve_pending().await.unwrap();
        store.seed(vec![7]);

        storage.resolve_pending().await.unwrap();
        let later = storage.save(ConnectorState(vec![1])).await;

        assert!(
            matches!(later, Err(Error::PermanentState(_))),
            "a later batch must not reuse the resolved save after another writer replaced it, got {later:?}"
        );
        assert!(storage.is_latched());
        assert_eq!(store.body(), vec![7]);
    }

    /// A state server that keeps one resource, enforces the conditional writes and the
    /// idempotency keys, and can delay a commit, lose a reply, refuse writes with 503 or 403,
    /// refuse reads with 403 or forget the keys it saw.
    #[derive(Default)]
    struct ScriptedStore(StdMutex<ScriptedState>);

    #[derive(Default)]
    struct ScriptedState {
        version: u64,
        body: Vec<u8>,
        keys: HashMap<String, (Vec<u8>, u64)>,
        running: Option<RunningWrite>,
        commit_delay: Option<Duration>,
        lose_next_reply: bool,
        refused_writes: u32,
        forbidden_writes: bool,
        refused_reads: u32,
        stick_next_key: bool,
        stuck_409_keys: HashSet<String>,
    }

    struct RunningWrite {
        key: String,
        body: Vec<u8>,
        commits_at: Instant,
    }

    impl ScriptedState {
        fn commit(&mut self, key: String, body: Vec<u8>) -> u64 {
            self.version += 1;
            self.body.clone_from(&body);
            self.keys.insert(key, (body, self.version));
            self.version
        }

        fn finish_running_write(&mut self) {
            if self
                .running
                .as_ref()
                .is_some_and(|running| Instant::now() >= running.commits_at)
                && let Some(running) = self.running.take()
            {
                self.commit(running.key, running.body);
            }
        }
    }

    impl ScriptedStore {
        fn lock(&self) -> std::sync::MutexGuard<'_, ScriptedState> {
            self.0.lock().expect("scripted store lock")
        }

        fn seed(&self, body: Vec<u8>) {
            let mut state = self.lock();
            state.version += 1;
            state.body = body;
        }

        fn body(&self) -> Vec<u8> {
            let mut state = self.lock();
            state.finish_running_write();
            state.body.clone()
        }

        fn commit_next_write_after(&self, delay: Duration) {
            self.lock().commit_delay = Some(delay);
        }

        fn lose_next_reply(&self) {
            self.lock().lose_next_reply = true;
        }

        fn refuse_next_writes(&self, count: u32) {
            self.lock().refused_writes = count;
        }

        fn forget_keys(&self) {
            self.lock().keys.clear();
        }

        fn forbid_writes(&self, forbidden: bool) {
            self.lock().forbidden_writes = forbidden;
        }

        fn refuse_next_reads(&self, count: u32) {
            self.lock().refused_reads = count;
        }

        fn stick_first_key_on_409(&self) {
            self.lock().stick_next_key = true;
        }
    }

    fn etag_of(version: u64) -> String {
        format!("\"v{version}\"")
    }

    impl ScriptedStore {
        fn reply(&self, request: &Request) -> ResponseTemplate {
            let mut state = self.lock();
            state.finish_running_write();
            if request.method == Method::GET {
                if state.refused_reads > 0 {
                    state.refused_reads -= 1;
                    return ResponseTemplate::new(403);
                }
                if state.version == 0 {
                    return ResponseTemplate::new(404);
                }
                return ok_with_etag(&etag_of(state.version)).set_body_bytes(state.body.clone());
            }
            if state.refused_writes > 0 {
                state.refused_writes -= 1;
                return ResponseTemplate::new(503);
            }
            if state.forbidden_writes {
                return ResponseTemplate::new(403);
            }
            let key = request
                .headers
                .get(&IDEMPOTENCY_KEY_HEADER)
                .and_then(|value| value.to_str().ok())
                .expect("idempotency key must be present")
                .to_owned();
            if state.stuck_409_keys.contains(&key) {
                return ResponseTemplate::new(409);
            }
            if std::mem::take(&mut state.stick_next_key) {
                state.stuck_409_keys.insert(key);
                return ResponseTemplate::new(503);
            }
            if let Some(running) = &state.running {
                if running.key == key {
                    return ResponseTemplate::new(409);
                }
                let wait = running.commits_at.saturating_duration_since(Instant::now());
                return ResponseTemplate::new(412).set_delay(wait);
            }
            if let Some((body, version)) = state.keys.get(&key) {
                if *body != request.body {
                    return ResponseTemplate::new(409);
                }
                return ok_with_etag(&etag_of(*version));
            }
            let condition_holds = if state.version == 0 {
                request
                    .headers
                    .get(IF_NONE_MATCH)
                    .is_some_and(|value| value.as_bytes() == b"*")
            } else {
                request
                    .headers
                    .get(IF_MATCH)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value == etag_of(state.version))
            };
            if !condition_holds {
                return ResponseTemplate::new(412);
            }
            if let Some(delay) = state.commit_delay.take() {
                let version = state.version + 1;
                state.running = Some(RunningWrite {
                    key,
                    body: request.body.clone(),
                    commits_at: Instant::now() + delay,
                });
                return ok_with_etag(&etag_of(version)).set_delay(delay);
            }
            let version = state.commit(key, request.body.clone());
            let reply = ok_with_etag(&etag_of(version));
            if std::mem::take(&mut state.lose_next_reply) {
                return reply.set_delay(Duration::from_secs(1));
            }
            reply
        }
    }

    async fn mount_scripted_store(server: &MockServer, store: &Arc<ScriptedStore>) {
        Mock::given(path(RESOURCE_PATH))
            .respond_with(ScriptedResponder(Arc::clone(store)))
            .mount(server)
            .await;
    }

    struct ScriptedResponder(Arc<ScriptedStore>);

    impl Respond for ScriptedResponder {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            self.0.reply(request)
        }
    }

    /// Conditional PUT responder: enforces `If-None-Match: *` before the first
    /// write and `If-Match: "v{n}"` afterwards, answering 412 on any mismatch.
    struct VersionedPut(Arc<AtomicU64>);

    impl Respond for VersionedPut {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let current = self.0.load(Ordering::SeqCst);
            let matches = if current == 0 {
                request
                    .headers
                    .get(IF_NONE_MATCH)
                    .is_some_and(|value| value.as_bytes() == b"*")
            } else {
                request
                    .headers
                    .get(IF_MATCH)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value == format!("\"v{current}\""))
            };
            if !matches {
                return ResponseTemplate::new(412);
            }
            let next = current + 1;
            self.0.store(next, Ordering::SeqCst);
            ResponseTemplate::new(200).insert_header(ETAG, format!("\"v{next}\"").as_str())
        }
    }

    #[tokio::test]
    async fn given_concurrent_saves_when_completed_should_serialize_and_chain_etags() {
        let server = MockServer::start().await;
        let version = Arc::new(AtomicU64::new(0));
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path(RESOURCE_PATH))
            .respond_with(VersionedPut(version.clone()))
            .mount(&server)
            .await;

        let storage = Arc::new(storage(&server));
        storage.load().await.unwrap();
        let mut handles = Vec::new();
        for value in 0u8..8 {
            let storage = storage.clone();
            handles.push(tokio::spawn(async move {
                storage.save(ConnectorState(vec![value])).await
            }));
        }
        for handle in handles {
            handle
                .await
                .unwrap()
                .expect("serialized saves must all commit against the fresh ETag");
        }
        assert_eq!(version.load(Ordering::SeqCst), 8);
    }

    #[tokio::test]
    async fn given_configured_headers_when_requesting_should_attach_them() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(RESOURCE_PATH))
            .and(header("authorization", "Bearer secret-token"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let mut config = test_config(&server.uri());
        config.request_headers.insert(
            "authorization".to_string(),
            SecretString::from("Bearer secret-token"),
        );
        assert!(
            storage_for(&config).load().await.unwrap().is_none(),
            "the mock only matches when the configured header is attached"
        );
    }

    #[tokio::test]
    async fn given_post_load_method_when_loaded_should_use_post() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(RESOURCE_PATH))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let mut config = test_config(&server.uri());
        config.load_method = HttpStateMethod::Post;
        assert!(storage_for(&config).load().await.unwrap().is_none());
        assert_eq!(requests_of(&server, Method::POST).await.len(), 1);
    }

    #[tokio::test]
    async fn given_configured_save_method_when_saved_should_use_it() {
        for (configured, expected) in [
            (HttpStateMethod::Put, Method::PUT),
            (HttpStateMethod::Post, Method::POST),
            (HttpStateMethod::Patch, Method::PATCH),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(RESOURCE_PATH))
                .respond_with(ResponseTemplate::new(404))
                .mount(&server)
                .await;
            Mock::given(method(expected.clone()))
                .and(path(RESOURCE_PATH))
                .and(header(IF_NONE_MATCH.as_str(), "*"))
                .respond_with(ok_with_etag("\"v1\""))
                .mount(&server)
                .await;

            let mut config = test_config(&server.uri());
            config.save_method = configured;
            let storage = storage_for(&config);
            storage.load().await.unwrap();
            storage.save(ConnectorState(vec![1])).await.unwrap();
            assert_eq!(requests_of(&server, expected).await.len(), 1);
        }
    }

    #[tokio::test]
    async fn given_query_string_in_base_url_when_requesting_should_preserve_it() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/state/source_test"))
            .and(query_param("tenant", "acme"))
            .and(query_param("region", "eu"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let config = test_config(&format!("{}/state?tenant=acme&region=eu", server.uri()));
        assert!(storage_for(&config).load().await.unwrap().is_none());
    }

    #[test]
    fn given_secret_headers_when_formatted_should_not_leak_values() {
        let mut config = test_config("http://localhost:1/state?token=query-secret");
        config.request_headers.insert(
            "authorization".to_string(),
            SecretString::from("Bearer secret-token"),
        );
        let debug_output = format!("{config:?}");
        let display_output = format!("{config}");
        assert!(!debug_output.contains("secret-token"), "{debug_output}");
        assert!(!display_output.contains("secret-token"), "{display_output}");
        assert!(!debug_output.contains("query-secret"), "{debug_output}");
        assert!(!display_output.contains("query-secret"), "{display_output}");
        assert!(
            display_output.contains("authorization"),
            "header names stay visible for operators: {display_output}"
        );

        let factory = HttpStateFactory::new(&config).expect("factory should build");
        let factory_debug = format!("{factory:?}");
        let storage_debug = format!("{:?}", factory.storage_for("test").unwrap());
        assert!(!factory_debug.contains("query-secret"), "{factory_debug}");
        assert!(!storage_debug.contains("query-secret"), "{storage_debug}");
    }

    #[test]
    fn given_empty_url_when_factory_built_should_fail() {
        let result = HttpStateFactory::new(&test_config(" "));
        assert!(
            matches!(result, Err(RuntimeError::InvalidConfiguration(ref message)) if message.contains("state.http.url")),
            "expected InvalidConfiguration about state.http.url"
        );
    }

    #[test]
    fn given_non_http_scheme_when_factory_built_should_fail() {
        assert!(HttpStateFactory::new(&test_config("ftp://example.com/state")).is_err());
        assert!(HttpStateFactory::new(&test_config("not a url")).is_err());
    }

    #[test]
    fn given_userinfo_or_fragment_in_url_when_factory_built_should_fail() {
        assert!(
            HttpStateFactory::new(&test_config("https://user:secret@example.com/state")).is_err()
        );
        assert!(HttpStateFactory::new(&test_config("https://example.com/state#fragment")).is_err());
    }

    #[test]
    fn given_invalid_header_name_when_factory_built_should_fail() {
        let mut config = test_config("http://localhost:1/state");
        config
            .request_headers
            .insert("bad header".to_string(), SecretString::from("value"));
        assert!(HttpStateFactory::new(&config).is_err());
    }

    #[test]
    fn given_runtime_managed_header_when_factory_built_should_fail() {
        for name in [
            IF_MATCH.as_str(),
            IF_NONE_MATCH.as_str(),
            IDEMPOTENCY_KEY_HEADER.as_str(),
            CONTENT_TYPE.as_str(),
        ] {
            let mut config = test_config("http://localhost:1/state");
            config
                .request_headers
                .insert(name.to_string(), SecretString::from("value"));
            assert!(
                HttpStateFactory::new(&config).is_err(),
                "{name} is owned by the state protocol"
            );
        }
    }

    #[test]
    fn given_unsupported_method_for_operation_when_factory_built_should_fail() {
        let mut config = test_config("http://localhost:1/state");
        config.load_method = HttpStateMethod::Put;
        assert!(HttpStateFactory::new(&config).is_err());

        config.load_method = HttpStateMethod::Get;
        config.save_method = HttpStateMethod::Get;
        assert!(HttpStateFactory::new(&config).is_err());
    }

    #[test]
    fn given_connector_key_when_storage_built_should_percent_encode_the_segment() {
        let factory = HttpStateFactory::new(&test_config("http://localhost:1/state")).unwrap();
        let StateStorage::Http(provider) = factory.storage_for("a b/c").unwrap() else {
            panic!("http factory must build http storage");
        };
        assert_eq!(provider.resource_url.path(), "/state/source_a%20b%2Fc");
    }

    #[test]
    fn given_trailing_slash_base_url_when_storage_built_should_not_double_slash() {
        let factory = HttpStateFactory::new(&test_config("http://localhost:1/state/")).unwrap();
        let StateStorage::Http(provider) = factory.storage_for("test").unwrap() else {
            panic!("http factory must build http storage");
        };
        assert_eq!(provider.resource_url.path(), "/state/source_test");
    }

    #[test]
    fn given_backoff_policy_when_delays_computed_should_grow_and_cap() {
        let policy = RetryPolicy {
            enabled: true,
            max_attempts: 5,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(350),
            backoff_multiplier: 2,
        };
        assert_eq!(policy.delay_for(0, None), Duration::from_millis(100));
        assert_eq!(policy.delay_for(1, None), Duration::from_millis(200));
        assert_eq!(policy.delay_for(2, None), Duration::from_millis(350));
        assert_eq!(policy.delay_for(30, None), Duration::from_millis(350));
    }

    #[test]
    fn given_retry_after_when_delay_computed_should_honor_but_cap_it() {
        let policy = RetryPolicy {
            enabled: true,
            max_attempts: 5,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_secs(2),
            backoff_multiplier: 2,
        };
        assert_eq!(
            policy.delay_for(0, Some(Duration::from_secs(1))),
            Duration::from_secs(1)
        );
        assert_eq!(
            policy.delay_for(0, Some(Duration::from_secs(3600))),
            Duration::from_secs(2),
            "a hostile Retry-After must not stall the loop past max_backoff"
        );
    }
}
