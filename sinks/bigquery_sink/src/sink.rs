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

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use iggy_connector_sdk::retry::{
    RetryFailure, RetryPolicy, retry_async, retry_async_with_retry_after,
};
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata};
use tokio::time::{Instant, timeout};
use tracing::{debug, error, info, warn};

use crate::client::{AppendOutcome, BigQueryClient};
use crate::encode::{self, Chunk, RunContext};
use crate::error::{AppendError, TableError, WriteStreamError};
use crate::schema::{TableLayout, parse_table_schema};
use crate::{BigQuerySink, OpenState};

#[async_trait]
impl Sink for BigQuerySink {
    async fn open(&mut self) -> Result<(), Error> {
        info!(
            "Opening BigQuery sink connector ID: {} for table {} (mode: {:?})",
            self.id, self.target, self.settings.mode
        );
        self.try_open().await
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
        let Some(state) = &self.state else {
            return Err(Error::InitError("BigQuery sink is not open".into()));
        };
        let received = messages.len();
        debug!(
            "BigQuery sink ID: {} received {received} messages from {}/{} partition {} current_offset {}",
            self.id,
            topic_metadata.stream,
            topic_metadata.topic,
            messages_metadata.partition_id,
            messages_metadata.current_offset
        );

        let ctx = RunContext {
            layout: &state.layout,
            topic: topic_metadata,
            messages: &messages_metadata,
            max_request_bytes: self.settings.max_request_bytes,
            write_stream: state.client.write_stream_name(),
            missing_value: self.settings.missing_value.as_proto(),
        };
        let encoded = encode::encode(&ctx, messages).map_err(|e| {
            let _: u64 = self.counters
                .failed
                .fetch_add(received as u64, Ordering::Relaxed);
            error!(
                "BigQuery sink ID: {} cannot encode {received} messages from {}/{} partition {}: {e}",
                self.id, topic_metadata.stream, topic_metadata.topic, messages_metadata.partition_id
            );
            Error::Serialization(e.to_string())
        })?;

        for rejected in &encoded.rejected {
            warn!(
                "BigQuery sink ID: {} dropped message stream={} topic={} partition={} offset={}: {}",
                self.id,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                rejected.offset,
                rejected.reason
            );
        }
        let _: u64 = self
            .counters
            .rejected
            .fetch_add(encoded.rejected.len() as u64, Ordering::Relaxed);
        if encoded.chunks.is_empty() {
            return Err(Error::InvalidRecordValue(format!(
                "all {received} messages were rejected before AppendRows"
            )));
        }

        let mut written = 0u64;
        let mut last_error = None;
        for chunk in &encoded.chunks {
            match self
                .write_chunk(&state.client, chunk, topic_metadata, &messages_metadata)
                .await
            {
                Ok(rows) => written += rows,
                Err(e) => last_error = Some(e),
            }
        }
        let _: u64 = self.counters.written.fetch_add(written, Ordering::Relaxed);

        if self.settings.verbose {
            info!(
                "BigQuery sink ID: {} wrote {written} of {received} messages from {}/{} partition {} to {}",
                self.id,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                self.target
            );
        } else {
            debug!(
                "BigQuery sink ID: {} wrote {written} of {received} messages from {}/{} partition {} to {}",
                self.id,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                self.target
            );
        }

        last_error.map_or(Ok(()), Err)
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.state = None;
        info!(
            "Closed BigQuery sink connector ID: {}, rows written: {}, rows rejected: {}, rows failed: {}, rows unconfirmed: {}",
            self.id,
            self.counters.written.load(Ordering::Relaxed),
            self.counters.rejected.load(Ordering::Relaxed),
            self.counters.failed.load(Ordering::Relaxed),
            self.counters.unconfirmed.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

impl BigQuerySink {
    async fn try_open(&mut self) -> Result<(), Error> {
        self.config.validate()?;
        let timeout_duration = self.settings.timeout;
        let last_failure = LastFailure::default();
        // A timeout past the clock's range means no deadline. Adding it unchecked
        // panics, and a panic in `open()` aborts the runtime.
        let deadline = Instant::now().checked_add(timeout_duration);
        timeout(
            timeout_duration,
            self.try_open_inner(deadline, &last_failure),
        )
        .await
        .map_err(|_| {
            let failure = last_failure
                .take()
                .map_or_default(|failure| format!(". Last failure: {failure}"));
            Error::InitError(format!(
                "opening BigQuery sink timed out after {timeout_duration:?}{failure}"
            ))
        })?
    }

    async fn try_open_inner(
        &mut self,
        deadline: Option<Instant>,
        last_failure: &LastFailure,
    ) -> Result<(), Error> {
        let mut client = BigQueryClient::connect(self.id, &self.config, &self.settings).await?;
        let policy = self.retry_policy();
        let startup_timeout = self.settings.timeout;

        let context = format!("BigQuery sink ID: {} tables.get", self.id);
        let max_attempts = policy.max_attempts.max(1);
        // A requested `Retry-After` delay that cannot end before the deadline would
        // turn the server's answer into a bare timeout, so stop with that answer
        // instead. The retry loop caps the delay at `max_delay`, hence the same cap
        // here.
        let can_wait = |error: &TableError| match (error.retry_after(), deadline) {
            (Some(requested), Some(deadline)) => {
                requested.min(policy.max_delay) < deadline.saturating_duration_since(Instant::now())
            }
            _ => true,
        };
        let body = retry_async_with_retry_after(
            policy,
            &context,
            |error: &TableError| error.is_retryable() && can_wait(error),
            TableError::retry_after,
            || async {
                if !begin_attempt(last_failure, deadline) {
                    // The startup deadline passed while a backoff sleep was
                    // overdue. Keep the recorded failure for the timeout error
                    // and do not start another request.
                    std::future::pending::<()>().await;
                }
                match client.fetch_table().await {
                    Ok(body) => Ok(body),
                    Err(error) => {
                        record_attempt_failure(last_failure, deadline, &error);
                        Err(error)
                    }
                }
            },
        )
        .await
        .map_err(|failure| {
            let refused_wait = failure.error.is_retryable() && !failure.exhausted;
            match failure.error.retry_after() {
                Some(requested) if refused_wait && failure.attempts < max_attempts => {
                    let error = &failure.error;
                    let cap = policy.max_delay;
                    let capped = if requested > cap {
                        format!(" (capped at {cap:?} by max_retry_delay)")
                    } else {
                        String::new()
                    };
                    let attempt = failure.attempts;
                    Error::InitError(format!(
                        "cannot read the table schema: {error}. The server asked to retry in {requested:?}{capped}, which does not fit before the startup timeout (timeout = {startup_timeout:?}), on attempt {attempt} of {max_attempts}"
                    ))
                }
                // After the last attempt nothing waits, so the spent budget is the
                // reason to report, not the delay that did not fit.
                Some(_) if refused_wait => {
                    let failure = RetryFailure {
                        exhausted: true,
                        ..failure
                    };
                    Error::InitError(format!("cannot read the table schema: {failure}"))
                }
                _ => Error::InitError(format!("cannot read the table schema: {failure}")),
            }
        })?;

        let columns = parse_table_schema(&body).map_err(|e| Error::InitError(e.to_string()))?;
        let layout = TableLayout::build(&columns, &self.settings)
            .map_err(|e| Error::InitError(e.to_string()))?;

        let stream_context = format!("BigQuery sink ID: {} write stream setup", self.id);
        let stream = retry_async(
            policy,
            &stream_context,
            WriteStreamError::is_retryable,
            || async {
                if !begin_attempt(last_failure, deadline) {
                    std::future::pending::<()>().await;
                }
                match client.resolve_write_stream().await {
                    Ok(stream) => Ok(stream),
                    Err(error) => {
                        if !matches!(&error, WriteStreamError::TimedOut(_)) {
                            record_attempt_failure(last_failure, deadline, &error);
                        }
                        Err(error)
                    }
                }
            },
        )
        .await
        .map_err(|failure| Error::InitError(format!("cannot open the write stream: {failure}")))?;
        client.set_write_stream(stream);

        info!(
            "Opened BigQuery sink connector ID: {} for table {}: {} payload column(s), {} metadata column(s)",
            self.id,
            self.target,
            layout.raw.as_ref().map_or(layout.columns.len(), |_| 1),
            layout.metadata.len()
        );
        self.state = Some(OpenState { client, layout });
        Ok(())
    }

    const fn retry_policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: self.settings.max_retries,
            base_delay: self.settings.retry_delay,
            max_delay: self.settings.max_retry_delay,
        }
    }

    /// Append one chunk. When `BigQuery` reports row errors, nothing was
    /// appended: drop the reported rows and append the rest once more.
    /// Returns the number of rows written.
    async fn write_chunk(
        &self,
        client: &BigQueryClient,
        chunk: &Chunk,
        topic: &TopicMetadata,
        messages: &MessagesMetadata,
    ) -> Result<u64, Error> {
        let row_errors = match self
            .append_with_retry(client, chunk, topic, messages)
            .await?
        {
            AppendOutcome::Appended => return Ok(chunk.offsets.len() as u64),
            AppendOutcome::RowErrors(row_errors) => row_errors,
        };

        let row_errors =
            validate_row_errors(row_errors, chunk.offsets.len()).inspect_err(|_| {
                let _: u64 = self
                    .counters
                    .failed
                    .fetch_add(chunk.offsets.len() as u64, Ordering::Relaxed);
            })?;
        let mut dropped = Vec::with_capacity(row_errors.len());
        for (row, reason) in row_errors {
            let offset = chunk.offsets.get(row).copied();
            warn!(
                "BigQuery sink ID: {} dropped row rejected by BigQuery stream={} topic={} partition={} offset={}: {reason}",
                self.id,
                topic.stream,
                topic.topic,
                messages.partition_id,
                offset.map_or_else(|| format!("unknown (row {row})"), |o| o.to_string())
            );
            dropped.push(row);
        }
        let _: u64 = self
            .counters
            .rejected
            .fetch_add(dropped.len() as u64, Ordering::Relaxed);

        let Some(retry) = encode::without_rows(chunk, &dropped)
            .map_err(|e| Error::Serialization(e.to_string()))?
        else {
            return Err(Error::InvalidRecordValue(
                "BigQuery rejected every row in the AppendRows request".into(),
            ));
        };
        match self
            .append_with_retry(client, &retry, topic, messages)
            .await?
        {
            AppendOutcome::Appended => Ok(retry.offsets.len() as u64),
            AppendOutcome::RowErrors(again) => {
                let again = validate_row_errors(again, retry.offsets.len()).inspect_err(|_| {
                    let _: u64 = self
                        .counters
                        .failed
                        .fetch_add(retry.offsets.len() as u64, Ordering::Relaxed);
                })?;
                for (row, reason) in &again {
                    error!(
                        "BigQuery sink ID: {} row remained rejected after retry stream={} topic={} partition={} offset={}: {reason}",
                        self.id,
                        topic.stream,
                        topic.topic,
                        messages.partition_id,
                        retry.offsets[*row]
                    );
                }
                let _: u64 = self
                    .counters
                    .failed
                    .fetch_add(retry.offsets.len() as u64, Ordering::Relaxed);
                error!(
                    "BigQuery sink ID: {} dropped {} rows (offsets {}..={}) of {}/{} partition {}: BigQuery reported {} more row error(s) after the bad rows were removed",
                    self.id,
                    retry.offsets.len(),
                    retry.offsets.first().copied().unwrap_or_default(),
                    retry.offsets.last().copied().unwrap_or_default(),
                    topic.stream,
                    topic.topic,
                    messages.partition_id,
                    again.len()
                );
                Err(Error::PermanentHttpError(format!(
                    "{} row error(s) persisted after removing rejected rows",
                    again.len()
                )))
            }
        }
    }

    async fn append_with_retry(
        &self,
        client: &BigQueryClient,
        chunk: &Chunk,
        topic: &TopicMetadata,
        messages: &MessagesMetadata,
    ) -> Result<AppendOutcome, Error> {
        let context = format!(
            "BigQuery sink ID: {} AppendRows ({} rows)",
            self.id,
            chunk.offsets.len()
        );
        retry_async(
            self.retry_policy(),
            &context,
            AppendError::is_retryable,
            || client.append(chunk),
        )
        .await
        .map_err(|failure| {
            if failure.error.is_retryable() {
                let _: u64 = self.counters
                    .unconfirmed
                    .fetch_add(chunk.offsets.len() as u64, Ordering::Relaxed);
                error!(
                    "BigQuery sink ID: {} append outcome is unknown for {} rows (offsets {}..={}) of {}/{} partition {} after the retry budget was exhausted: {failure}",
                    self.id,
                    chunk.offsets.len(),
                    chunk.offsets.first().copied().unwrap_or_default(),
                    chunk.offsets.last().copied().unwrap_or_default(),
                    topic.stream,
                    topic.topic,
                    messages.partition_id
                );
            } else {
                let _: u64 = self.counters
                    .failed
                    .fetch_add(chunk.offsets.len() as u64, Ordering::Relaxed);
                error!(
                    "BigQuery sink ID: {} dropped {} rows (offsets {}..={}) of {}/{} partition {} after a permanent append failure: {failure}",
                    self.id,
                    chunk.offsets.len(),
                    chunk.offsets.first().copied().unwrap_or_default(),
                    chunk.offsets.last().copied().unwrap_or_default(),
                    topic.stream,
                    topic.topic,
                    messages.partition_id
                );
            }
            Error::from(failure.error)
        })
    }
}

fn startup_deadline_elapsed(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

fn begin_attempt(last_failure: &LastFailure, deadline: Option<Instant>) -> bool {
    if startup_deadline_elapsed(deadline) {
        return false;
    }
    last_failure.clear();
    true
}

fn record_attempt_failure(
    last_failure: &LastFailure,
    deadline: Option<Instant>,
    failure: &impl fmt::Display,
) {
    if !startup_deadline_elapsed(deadline) {
        last_failure.record(failure);
    }
}

#[derive(Default)]
struct LastFailure(Mutex<Option<String>>);

impl LastFailure {
    fn clear(&self) {
        *self.lock() = None;
    }

    fn record(&self, failure: &impl fmt::Display) {
        *self.lock() = Some(failure.to_string());
    }

    fn take(&self) -> Option<String> {
        self.lock().take()
    }

    fn lock(&self) -> MutexGuard<'_, Option<String>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn validate_row_errors(
    row_errors: Vec<(usize, String)>,
    row_count: usize,
) -> Result<Vec<(usize, String)>, Error> {
    let mut unique = BTreeMap::new();
    for (row, reason) in row_errors {
        if row >= row_count {
            return Err(Error::PermanentHttpError(format!(
                "BigQuery returned row error index {row} for a request with {row_count} rows"
            )));
        }
        let _: &mut _ = unique.entry(row).or_insert(reason);
    }
    Ok(unique.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_duplicate_row_errors_should_deduplicate_them() {
        let errors = validate_row_errors(
            vec![
                (2, "first".into()),
                (0, "zero".into()),
                (2, "second".into()),
            ],
            3,
        )
        .expect("indexes are valid");
        assert_eq!(errors, vec![(0, "zero".into()), (2, "first".into())]);
    }

    #[test]
    fn given_out_of_range_row_error_should_fail_validation() {
        assert!(matches!(
            validate_row_errors(vec![(3, "bad".into())], 3),
            Err(Error::PermanentHttpError(_))
        ));
    }

    #[test]
    fn given_passed_startup_deadline_should_keep_last_failure() {
        let last_failure = LastFailure::default();
        last_failure.record(&"tables.get returned HTTP 429: rate limited");
        let deadline = Some(Instant::now() - std::time::Duration::from_millis(1));

        assert!(!begin_attempt(&last_failure, deadline));
        record_attempt_failure(&last_failure, deadline, &"late failure");
        assert_eq!(
            last_failure.take().as_deref(),
            Some("tables.get returned HTTP 429: rate limited")
        );
    }

    #[test]
    fn given_open_startup_deadline_should_clear_and_record_failures() {
        let last_failure = LastFailure::default();
        last_failure.record(&"old failure");
        let deadline = Instant::now().checked_add(std::time::Duration::from_secs(60));

        assert!(begin_attempt(&last_failure, deadline));
        assert_eq!(last_failure.take(), None);
        record_attempt_failure(&last_failure, deadline, &"new failure");
        assert_eq!(last_failure.take().as_deref(), Some("new failure"));

        assert!(begin_attempt(&last_failure, None));
        record_attempt_failure(&last_failure, None, &"no deadline failure");
        assert_eq!(last_failure.take().as_deref(), Some("no deadline failure"));
    }
}
