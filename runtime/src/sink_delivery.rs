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

//! At-least-once sink delivery: reads store no offset, the plugin accepts messages in
//! `consume`, and an offset is stored only after a flush proved the messages up to it
//! delivered. A failure hands the unflushed messages over again instead of skipping them.

use crate::SinkApi;
use crate::configs::connectors::{DeliveryGuarantee, InvalidMessages, SinkDeliveryConfig};
use crate::error::RuntimeError;
use crate::sink::{
    BatchPolicy, SinkMessages, SinkOffsets, SinkTask, StoppedRead, stopped_read, unreadable_reason,
};
use dlopen2::wrapper::Container;
use futures::StreamExt;
use iggy::prelude::{
    Checkpoint, IggyDuration, IggyError, IggyMessage, NonZeroIggyDuration, PollingKind,
    PollingStrategy, ReadError, ReceivedMessage,
};
use iggy_common::{BINARY_OPERATION_TIMEOUT, with_binary_deadline};
use iggy_connector_sdk::retry::retry_backoff;
use iggy_connector_sdk::sink::{DELIVERY_CONTRACT_VERSION, FlushCallback, SinkCallStatus};
use iggy_connector_sdk::{FlushPartition, TopicMetadata};
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, Sleep, sleep, sleep_until, timeout_at};
use tracing::{error, info, warn};

/// The at-least-once settings of a sink whose plugin accepted the delivery contract.
#[derive(Debug, Clone, Copy)]
pub struct Delivery {
    flush: FlushCallback,
    options: DeliveryOptions,
}

/// Enables at-least-once delivery on the plugin instance `plugin_id` when `config` asks for
/// it. A plugin that lacks the delivery symbols or refuses the contract fails the sink.
pub fn enable(
    container: &Container<SinkApi>,
    plugin_id: u32,
    key: &str,
    config: &SinkDeliveryConfig,
) -> Result<Option<Delivery>, RuntimeError> {
    if config.guarantee == DeliveryGuarantee::AtMostOnce {
        return Ok(None);
    }
    let options = DeliveryOptions::try_from(config)?;
    let (Some(enable), Some(flush)) = (
        container.iggy_sink_enable_at_least_once,
        container.iggy_sink_flush,
    ) else {
        return Err(RuntimeError::AtLeastOnceUnsupported(
            key.to_owned(),
            "its plugin was built with an SDK that predates the delivery contract".to_owned(),
        ));
    };
    if !SinkCallStatus::from(enable(plugin_id, DELIVERY_CONTRACT_VERSION)).is_success() {
        return Err(RuntimeError::AtLeastOnceUnsupported(
            key.to_owned(),
            "its plugin refused it, and its log gives the reason".to_owned(),
        ));
    }
    Ok(Some(Delivery { flush, options }))
}

/// Checks the at-least-once settings of `config` the way [`enable`] does, without a plugin.
pub fn check_options(config: &SinkDeliveryConfig) -> Result<(), RuntimeError> {
    if config.guarantee == DeliveryGuarantee::AtLeastOnce {
        let _: DeliveryOptions = DeliveryOptions::try_from(config)?;
    }
    Ok(())
}

/// The validated `[delivery]` settings.
#[derive(Debug, Clone, Copy)]
struct DeliveryOptions {
    retry_max_attempts: Option<NonZeroU32>,
    retry_initial_backoff: Duration,
    retry_max_backoff: Duration,
    flush_interval: Option<Duration>,
    flush_max_messages: usize,
    invalid_messages: InvalidMessages,
}

/// The longest wait that a `[delivery]` setting accepts. No delivery needs a longer one, and a
/// wait close to the range of a timer would overflow it.
const MAX_WAIT: Duration = Duration::from_hours(24);

impl TryFrom<&SinkDeliveryConfig> for DeliveryOptions {
    type Error = RuntimeError;

    fn try_from(config: &SinkDeliveryConfig) -> Result<Self, Self::Error> {
        Ok(Self {
            retry_max_attempts: config.retry_max_attempts,
            retry_initial_backoff: wait_setting(
                "delivery.retry_initial_backoff",
                &config.retry_initial_backoff,
            )?,
            retry_max_backoff: wait_setting(
                "delivery.retry_max_backoff",
                &config.retry_max_backoff,
            )?,
            flush_interval: config
                .flush_interval
                .as_deref()
                .map(|interval| wait_setting("delivery.flush_interval", interval))
                .transpose()?,
            flush_max_messages: config.flush_max_messages.get() as usize,
            invalid_messages: config.invalid_messages,
        })
    }
}

/// A zero wait would turn a retry or a flush timer into a busy loop.
fn wait_setting(name: &str, value: &str) -> Result<Duration, RuntimeError> {
    let wait = NonZeroIggyDuration::from_str(value)
        .map(|duration| duration.get_duration())
        .map_err(|error| RuntimeError::InvalidConfiguration(format!("Invalid {name}: {error}")))?;
    if wait > MAX_WAIT {
        return Err(RuntimeError::InvalidConfiguration(format!(
            "Invalid {name}: {value} is longer than the maximum of {}",
            IggyDuration::from(MAX_WAIT)
        )));
    }
    Ok(wait)
}

/// The time `wait` from now. The settings keep every wait below [`MAX_WAIT`], so the fallback
/// only guards the timers against an overflow.
fn deadline_after(wait: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(wait).unwrap_or(now + MAX_WAIT)
}

/// Delivers the messages of one consume task at least once, until shutdown or the end of the
/// reads. It returns an error when a message cannot be delivered, leaving the stored offset of
/// its partition below the message.
pub async fn deliver_messages<M: SinkMessages>(
    task: &SinkTask,
    delivery: Delivery,
    messages: &mut M,
    shutdown_rx: watch::Receiver<()>,
) -> Result<(), RuntimeError> {
    let plugin_id = task.plugin_id;
    info!("Started delivering messages at least once for sink connector with ID: {plugin_id}");
    let offsets = messages.offsets();
    let mut deliverer = Deliverer {
        task,
        delivery,
        messages,
        offsets,
        shutdown_rx,
        batch: None,
        next: None,
        partitions: BTreeMap::new(),
        retries: BTreeMap::new(),
        rewinds: 0,
        flush_due: None,
        flush_timer: Box::pin(sleep_until(Instant::now())),
        store_due: None,
        store_timer: Box::pin(sleep_until(Instant::now())),
        storing: None,
        stopping: false,
    };
    let result = deliverer.run().await;
    info!("Stopped delivering messages for sink connector with ID: {plugin_id}");
    result
}

/// Progress of a partition between what the plugin accepted and what the server stored.
#[derive(Debug, Default)]
struct PartitionProgress {
    /// The generation of the reads that these notes come from.
    generation: Option<u64>,
    /// The first message accepted since the last flush, where a failed delivery resumes.
    first_unflushed: Option<Checkpoint>,
    /// The last message accepted since the last flush.
    last_unflushed: Option<Checkpoint>,
    /// Messages accepted since the last flush.
    unflushed_messages: usize,
    /// The last message a flush proved, while storing its offset has not succeeded.
    unstored: Option<Checkpoint>,
    /// Stores of the partition that failed in a row.
    store_failures: u32,
    /// When the next store of the partition may go out after a failed one.
    store_due: Option<Instant>,
}

/// Transient failures in a row of the calls that deliver one partition, its consume calls and
/// its flushes alike.
#[derive(Debug, Clone, Copy)]
struct Retry {
    /// The highest message that a failed call left undelivered or unproven. A flush that proves
    /// it ends the retries.
    offset: u64,
    attempts: u32,
}

/// Messages of one partition read since the last batch was sent.
struct Batch {
    partition_id: u32,
    current_offset: u64,
    first: Checkpoint,
    last: Checkpoint,
    messages: Vec<IggyMessage>,
}

/// The flush calls that cover the partitions with accepted messages.
#[derive(Debug, Default)]
struct FlushCalls {
    /// The partitions that flush in one call.
    joint: Vec<FlushPartition>,
    /// The partitions that flush in a call each.
    alone: Vec<FlushPartition>,
}

impl FlushCalls {
    /// The partitions of each call, the joint call first.
    fn iter(&self) -> impl Iterator<Item = &[FlushPartition]> {
        (!self.joint.is_empty())
            .then_some(self.joint.as_slice())
            .into_iter()
            .chain(self.alone.iter().map(std::slice::from_ref))
    }
}

/// The checkpoints that one store sent, each with its result.
type StoreOutcome = Vec<(Checkpoint, Result<(), IggyError>)>;

enum Event {
    Message(ReceivedMessage),
    FlushDue,
    StoreDue,
    Stored(Result<StoreOutcome, JoinError>),
    ReadError(ReadError),
    End,
}

struct Deliverer<'a, M: SinkMessages> {
    task: &'a SinkTask,
    delivery: Delivery,
    messages: &'a mut M,
    offsets: M::Offsets,
    shutdown_rx: watch::Receiver<()>,
    batch: Option<Batch>,
    /// A message of another partition than the batch, read before the batch was sent.
    next: Option<ReceivedMessage>,
    partitions: BTreeMap<u32, PartitionProgress>,
    /// Per partition, the calls in a row that failed transiently.
    retries: BTreeMap<u32, Retry>,
    /// Seeks that a failed delivery or a stopped read started, so that a step that waits for
    /// one can tell whether the partition is read again.
    rewinds: u64,
    /// When `flush_timer` runs out, or `None` while no flush waits.
    flush_due: Option<Instant>,
    flush_timer: Pin<Box<Sleep>>,
    /// When `store_timer` runs out, or `None` while no store waits for its backoff.
    store_due: Option<Instant>,
    store_timer: Pin<Box<Sleep>>,
    /// The store in flight. A later store covers an earlier one, so one at a time is enough.
    storing: Option<JoinHandle<StoreOutcome>>,
    stopping: bool,
}

impl<M: SinkMessages> Deliverer<'_, M> {
    async fn run(&mut self) -> Result<(), RuntimeError> {
        loop {
            if self.stopping {
                self.finish().await;
                return Ok(());
            }
            let message = match self.next.take() {
                Some(message) => Some(message),
                None => match self.next_event().await {
                    Event::Message(message) => Some(message),
                    Event::FlushDue => {
                        self.flush().await?;
                        continue;
                    }
                    Event::StoreDue => {
                        self.store_due = None;
                        self.store();
                        continue;
                    }
                    Event::Stored(outcome) => {
                        self.stored(outcome).await?;
                        continue;
                    }
                    Event::ReadError(error) => {
                        self.task
                            .metrics
                            .inc_errors_with_labels(&self.task.labels.counter);
                        self.handle_read_error(error).await?;
                        continue;
                    }
                    Event::End => None,
                },
            };
            // Set before the last batch goes out, so that its failure does not start a retry
            // that no read follows.
            if message.is_none() {
                self.stopping = true;
            }
            let ready = message.is_none_or(|message| self.add(message));
            if ready && let Some(batch) = self.batch.take() {
                self.send(batch).await?;
            }
        }
    }

    async fn next_event(&mut self) -> Event {
        tokio::select! {
            _ = self.shutdown_rx.changed() => {
                info!(
                    "Sink connector with ID: {} received shutdown signal",
                    self.task.plugin_id
                );
                Event::End
            }
            () = &mut self.flush_timer, if self.flush_due.is_some() => Event::FlushDue,
            () = &mut self.store_timer, if self.store_due.is_some() => Event::StoreDue,
            outcome = store_finished(&mut self.storing) => Event::Stored(outcome),
            read = self.messages.next() => match read {
                Some(Ok(message)) => Event::Message(message),
                Some(Err(error)) => Event::ReadError(error),
                None => Event::End,
            },
        }
    }

    /// Adds `message` to the batch and tells whether the batch is ready to send. The plugin
    /// learns one partition per call, so a message of another partition sends the batch and
    /// waits for the next one.
    fn add(&mut self, message: ReceivedMessage) -> bool {
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| batch.partition_id != message.partition_id)
        {
            self.next = Some(message);
            return true;
        }
        let offset = message.message.header.offset;
        let current_offset = message.current_offset;
        let checkpoint = message.checkpoint();
        let generation = self.messages.generation(&checkpoint);
        let same_generation = self
            .batch
            .as_ref()
            .is_some_and(|batch| self.messages.generation(&batch.last) == generation);
        if !same_generation {
            self.renew(message.partition_id, generation, offset);
        }
        let capacity = self.task.batch_size;
        let batch = self.batch.get_or_insert_with(|| Batch {
            partition_id: message.partition_id,
            current_offset,
            first: checkpoint,
            last: checkpoint,
            messages: Vec::with_capacity(capacity),
        });
        batch.current_offset = current_offset;
        batch.last = checkpoint;
        batch.messages.push(message.message);
        current_offset == offset || batch.messages.len() >= self.task.batch_size
    }

    /// Starts the notes of `partition_id` over when its reads went on in another `generation`
    /// than theirs without a seek of this delivery. A rebalance then moved the partition away
    /// and back, and the reads go on after the offset that its other owner stored. So neither
    /// the messages read before, nor the failures of their calls, nor an offset that their
    /// generation can no longer store apply to it. The first read after a seek, at `offset`,
    /// has no notes to compare. A replay starts at or before the highest failed offset, so a
    /// read past it means that the partition moved away and back before its replay.
    fn renew(&mut self, partition_id: u32, generation: Option<u64>, offset: u64) {
        let Some(generation) = generation else {
            return;
        };
        let progress = self.partitions.entry(partition_id).or_default();
        let Some(known) = progress.generation else {
            progress.generation = Some(generation);
            if self
                .retries
                .get(&partition_id)
                .is_some_and(|retry| offset > retry.offset)
            {
                let _: Option<_> = self.retries.remove(&partition_id);
                info!(
                    "Partition: {partition_id} of sink connector with ID: {} was assigned to it again before its replay, so its failures before the move no longer count.",
                    self.task.plugin_id
                );
            }
            return;
        };
        if known == generation {
            return;
        }
        *progress = PartitionProgress {
            generation: Some(generation),
            ..PartitionProgress::default()
        };
        let _: Option<_> = self.retries.remove(&partition_id);
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| batch.partition_id == partition_id)
        {
            self.batch = None;
        }
        info!(
            "Partition: {partition_id} of sink connector with ID: {} was assigned to it again, so its delivery starts over after the stored offset.",
            self.task.plugin_id
        );
    }

    async fn send(&mut self, batch: Batch) -> Result<(), RuntimeError> {
        let Batch {
            partition_id,
            current_offset,
            first,
            last,
            mut messages,
        } = batch;
        let messages_count = messages.len();
        let policy = BatchPolicy::AtLeastOnce(self.delivery.options.invalid_messages);
        let timing = match self
            .task
            .send_batch(partition_id, current_offset, &mut messages, policy)
            .await
        {
            Ok(timing) => timing,
            Err(error) => {
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                return Err(self.stop(vec![partition_id], error.to_string()).await);
            }
        };
        if let Some(failure) = timing.failure {
            // The plugin may have dropped what it held, so the unflushed messages go again.
            let resume = self
                .partitions
                .get(&partition_id)
                .and_then(|progress| progress.first_unflushed)
                .unwrap_or(first);
            let attempts = self.count_failure(partition_id, failure.offset);
            let reason = format!("{} at offset: {}", failure.reason, failure.offset);
            return self
                .recover(
                    failure.status,
                    reason,
                    vec![(partition_id, resume)],
                    attempts,
                )
                .await;
        }
        let progress = self.partitions.entry(partition_id).or_default();
        let _: &mut _ = progress.first_unflushed.get_or_insert(first);
        progress.last_unflushed = Some(last);
        progress.unflushed_messages = progress.unflushed_messages.saturating_add(messages_count);
        let full = progress.unflushed_messages >= self.delivery.options.flush_max_messages;
        match self.delivery.options.flush_interval {
            Some(interval) if !full => {
                self.flush_by(deadline_after(interval));
                Ok(())
            }
            _ => self.flush().await,
        }
    }

    /// Counts a transient failure of a call that left `offset` of `partition_id` undelivered or
    /// unproven, and returns the failures in a row of the partition. A replay of earlier
    /// messages that fails as well keeps the later offset, so that delivering the replay does
    /// not end the retries of the failed message.
    fn count_failure(&mut self, partition_id: u32, offset: u64) -> u32 {
        let retry = self.retries.entry(partition_id).or_insert(Retry {
            offset,
            attempts: 0,
        });
        retry.offset = retry.offset.max(offset);
        retry.attempts = retry.attempts.saturating_add(1);
        retry.attempts
    }

    /// Flushes every partition with accepted messages, then stores what the flush proved.
    /// Stops at the first failed call so a slow destination does not block the topic for one
    /// timeout per partition.
    async fn flush(&mut self) -> Result<(), RuntimeError> {
        self.flush_due = None;
        let calls = self.flush_calls();
        for partitions in calls.iter() {
            let status = self.call_flush(partitions).await;
            if status.is_success() {
                self.flushed(partitions);
                continue;
            }
            self.task
                .metrics
                .inc_errors_with_labels(&self.task.labels.counter);
            let mut resume = Vec::with_capacity(partitions.len());
            let mut attempts = 0;
            for &FlushPartition {
                partition_id,
                offset,
            } in partitions
            {
                attempts = attempts.max(self.count_failure(partition_id, offset));
                if let Some(first) = self
                    .partitions
                    .get(&partition_id)
                    .and_then(|progress| progress.first_unflushed)
                {
                    resume.push((partition_id, first));
                }
            }
            let starts: Vec<(u32, u64)> = resume
                .iter()
                .map(|&(partition_id, first)| (partition_id, first.offset()))
                .collect();
            let reason = format!(
                "The sink failed to flush the messages from offsets: {starts:?} (partition, offset) with status: {}",
                status.code()
            );
            let result = self.recover(status, reason, resume, attempts).await;
            if result.is_ok() && !self.stopping {
                self.schedule_unflushed_flush();
            }
            return result;
        }
        self.store();
        Ok(())
    }

    /// Arms the flush timer for partitions that still hold unflushed messages after a flush
    /// stopped early on another partition's transient failure.
    fn schedule_unflushed_flush(&mut self) {
        let mut any_unflushed = false;
        let mut any_full = false;
        for progress in self.partitions.values() {
            if progress.last_unflushed.is_some() {
                any_unflushed = true;
                if progress.unflushed_messages >= self.delivery.options.flush_max_messages {
                    any_full = true;
                }
            }
        }
        if !any_unflushed {
            return;
        }
        match self.delivery.options.flush_interval {
            Some(interval) if !any_full => self.flush_by(deadline_after(interval)),
            _ => self.flush_by(Instant::now()),
        }
    }

    /// The partitions with accepted messages, as the flush calls that cover them. A failed call
    /// fails every partition it lists, so a partition whose delivery failed since its last
    /// flush goes in a call of its own until a flush proves it, and a destination that keeps
    /// refusing it does not hold the other partitions back. Partitions flushing alone run with
    /// the fewest failures first so a persistently failing partition does not starve healthy
    /// ones when a flush stops at the first failure.
    fn flush_calls(&self) -> FlushCalls {
        let mut calls = FlushCalls::default();
        let mut alone = Vec::new();
        for (&partition_id, progress) in &self.partitions {
            let Some(last) = progress.last_unflushed else {
                continue;
            };
            let partition = FlushPartition {
                partition_id,
                offset: last.offset(),
            };
            if let Some(retry) = self.retries.get(&partition_id) {
                alone.push((retry.attempts, partition));
            } else {
                calls.joint.push(partition);
            }
        }
        alone.sort_unstable_by_key(|&(attempts, partition)| (attempts, partition.partition_id));
        calls.alone = alone.into_iter().map(|(_, partition)| partition).collect();
        calls
    }

    /// Moves what a successful flush of `partitions` proved to the offsets waiting to be
    /// stored, and ends the retries of the messages it proved.
    fn flushed(&mut self, partitions: &[FlushPartition]) {
        for &FlushPartition {
            partition_id,
            offset,
        } in partitions
        {
            if let Some(progress) = self.partitions.get_mut(&partition_id)
                && let Some(last) = progress.last_unflushed.take()
            {
                progress.first_unflushed = None;
                progress.unflushed_messages = 0;
                progress.unstored = Some(last);
            }
            if self
                .retries
                .get(&partition_id)
                .is_some_and(|retry| retry.offset <= offset)
            {
                let _: Option<_> = self.retries.remove(&partition_id);
            }
        }
    }

    /// Starts storing the offsets that flushes proved, leaving out a partition whose last store
    /// failed until its backoff is over. A store in flight starts the next one when it ends.
    fn store(&mut self) {
        if self.storing.is_some() {
            return;
        }
        let now = Instant::now();
        let checkpoints: Vec<Checkpoint> = self
            .partitions
            .values()
            .filter(|progress| progress.store_due.is_none_or(|due| due <= now))
            .filter_map(|progress| progress.unstored)
            .collect();
        self.spawn_store(checkpoints);
    }

    fn spawn_store(&mut self, checkpoints: Vec<Checkpoint>) {
        if checkpoints.is_empty() {
            return;
        }
        let offsets = self.offsets.clone();
        self.storing = Some(tokio::spawn(async move {
            let mut outcome = Vec::with_capacity(checkpoints.len());
            for checkpoint in checkpoints {
                // Bound each commit, including owner discovery after a not-owned refusal, because
                // reader close waits for delivery to finish first.
                let deadline = deadline_after(BINARY_OPERATION_TIMEOUT);
                let result = with_binary_deadline(deadline, offsets.store(checkpoint)).await;
                outcome.push((checkpoint, result));
            }
            outcome
        }));
    }

    /// Records what a store did, then starts the next due store or arms the backoff timer.
    /// A lasting refusal stops the delivery.
    async fn stored(
        &mut self,
        outcome: Result<StoreOutcome, JoinError>,
    ) -> Result<(), RuntimeError> {
        if let Some((partitions, reason)) = self.record_stored(outcome, true) {
            return Err(self.stop(partitions, reason).await);
        }
        self.store();
        self.arm_store_timer();
        Ok(())
    }

    /// Records the result of a completed store without starting another. Returns the stopped
    /// partitions and reason when a lasting refusal occurred.
    fn record_stored(
        &mut self,
        outcome: Result<StoreOutcome, JoinError>,
        retrying: bool,
    ) -> Option<(Vec<u32>, String)> {
        let plugin_id = self.task.plugin_id;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                if retrying {
                    error!(
                        "Failed to store offsets for sink connector with ID: {plugin_id}, which is retried. {error}"
                    );
                } else {
                    error!(
                        "Failed to store offsets for sink connector with ID: {plugin_id} before stopping. {error}"
                    );
                }
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                if retrying {
                    let failed: Vec<u32> = self
                        .partitions
                        .iter()
                        .filter(|(_, progress)| progress.unstored.is_some())
                        .map(|(&partition_id, _)| partition_id)
                        .collect();
                    for partition_id in failed {
                        self.store_failed(partition_id);
                    }
                }
                return None;
            }
        };
        let mut refused_partitions = Vec::new();
        let mut refused_reason = None;
        for (checkpoint, result) in outcome {
            if let Some((partition_id, reason)) =
                self.apply_store_result(checkpoint, result, retrying)
            {
                if !refused_partitions.contains(&partition_id) {
                    refused_partitions.push(partition_id);
                }
                let _: &mut _ = refused_reason.get_or_insert(reason);
            }
        }
        refused_reason.map(|reason| (refused_partitions, reason))
    }

    /// Applies one checkpoint's store result and counts failed stores. Returns the partition and
    /// reason when the error is a lasting refusal that stops the delivery.
    fn apply_store_result(
        &mut self,
        checkpoint: Checkpoint,
        result: Result<(), IggyError>,
        retrying: bool,
    ) -> Option<(u32, String)> {
        let plugin_id = self.task.plugin_id;
        let partition_id = checkpoint.partition_id();
        match result {
            Ok(()) => {
                if let Some(progress) = self.partitions.get_mut(&partition_id) {
                    progress.store_failures = 0;
                    progress.store_due = None;
                    if progress.unstored == Some(checkpoint) {
                        progress.unstored = None;
                    }
                }
                None
            }
            Err(error) if !self.of_current_reads(&checkpoint) => {
                warn!(
                    "Failed to store offset: {} of partition: {partition_id} for sink connector with ID: {plugin_id}, which was read before the partition was assigned to it again. The reads since then store their own offsets. {error}",
                    checkpoint.offset()
                );
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                None
            }
            Err(error) if store_stops_delivery(&error) => {
                error!(
                    "Failed to store offset: {} of partition: {partition_id} for sink connector with ID: {plugin_id}, stopping delivery. {error}",
                    checkpoint.offset()
                );
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                if let Some(progress) = self.partitions.get_mut(&partition_id)
                    && progress.unstored == Some(checkpoint)
                {
                    progress.unstored = None;
                }
                let reason = format!(
                    "Failed to store offset: {} of partition: {partition_id}: {error}",
                    checkpoint.offset()
                );
                Some((partition_id, reason))
            }
            Err(error) if store_stale(&error) => {
                warn!(
                    "Failed to store offset: {} of partition: {partition_id} for sink connector with ID: {plugin_id}, which no longer stores offsets of this partition. Its next reader delivers again from the stored offset. {error}",
                    checkpoint.offset()
                );
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                if let Some(progress) = self.partitions.get_mut(&partition_id)
                    && progress.unstored == Some(checkpoint)
                {
                    progress.unstored = None;
                }
                None
            }
            Err(error) => {
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                if retrying {
                    warn!(
                        "Failed to store offset: {} of partition: {partition_id} for sink connector with ID: {plugin_id}, which is retried. {error}",
                        checkpoint.offset()
                    );
                    self.store_failed(partition_id);
                } else {
                    warn!(
                        "Failed to store offset: {} of partition: {partition_id} for sink connector with ID: {plugin_id} before stopping. The next start delivers again from the stored offsets. {error}",
                        checkpoint.offset()
                    );
                }
                None
            }
        }
    }

    /// Whether `checkpoint` comes from the current reads of its partition. The result of a
    /// store from before a rebalance moved the partition away and back says nothing about the
    /// offsets of the reads since then.
    fn of_current_reads(&self, checkpoint: &Checkpoint) -> bool {
        self.partitions
            .get(&checkpoint.partition_id())
            .and_then(|progress| progress.generation)
            .is_none_or(|current| Some(current) == self.messages.generation(checkpoint))
    }

    fn store_failed(&mut self, partition_id: u32) {
        let options = self.delivery.options;
        if let Some(progress) = self.partitions.get_mut(&partition_id) {
            progress.store_failures = progress.store_failures.saturating_add(1);
            let backoff = retry_backoff(
                options.retry_initial_backoff,
                progress.store_failures,
                options.retry_max_backoff,
            );
            progress.store_due = Some(deadline_after(backoff));
        }
    }

    /// Makes the store timer run out when the first backoff of a failed store is over. A store
    /// in flight arms it again when it ends. Deadlines that passed between `store` and here stay
    /// armed so an idle partition still runs its retry.
    fn arm_store_timer(&mut self) {
        if self.storing.is_some() {
            self.store_due = None;
            return;
        }
        self.store_due = self
            .partitions
            .values()
            .filter(|progress| progress.unstored.is_some())
            .filter_map(|progress| progress.store_due)
            .min();
        if let Some(due) = self.store_due {
            self.store_timer.as_mut().reset(due);
        }
    }

    /// Waits for the single store in flight without starting another. Returns `false` when a
    /// shutdown arrives first.
    async fn wait_for_in_flight_store(&mut self) -> Result<bool, RuntimeError> {
        if self.storing.is_none() {
            return Ok(true);
        }
        let outcome = tokio::select! {
            outcome = store_finished(&mut self.storing) => outcome,
            _ = self.shutdown_rx.changed() => {
                self.stopping = true;
                return Ok(false);
            }
        };
        if let Some((partitions, reason)) = self.record_stored(outcome, true) {
            return Err(self.stop(partitions, reason).await);
        }
        Ok(true)
    }

    /// Waits for any store in flight, then tries every remaining proven offset once, including
    /// one whose backoff is not over. Every final store shares one deadline and never retries, so
    /// a stop finishes promptly even while Iggy is unreachable.
    async fn store_now(&mut self) {
        let deadline = deadline_after(BINARY_OPERATION_TIMEOUT);
        if let Some(mut storing) = self.storing.take() {
            if let Ok(outcome) = timeout_at(deadline, &mut storing).await {
                let _: Option<_> = self.record_stored(outcome, false);
            } else {
                storing.abort();
                let _cancelled = storing.await;
                warn!(
                    "Timed out waiting for the in-flight offset store of sink connector with ID: {} before stopping. The next start delivers again from the stored offsets.",
                    self.task.plugin_id
                );
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                return;
            }
        }
        let checkpoints: Vec<Checkpoint> = self
            .partitions
            .values()
            .filter_map(|progress| progress.unstored)
            .collect();
        for checkpoint in checkpoints {
            if Instant::now() >= deadline {
                break;
            }
            let Ok(result) = timeout_at(
                deadline,
                with_binary_deadline(deadline, self.offsets.store(checkpoint)),
            )
            .await
            else {
                warn!(
                    "Timed out storing offset: {} of partition: {} for sink connector with ID: {} before stopping. The next start delivers again from the stored offsets.",
                    checkpoint.offset(),
                    checkpoint.partition_id(),
                    self.task.plugin_id
                );
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                break;
            };
            let _: Option<_> = self.apply_store_result(checkpoint, result, false);
        }
    }

    /// Stores the proven offsets of `partitions` before a seek, which starts a new generation
    /// of their reads that can no longer store them. A failed store goes again after its
    /// backoff, until it succeeds or hits a lasting refusal. `Ok(false)` when a shutdown arrived
    /// meanwhile, which leaves the seek to the next start.
    async fn store_before_seek(&mut self, partitions: &[u32]) -> Result<bool, RuntimeError> {
        loop {
            if !self.wait_for_in_flight_store().await? {
                return Ok(false);
            }
            let pending: Vec<Option<Instant>> = partitions
                .iter()
                .filter_map(|partition_id| self.partitions.get(partition_id))
                .filter(|progress| progress.unstored.is_some())
                .map(|progress| progress.store_due)
                .collect();
            if pending.is_empty() {
                // Waiting for the store in flight did not start the next one, which may hold an
                // offset that another partition flushed meanwhile.
                self.store();
                self.arm_store_timer();
                return Ok(true);
            }
            if let Some(due) = pending
                .into_iter()
                .map(|due| due.unwrap_or_else(Instant::now))
                .min()
                && due > Instant::now()
            {
                tokio::select! {
                    () = sleep_until(due) => {}
                    _ = self.shutdown_rx.changed() => {
                        self.stopping = true;
                        return Ok(false);
                    }
                }
            }
            self.store();
        }
    }

    /// Makes the next flush run by `due` at the latest.
    fn flush_by(&mut self, due: Instant) {
        if self.flush_due.is_some_and(|scheduled| scheduled <= due) {
            return;
        }
        self.flush_due = Some(due);
        self.flush_timer.as_mut().reset(due);
    }

    /// Retries a transient failure, which the calls that hand over `resume` had for `attempts`
    /// times in a row, after a backoff. `resume` holds the first message to hand over again of
    /// each partition. A permanent failure or the last allowed attempt stops the delivery.
    async fn recover(
        &mut self,
        status: SinkCallStatus,
        reason: String,
        resume: Vec<(u32, Checkpoint)>,
        attempts: u32,
    ) -> Result<(), RuntimeError> {
        let partitions: Vec<u32> = resume
            .iter()
            .map(|&(partition_id, _)| partition_id)
            .collect();
        // The plugin may have dropped what it held for these partitions, so no flush may
        // prove it before they are read again.
        for &partition_id in &partitions {
            self.forget(partition_id);
        }
        if status == SinkCallStatus::PermanentFailure {
            return Err(self.stop(partitions, reason).await);
        }
        // A shutdown flushes once and leaves the rest to the next start, which reads it again.
        if self.stopping {
            return Ok(());
        }
        if self
            .delivery
            .options
            .retry_max_attempts
            .is_some_and(|max_attempts| attempts >= max_attempts.get())
        {
            let reason = format!("{reason}, after {attempts} attempts");
            return Err(self.stop(partitions, reason).await);
        }
        let backoff = retry_backoff(
            self.delivery.options.retry_initial_backoff,
            attempts,
            self.delivery.options.retry_max_backoff,
        );
        let starts: Vec<(u32, u64)> = resume
            .iter()
            .map(|&(partition_id, first)| (partition_id, first.offset()))
            .collect();
        warn!(
            "Delivering again from offsets: {starts:?} (partition, offset) for sink connector with ID: {} in {backoff:?}, attempt: {}. {reason}",
            self.task.plugin_id,
            attempts.saturating_add(1)
        );
        self.store();
        tokio::select! {
            () = sleep(backoff) => {}
            _ = self.shutdown_rx.changed() => {
                self.stopping = true;
                return Ok(());
            }
        }
        if !self.store_before_seek(&partitions).await? {
            return Ok(());
        }
        for (partition_id, first) in resume {
            // Next under the history of the first message: within the same assignment it
            // resumes right after the last stored offset, if the partition left and returned
            // during the backoff it resumes after what the other member stored, and a
            // partition recreated meanwhile is still refused.
            let start =
                PollingStrategy::continuation(partition_id, PollingKind::Next, 0, first.context());
            self.rewind(partition_id, start).await?;
        }
        Ok(())
    }

    /// Forgets what the plugin accepted from `partition_id` since its last flush, keeping the
    /// offset that a flush proved.
    fn forget(&mut self, partition_id: u32) {
        if let Some(progress) = self.partitions.get_mut(&partition_id) {
            progress.first_unflushed = None;
            progress.last_unflushed = None;
            progress.unflushed_messages = 0;
        }
    }

    /// Stops the delivery at `partitions`. The other partitions flush once and every proven
    /// offset is stored first, so a restart delivers again only what the stop left in doubt.
    async fn stop(&mut self, partitions: Vec<u32>, reason: String) -> RuntimeError {
        for &partition_id in &partitions {
            self.forget(partition_id);
        }
        self.finish().await;
        let TopicMetadata { stream, topic } = &self.task.topic_metadata;
        RuntimeError::DeliveryStopped {
            stream: stream.clone(),
            topic: topic.clone(),
            partitions,
            reason,
        }
    }

    /// Reads `partition_id` again from `start`, forgetting what was accepted from it since its
    /// last flush. A seek that fails would let the reads continue past undelivered messages,
    /// so it stops the delivery. The caller stores the proven offset of the partition first.
    async fn rewind(
        &mut self,
        partition_id: u32,
        start: PollingStrategy,
    ) -> Result<(), RuntimeError> {
        self.forget(partition_id);
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| batch.partition_id == partition_id)
        {
            self.batch = None;
        }
        if self
            .next
            .as_ref()
            .is_some_and(|message| message.partition_id == partition_id)
        {
            self.next = None;
        }
        self.rewinds = self.rewinds.wrapping_add(1);
        match self.messages.seek(partition_id, start).await {
            // The seek starts a new generation of the reads, which the notes do not cover.
            Ok(()) => {
                let _: Option<_> = self.partitions.remove(&partition_id);
                Ok(())
            }
            // A rebalance moved the partition, and its new owner resumes at the stored offset.
            Err(IggyError::InvalidCommand) => {
                let _: Option<_> = self.partitions.remove(&partition_id);
                let _: Option<_> = self.retries.remove(&partition_id);
                info!(
                    "Partition: {partition_id} is no longer read by sink connector with ID: {}, its new owner resumes at the stored offset.",
                    self.task.plugin_id
                );
                Ok(())
            }
            Err(error) => {
                self.task
                    .metrics
                    .inc_errors_with_labels(&self.task.labels.counter);
                let reason = format!("Failed to read the partition again from {start:?}. {error}");
                Err(self.stop(vec![partition_id], reason).await)
            }
        }
    }

    /// Handles a partition that the reader stopped. Unlike at most once, a message that does
    /// not decode or a partition with a new history stops the delivery instead of being
    /// skipped, unless the delivery skips invalid messages.
    async fn handle_read_error(&mut self, error: ReadError) -> Result<(), RuntimeError> {
        let task = self.task;
        let plugin_id = task.plugin_id;
        let TopicMetadata { stream, topic } = &task.topic_metadata;
        match stopped_read(self.messages, &error, plugin_id, &task.topic_metadata).await {
            Some(StoppedRead::Abandoned(partition_id) | StoppedRead::Refused(partition_id)) => {
                if !self.store_before_seek(&[partition_id]).await? {
                    return Ok(());
                }
                self.rewind(partition_id, PollingStrategy::next()).await
            }
            Some(StoppedRead::Undecodable { partition_id, skip }) => {
                let at = error
                    .offset
                    .map_or_default(|offset| format!(" at offset: {offset}"));
                if self.delivery.options.invalid_messages == InvalidMessages::Stop {
                    let reason = format!("A message{at} does not decode. {}", error.error);
                    return Err(self.stop(vec![partition_id], reason).await);
                }
                warn!(
                    "Skipping a message{at} that does not decode in partition: {partition_id} of sink connector with ID: {plugin_id} from stream: {stream}, topic: {topic}. {}",
                    error.error
                );
                if !self.settle(partition_id).await? {
                    return Ok(());
                }
                match self.messages.seek(partition_id, skip).await {
                    Ok(()) => {
                        let _: Option<_> = self.partitions.remove(&partition_id);
                    }
                    // A failed seek leaves the reader on the message, so it stops again.
                    Err(seek_error) => error!(
                        "Failed to skip a message of partition: {partition_id} of sink connector with ID: {plugin_id}: {seek_error}"
                    ),
                }
                Ok(())
            }
            Some(StoppedRead::NewHistory(partition_id)) => {
                let reason = format!(
                    "The partition has a new history, so messages after its stored offset may be gone. Move the stored offset to resume. {}",
                    error.error
                );
                Err(self.stop(vec![partition_id], reason).await)
            }
            Some(StoppedRead::Unreadable(partition_id)) => {
                let _: bool = self.settle(partition_id).await?;
                Err(self
                    .stop(vec![partition_id], unreadable_reason(&error))
                    .await)
            }
            None => Ok(()),
        }
    }

    /// Hands the messages of `partition_id` read before a skip or an unreadable tiered read to
    /// the plugin, flushes them and stores their offset, since a seek or stop leaves their
    /// checkpoints behind. `false` when a retry took over, which reads the message again, or a
    /// shutdown did.
    async fn settle(&mut self, partition_id: u32) -> Result<bool, RuntimeError> {
        let rewinds = self.rewinds;
        if self
            .batch
            .as_ref()
            .is_some_and(|batch| batch.partition_id == partition_id)
            && let Some(batch) = self.batch.take()
        {
            self.send(batch).await?;
        }
        let unflushed = self
            .partitions
            .get(&partition_id)
            .is_some_and(|progress| progress.last_unflushed.is_some());
        if unflushed && self.rewinds == rewinds && !self.stopping {
            self.flush().await?;
        }
        if self.rewinds != rewinds || self.stopping {
            return Ok(false);
        }
        self.store_before_seek(&[partition_id]).await
    }

    /// Flushes once before stopping, without retrying, and stores every proven offset. What
    /// the flush does not prove stays above the stored offsets, so the next start delivers it
    /// again.
    async fn finish(&mut self) {
        let calls = self.flush_calls();
        for partitions in calls.iter() {
            let status = self.call_flush(partitions).await;
            if status.is_success() {
                self.flushed(partitions);
            } else {
                error!(
                    "Failed to flush sink connector with ID: {} before stopping, status: {}. The next start delivers again from the stored offsets.",
                    self.task.plugin_id,
                    status.code()
                );
            }
        }
        self.store_now().await;
    }

    /// Calls the plugin's flush on a blocking thread, since a sink that buffers writes its
    /// buffers there, which would hold up an async worker for the whole write.
    async fn call_flush(&self, partitions: &[FlushPartition]) -> SinkCallStatus {
        let plugin_id = self.task.plugin_id;
        let partitions = match postcard::to_allocvec(partitions) {
            Ok(partitions) => partitions,
            Err(error) => {
                error!(
                    "Failed to serialize the partitions of a flush for sink connector with ID: {plugin_id}. {error}"
                );
                return SinkCallStatus::PermanentFailure;
            }
        };
        let flush = self.delivery.flush;
        let topic_meta = self.task.topic_meta.clone();
        match tokio::task::spawn_blocking(move || {
            flush(
                plugin_id,
                topic_meta.as_ptr(),
                topic_meta.len(),
                partitions.as_ptr(),
                partitions.len(),
            )
        })
        .await
        {
            Ok(status) => SinkCallStatus::from(status),
            Err(error) => {
                error!("The flush of sink connector with ID: {plugin_id} did not finish. {error}");
                SinkCallStatus::PermanentFailure
            }
        }
    }
}

/// A store refusal whose checkpoint can no longer be stored: its history, group, or resource
/// is gone. `ConsumerGroupPartitionNotOwned` is excluded because a store after a session loss
/// can arrive before the client rejoins the group and keeps the partition in the same
/// generation, so it is retried until the rejoin succeeds or the generation changes.
const fn store_stale(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::InvalidCommand
            | IggyError::HistoryUnavailable
            | IggyError::ConsumerGroupMemberNotFound(..)
            | IggyError::ConsumerGroupIdNotFound(..)
            | IggyError::ConsumerGroupNameNotFound(..)
            | IggyError::PartitionNotFound(..)
            | IggyError::StreamIdNotFound(..)
            | IggyError::StreamNameNotFound(..)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..)
    )
}

/// A lasting store refusal that no retry clears while this member owns the partition, so the
/// delivery stops with an error instead of pausing the topic indefinitely.
const fn store_stops_delivery(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::TooManyConsumerOffsets
            | IggyError::Unauthorized
            | IggyError::FeatureUnavailable
            | IggyError::InvalidOffset(..)
            | IggyError::InvalidCredentials
            | IggyError::InvalidConfiguration
            | IggyError::InvalidFormat
            | IggyError::InvalidIdentifier
            | IggyError::InvalidConsumerGroupId
            | IggyError::InvalidConsumerGroupName
            | IggyError::NotResolvedConsumer(..)
            | IggyError::ShadowStreamReadOnly
            | IggyError::UnsupportedCriticalOption(..)
            | IggyError::ReplyNeedsNewerProtocol
            | IggyError::EpochRoutesRequired
            | IggyError::RequestIdExhausted
            | IggyError::ClientShutdown
    )
}

/// Waits for the store in flight, or forever without one.
async fn store_finished(
    storing: &mut Option<JoinHandle<StoreOutcome>>,
) -> Result<StoreOutcome, JoinError> {
    let Some(handle) = storing.as_mut() else {
        return std::future::pending().await;
    };
    let outcome = handle.await;
    *storing = None;
    outcome
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use super::*;
    use crate::configs::connectors::SinkDeliveryConfig;
    use crate::metrics::{ConnectorType, Metrics, SinkLabels};
    use crate::sink::serialize_topic_metadata;
    use dashmap::DashMap;
    use futures::Stream;
    use iggy::prelude::{IggyMessageHeader, PartitionContext};
    use iggy_common::binary_deadline_in_force;
    use iggy_connector_sdk::transforms::{Transform, TransformType};
    use iggy_connector_sdk::{DecodedMessage, Error, RawMessages, Schema};
    use std::collections::VecDeque;
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Arc, LazyLock, Mutex};
    use std::task::{Context, Poll};

    static TEST_PLUGIN_ID: AtomicU32 = AtomicU32::new(u32::MAX / 4);

    /// Statuses the stub plugin returns for its next calls, keyed by plugin id. A call after
    /// they ran out succeeds.
    static CONSUME_STATUSES: LazyLock<DashMap<u32, VecDeque<i32>>> = LazyLock::new(DashMap::new);
    static FLUSH_STATUSES: LazyLock<DashMap<u32, VecDeque<i32>>> = LazyLock::new(DashMap::new);
    /// The offsets that one consume call carried, with the status it returned.
    type ConsumeCall = (Vec<u64>, i32);

    static CONSUMED: LazyLock<DashMap<u32, Vec<ConsumeCall>>> = LazyLock::new(DashMap::new);
    static FLUSHED: LazyLock<DashMap<u32, Vec<Vec<FlushPartition>>>> = LazyLock::new(DashMap::new);
    /// Partitions whose flushes the stub plugin fails transiently, with every partition that a
    /// failed call lists, keyed by plugin id.
    static FLUSH_REFUSED: LazyLock<DashMap<u32, Vec<u32>>> = LazyLock::new(DashMap::new);

    fn next_status(statuses: &DashMap<u32, VecDeque<i32>>, plugin_id: u32) -> i32 {
        statuses
            .get_mut(&plugin_id)
            .and_then(|mut statuses| statuses.pop_front())
            .unwrap_or(0)
    }

    #[expect(
        unsafe_code,
        reason = "The test callback borrows the runtime buffer only during this call"
    )]
    extern "C" fn scripted_consume(
        plugin_id: u32,
        _topic_meta_ptr: *const u8,
        _topic_meta_len: usize,
        _messages_meta_ptr: *const u8,
        _messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> i32 {
        let messages = unsafe { std::slice::from_raw_parts(messages_ptr, messages_len) };
        let raw = postcard::from_bytes::<RawMessages>(messages).expect("failed to deserialize");
        let status = next_status(&CONSUME_STATUSES, plugin_id);
        CONSUMED.entry(plugin_id).or_default().push((
            raw.messages.iter().map(|message| message.offset).collect(),
            status,
        ));
        status
    }

    #[expect(
        unsafe_code,
        reason = "The test callback borrows the runtime buffer only during this call"
    )]
    extern "C" fn scripted_flush(
        plugin_id: u32,
        _topic_meta_ptr: *const u8,
        _topic_meta_len: usize,
        partitions_ptr: *const u8,
        partitions_len: usize,
    ) -> i32 {
        let partitions = unsafe { std::slice::from_raw_parts(partitions_ptr, partitions_len) };
        let partitions = postcard::from_bytes::<Vec<FlushPartition>>(partitions)
            .expect("failed to deserialize the flushed partitions");
        let refused = FLUSH_REFUSED.get(&plugin_id).is_some_and(|refused| {
            partitions
                .iter()
                .any(|partition| refused.contains(&partition.partition_id))
        });
        FLUSHED.entry(plugin_id).or_default().push(partitions);
        if refused {
            return 1;
        }
        next_status(&FLUSH_STATUSES, plugin_id)
    }

    /// A topic whose partitions hold offsets from 0, read one partition after another. A seek
    /// moves the read position and starts a new generation of the partition, as the client
    /// does, so a message read again after a failure shows up twice.
    struct FakeLog {
        partitions: BTreeMap<u32, Vec<Vec<u8>>>,
        positions: BTreeMap<u32, usize>,
        errors: VecDeque<ReadError>,
        /// Errors that come once this many messages were read, in order.
        scheduled_errors: VecDeque<(usize, ReadError)>,
        read: usize,
        /// Reads take one message of each partition in turn instead of one partition after
        /// another.
        alternate: bool,
        last_read: Option<u32>,
        /// The partition head that the reads report instead of the last offset, so that a
        /// batch waits for more messages.
        head: Option<u64>,
        /// Reads wait instead of ending once every partition was read.
        endless: bool,
        /// Partitions that a rebalance moves to another member when they are sought.
        moved_on_seek: Vec<u32>,
        /// Partitions whose seeks fail.
        failing_seeks: Vec<u32>,
        /// Rebalances that move a partition to another member and back once the reads reach a
        /// position: the other member delivers up to the offset, stores it, and the reads go on
        /// after it in a new generation.
        reassignments: Vec<(u32, usize, u64)>,
        /// Rebalances that move a partition to another member and back right after its next
        /// seek, before any replay: the other member stores the offset, and the reads go on
        /// after it in a new generation.
        reassigned_on_seek: Vec<(u32, u64)>,
        /// Read counts after which the reader yields once to the other tasks before it goes
        /// on, as a read that waits for the network does.
        yields: VecDeque<usize>,
        /// The partition history that every message is read under. Its owner generation grows
        /// with the generation of the reads, which the fake reports as their generation.
        context: PartitionContext,
        generations: BTreeMap<u32, u64>,
        seeks: Vec<(u32, PollingStrategy)>,
        offsets: FakeOffsets,
    }

    /// Records the stored offsets, which a store from another task reaches through a clone.
    #[derive(Clone, Default)]
    struct FakeOffsets {
        commits: Arc<Mutex<Vec<(u32, u64)>>>,
        /// Failures the next stores return, in order. A store after they ran out succeeds.
        failures: Arc<Mutex<VecDeque<IggyError>>>,
        /// Failures of the next stores of one partition, before `failures`.
        partition_failures: Arc<Mutex<BTreeMap<u32, VecDeque<IggyError>>>>,
        /// Each store with when it was sent.
        attempts: Arc<Mutex<Vec<(u32, Instant)>>>,
        /// The binary operation deadline in force when each store ran.
        deadlines: Arc<Mutex<Vec<Option<Instant>>>>,
        /// The owner generation of the current reads of each partition. As the client does, a
        /// store of a checkpoint of an older one succeeds without storing.
        current: Arc<Mutex<BTreeMap<u32, u64>>>,
        /// When set, every store without a scripted failure sleeps until its deadline (or
        /// `BINARY_OPERATION_TIMEOUT` when none is set) and fails with `TransientNotCommitted`,
        /// standing in for an unreachable server.
        hang: Arc<AtomicBool>,
        /// Partitions whose generation advances right after their first failed store, standing in
        /// for a rebalance that moves the partition away while a store retries.
        advance_after_failure: Arc<Mutex<Vec<u32>>>,
        /// How long the reply to each store of a partition takes, standing in for a slow server.
        /// The store counts as sent, stale or not, before the wait.
        delays: Arc<Mutex<BTreeMap<u32, Duration>>>,
    }

    impl SinkOffsets for FakeOffsets {
        fn store(
            &self,
            checkpoint: Checkpoint,
        ) -> impl Future<Output = Result<(), IggyError>> + Send {
            let offsets = self.clone();
            async move {
                let partition_id = checkpoint.partition_id();
                let deadline = binary_deadline_in_force();
                offsets
                    .deadlines
                    .lock()
                    .expect("the deadlines were poisoned")
                    .push(deadline);
                offsets
                    .attempts
                    .lock()
                    .expect("the attempts were poisoned")
                    .push((partition_id, Instant::now()));
                let stale = offsets
                    .current
                    .lock()
                    .expect("the generations were poisoned")
                    .get(&partition_id)
                    .is_some_and(|&current| checkpoint.context().owner_generation < current);
                let delay = offsets
                    .delays
                    .lock()
                    .expect("the delays were poisoned")
                    .get(&partition_id)
                    .copied();
                if let Some(delay) = delay {
                    sleep(delay).await;
                }
                if stale {
                    return Ok(());
                }
                let failure = offsets
                    .partition_failures
                    .lock()
                    .expect("the failures were poisoned")
                    .get_mut(&partition_id)
                    .and_then(VecDeque::pop_front)
                    .or_else(|| {
                        offsets
                            .failures
                            .lock()
                            .expect("the failures were poisoned")
                            .pop_front()
                    });
                if let Some(error) = failure {
                    let mut advancing = offsets
                        .advance_after_failure
                        .lock()
                        .expect("the advancing partitions were poisoned");
                    if let Some(pos) = advancing.iter().position(|&p| p == partition_id) {
                        advancing.remove(pos);
                        drop(advancing);
                        let mut current = offsets
                            .current
                            .lock()
                            .expect("the generations were poisoned");
                        let next = checkpoint.context().owner_generation + 1;
                        current.insert(partition_id, next);
                    }
                    return Err(error);
                }
                if offsets.hang.load(Ordering::SeqCst) {
                    let until =
                        deadline.unwrap_or_else(|| Instant::now() + BINARY_OPERATION_TIMEOUT);
                    sleep_until(until).await;
                    return Err(IggyError::TransientNotCommitted);
                }
                offsets
                    .commits
                    .lock()
                    .expect("the commits were poisoned")
                    .push((partition_id, checkpoint.offset()));
                Ok(())
            }
        }
    }

    impl FakeLog {
        fn new(partitions: &[(u32, Vec<&[u8]>)]) -> Self {
            Self {
                partitions: partitions
                    .iter()
                    .map(|(partition_id, payloads)| {
                        (
                            *partition_id,
                            payloads.iter().map(|payload| payload.to_vec()).collect(),
                        )
                    })
                    .collect(),
                positions: BTreeMap::new(),
                errors: VecDeque::new(),
                scheduled_errors: VecDeque::new(),
                read: 0,
                alternate: false,
                last_read: None,
                head: None,
                endless: false,
                moved_on_seek: Vec::new(),
                failing_seeks: Vec::new(),
                reassignments: Vec::new(),
                reassigned_on_seek: Vec::new(),
                yields: VecDeque::new(),
                context: PartitionContext::default(),
                generations: BTreeMap::new(),
                seeks: Vec::new(),
                offsets: FakeOffsets::default(),
            }
        }

        /// `count` valid JSON messages for each listed partition.
        fn json(partitions: &[(u32, usize)]) -> Self {
            let payloads: Vec<(u32, Vec<&[u8]>)> = partitions
                .iter()
                .map(|&(partition_id, count)| (partition_id, vec![&br#"{"id":1}"#[..]; count]))
                .collect();
            Self::new(&payloads)
        }

        /// The stored offsets, in the order of their stores.
        fn commits(&self) -> Vec<(u32, u64)> {
            self.offsets
                .commits
                .lock()
                .expect("the commits were poisoned")
                .clone()
        }

        fn fail_stores(&self, failures: impl IntoIterator<Item = IggyError>) {
            self.offsets
                .failures
                .lock()
                .expect("the failures were poisoned")
                .extend(failures);
        }

        fn fail_stores_of(&self, partition_id: u32, failures: impl IntoIterator<Item = IggyError>) {
            self.offsets
                .partition_failures
                .lock()
                .expect("the failures were poisoned")
                .entry(partition_id)
                .or_default()
                .extend(failures);
        }

        /// When the stores of `partition_id` were sent.
        fn store_attempts(&self, partition_id: u32) -> Vec<Instant> {
            self.offsets
                .attempts
                .lock()
                .expect("the attempts were poisoned")
                .iter()
                .filter(|&&(partition, _)| partition == partition_id)
                .map(|&(_, at)| at)
                .collect()
        }

        /// The context of the current reads of `partition_id`.
        fn context_of(&self, partition_id: u32) -> PartitionContext {
            PartitionContext {
                owner_generation: self.context.owner_generation
                    + self.generations.get(&partition_id).copied().unwrap_or(0),
                ..self.context
            }
        }

        /// Starts a new generation of the reads of `partition_id`.
        fn next_generation(&mut self, partition_id: u32) {
            *self.generations.entry(partition_id).or_default() += 1;
            let owner_generation = self.context_of(partition_id).owner_generation;
            self.offsets
                .current
                .lock()
                .expect("the generations were poisoned")
                .insert(partition_id, owner_generation);
        }

        /// The partitions in the order the next read tries them.
        fn read_order(&self) -> Vec<u32> {
            let mut order: Vec<u32> = self.partitions.keys().copied().collect();
            if self.alternate
                && let Some(last) = self.last_read
            {
                let after = order.iter().position(|&partition| partition > last);
                order.rotate_left(after.unwrap_or(0));
            }
            order
        }

        fn stored(&self, partition_id: u32) -> Option<u64> {
            self.commits()
                .into_iter()
                .rev()
                .find(|&(partition, _)| partition == partition_id)
                .map(|(_, offset)| offset)
        }
    }

    impl Stream for FakeLog {
        type Item = Result<ReceivedMessage, ReadError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(error) = self.errors.pop_front() {
                return Poll::Ready(Some(Err(error)));
            }
            if self
                .scheduled_errors
                .front()
                .is_some_and(|&(after, _)| after <= self.read)
                && let Some((_, error)) = self.scheduled_errors.pop_front()
            {
                return Poll::Ready(Some(Err(error)));
            }
            if self.yields.front().is_some_and(|&after| after <= self.read) {
                let _: Option<_> = self.yields.pop_front();
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let log = &mut *self;
            for partition_id in log.read_order() {
                let mut position = log.positions.get(&partition_id).copied().unwrap_or(0);
                if let Some(index) = log
                    .reassignments
                    .iter()
                    .position(|&(partition, at, _)| partition == partition_id && at == position)
                {
                    let (_, _, stored) = log.reassignments.remove(index);
                    log.offsets
                        .commits
                        .lock()
                        .expect("the commits were poisoned")
                        .push((partition_id, stored));
                    position = usize::try_from(stored).unwrap() + 1;
                    log.next_generation(partition_id);
                }
                let payloads = &log.partitions[&partition_id];
                let Some(payload) = payloads.get(position) else {
                    log.positions.insert(partition_id, position);
                    continue;
                };
                let offset = position as u64;
                let head = log.head.unwrap_or(payloads.len() as u64 - 1);
                let received = ReceivedMessage::new(
                    message(offset, payload),
                    head,
                    partition_id,
                    log.context_of(partition_id),
                );
                log.positions.insert(partition_id, position + 1);
                log.read += 1;
                log.last_read = Some(partition_id);
                return Poll::Ready(Some(Ok(received)));
            }
            if log.endless {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        }
    }

    impl SinkMessages for FakeLog {
        type Offsets = FakeOffsets;

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "The in-memory reader completes the asynchronous consumer operation immediately"
        )]
        async fn abandon_operation(&mut self, _operation: u64) -> Result<(), IggyError> {
            Ok(())
        }

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "The in-memory reader completes the asynchronous consumer operation immediately"
        )]
        async fn seek(
            &mut self,
            partition_id: u32,
            start: PollingStrategy,
        ) -> Result<(), IggyError> {
            self.seeks.push((partition_id, start));
            if self.moved_on_seek.contains(&partition_id) {
                self.partitions.remove(&partition_id);
                return Err(IggyError::InvalidCommand);
            }
            if self.failing_seeks.contains(&partition_id) {
                return Err(IggyError::Disconnected);
            }
            self.next_generation(partition_id);
            let position = match start.kind {
                PollingKind::Offset => start.value,
                PollingKind::Timestamp
                | PollingKind::First
                | PollingKind::Last
                | PollingKind::Next => self.stored(partition_id).map_or(0, |stored| stored + 1),
            };
            self.positions
                .insert(partition_id, usize::try_from(position).unwrap());
            if let Some(index) = self
                .reassigned_on_seek
                .iter()
                .position(|&(partition, _)| partition == partition_id)
            {
                let (_, stored) = self.reassigned_on_seek.remove(index);
                self.offsets
                    .commits
                    .lock()
                    .expect("the commits were poisoned")
                    .push((partition_id, stored));
                self.next_generation(partition_id);
                self.positions
                    .insert(partition_id, usize::try_from(stored).unwrap() + 1);
            }
            Ok(())
        }

        fn offsets(&self) -> FakeOffsets {
            self.offsets.clone()
        }

        fn generation(&self, checkpoint: &Checkpoint) -> Option<u64> {
            Some(checkpoint.context().owner_generation)
        }
    }

    fn message(offset: u64, payload: &[u8]) -> IggyMessage {
        IggyMessage {
            header: IggyMessageHeader {
                checksum: 0,
                id: u128::from(offset) + 1,
                offset,
                timestamp: 0,
                origin_timestamp: 0,
                user_headers_length: 0,
                payload_length: u32::try_from(payload.len()).unwrap(),
                reserved: 0,
            },
            payload: payload.to_vec().into(),
            user_headers: None,
        }
    }

    /// Drops every message, standing in for a filter that matches the whole batch.
    struct DroppingTransform;

    impl Transform for DroppingTransform {
        fn r#type(&self) -> TransformType {
            TransformType::FilterFields
        }

        fn transform(
            &self,
            _metadata: &TopicMetadata,
            _message: DecodedMessage,
        ) -> Result<Option<DecodedMessage>, Error> {
            Ok(None)
        }
    }

    /// Fails the message at `offset`, standing in for a transform that cannot handle it.
    struct FailingTransform {
        offset: u64,
    }

    impl Transform for FailingTransform {
        fn r#type(&self) -> TransformType {
            TransformType::UpdateFields
        }

        fn transform(
            &self,
            _metadata: &TopicMetadata,
            message: DecodedMessage,
        ) -> Result<Option<DecodedMessage>, Error> {
            if message.offset == Some(self.offset) {
                return Err(Error::InvalidRecordValue("cannot transform".to_owned()));
            }
            Ok(Some(message))
        }
    }

    /// Clears the checksum of the message at `offset`, which then fails to serialize for the
    /// plugin.
    struct ClearingTransform {
        offset: u64,
    }

    impl Transform for ClearingTransform {
        fn r#type(&self) -> TransformType {
            TransformType::DeleteFields
        }

        fn transform(
            &self,
            _metadata: &TopicMetadata,
            mut message: DecodedMessage,
        ) -> Result<Option<DecodedMessage>, Error> {
            if message.offset == Some(self.offset) {
                message.checksum = None;
            }
            Ok(Some(message))
        }
    }

    fn test_options() -> DeliveryOptions {
        DeliveryOptions {
            retry_max_attempts: None,
            retry_initial_backoff: Duration::from_millis(1),
            retry_max_backoff: Duration::from_millis(1),
            flush_interval: None,
            flush_max_messages: 10_000,
            invalid_messages: InvalidMessages::Stop,
        }
    }

    fn test_delivery() -> Delivery {
        delivery(test_options())
    }

    fn delivery(options: DeliveryOptions) -> Delivery {
        Delivery {
            flush: scripted_flush,
            options,
        }
    }

    /// Where a retry reads `partition_id` again after the stored offset, under the history of
    /// the log.
    fn resume_at(partition_id: u32, context: PartitionContext) -> PollingStrategy {
        PollingStrategy::continuation(partition_id, PollingKind::Next, 0, context)
    }

    /// A plugin id with the given scripted statuses.
    fn plugin(consume_statuses: &[i32], flush_statuses: &[i32]) -> u32 {
        let plugin_id = TEST_PLUGIN_ID.fetch_add(1, Ordering::Relaxed);
        CONSUME_STATUSES.insert(plugin_id, consume_statuses.iter().copied().collect());
        FLUSH_STATUSES.insert(plugin_id, flush_statuses.iter().copied().collect());
        plugin_id
    }

    async fn deliver(
        plugin_id: u32,
        log: &mut FakeLog,
        delivery: Delivery,
        transforms: Vec<Arc<dyn Transform>>,
        batch_size: u32,
        shutdown_rx: watch::Receiver<()>,
    ) -> Result<(), RuntimeError> {
        deliver_with_metrics(
            plugin_id,
            log,
            delivery,
            transforms,
            batch_size,
            shutdown_rx,
        )
        .await
        .0
    }

    async fn deliver_with_metrics(
        plugin_id: u32,
        log: &mut FakeLog,
        delivery: Delivery,
        transforms: Vec<Arc<dyn Transform>>,
        batch_size: u32,
        shutdown_rx: watch::Receiver<()>,
    ) -> (Result<(), RuntimeError>, Arc<Metrics>) {
        let topic_metadata = TopicMetadata {
            stream: "test_stream".to_owned(),
            topic: "test_topic".to_owned(),
        };
        let metrics = Arc::new(Metrics::init());
        let task = SinkTask {
            plugin_id,
            plugin_key: "test_sink".to_owned(),
            consume: scripted_consume,
            decoder: Schema::Json.decoder(),
            batch_size: batch_size as usize,
            transforms,
            topic_meta: serialize_topic_metadata(plugin_id, &topic_metadata)
                .expect("the topic metadata should serialize"),
            topic_metadata,
            verbose: false,
            benchmark: false,
            metrics: metrics.clone(),
            labels: Arc::new(SinkLabels::new("test_sink")),
        };
        let result = deliver_messages(&task, delivery, log, shutdown_rx).await;
        (result, metrics)
    }

    /// Runs the delivery until the log is read, with no shutdown.
    async fn deliver_all(
        plugin_id: u32,
        log: &mut FakeLog,
        delivery: Delivery,
    ) -> Result<(), RuntimeError> {
        deliver_with(plugin_id, log, delivery, Vec::new()).await
    }

    /// Runs the delivery through `transforms` until the log is read.
    async fn deliver_with(
        plugin_id: u32,
        log: &mut FakeLog,
        delivery: Delivery,
        transforms: Vec<Arc<dyn Transform>>,
    ) -> Result<(), RuntimeError> {
        let (_shutdown, shutdown_rx) = watch::channel(());
        deliver(
            plugin_id,
            log,
            delivery,
            transforms,
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
    }

    /// Larger than any log here, so a batch ends at its partition head.
    const BATCH_SIZE: u32 = 16;

    fn consumed(plugin_id: u32) -> Vec<ConsumeCall> {
        CONSUMED
            .remove(&plugin_id)
            .map_or_default(|(_, calls)| calls)
    }

    fn flushed(plugin_id: u32) -> Vec<Vec<FlushPartition>> {
        FLUSHED
            .remove(&plugin_id)
            .map_or_default(|(_, calls)| calls)
    }

    fn stopped_partitions(result: Result<(), RuntimeError>) -> Vec<u32> {
        stopped(result).0
    }

    fn stopped(result: Result<(), RuntimeError>) -> (Vec<u32>, String) {
        match result {
            Err(RuntimeError::DeliveryStopped {
                stream,
                topic,
                partitions,
                reason,
            }) => {
                assert_eq!(
                    (stream.as_str(), topic.as_str()),
                    ("test_stream", "test_topic")
                );
                (partitions, reason)
            }
            other => panic!("expected the delivery to stop, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn given_accepted_batches_when_flushed_should_store_the_last_offset_of_each_partition() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3), (1, 4)]);

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the delivery should succeed");

        assert_eq!(log.commits(), vec![(0, 2), (1, 3)]);
        assert_eq!(
            consumed(plugin_id),
            vec![(vec![0, 1, 2], 0), (vec![0, 1, 2, 3], 0)]
        );
        assert_eq!(log.seeks, [] as [(u32, iggy_common::PollingStrategy); 0]);
    }

    #[tokio::test]
    async fn given_a_transient_consume_failure_when_retried_should_deliver_the_batch_again() {
        let plugin_id = plugin(&[1], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the retry should deliver the batch");

        assert_eq!(
            log.seeks,
            vec![(0, resume_at(0, PartitionContext::default()))]
        );
        assert_eq!(
            consumed(plugin_id),
            vec![(vec![0, 1, 2], 1), (vec![0, 1, 2], 0)]
        );
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test]
    async fn given_a_permanent_consume_failure_when_delivered_should_stop_without_storing() {
        let plugin_id = plugin(&[2], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
        assert!(log.seeks.is_empty(), "a permanent failure is not retried");
    }

    #[tokio::test]
    async fn given_transient_failures_past_the_attempt_limit_when_delivered_should_stop() {
        let plugin_id = plugin(&[1, 1, 1], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert_eq!(consumed(plugin_id).len(), 2, "two attempts in total");
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_failed_flush_when_retried_should_deliver_the_unflushed_messages_again() {
        let plugin_id = plugin(&[], &[1]);
        let mut log = FakeLog::json(&[(0, 3)]);

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the retry should deliver the batch");

        assert_eq!(
            log.seeks,
            vec![(0, resume_at(0, PartitionContext::default()))]
        );
        assert_eq!(consumed(plugin_id).len(), 2);
        assert_eq!(flushed(plugin_id).len(), 2);
        assert_eq!(
            log.commits(),
            vec![(0, 2)],
            "stored only after the flush passed"
        );
    }

    #[tokio::test]
    async fn given_a_failure_in_one_partition_when_another_was_flushed_should_keep_its_offset() {
        // Partition 0 is read first and flushed before partition 1 fails for good.
        let plugin_id = plugin(&[0, 2], &[]);
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        assert_eq!(stopped_partitions(result), [1]);
        assert_eq!(log.commits(), vec![(0, 1)]);
    }

    #[tokio::test]
    async fn given_a_store_that_fails_when_delivering_should_store_the_offset_later() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.fail_stores([IggyError::OperationUncertain(7)]);

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the delivery should succeed");

        assert_eq!(log.commits(), vec![(0, 2)]);
        assert_eq!(
            consumed(plugin_id).len(),
            1,
            "a failed store sends nothing again"
        );
    }

    #[tokio::test]
    async fn given_a_batch_that_a_transform_filtered_when_delivered_should_store_past_it() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        let (_shutdown, shutdown_rx) = watch::channel(());

        deliver(
            plugin_id,
            &mut log,
            test_delivery(),
            vec![Arc::new(DroppingTransform)],
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("the delivery should succeed");

        assert_eq!(consumed(plugin_id), vec![(Vec::new(), 0)]);
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test]
    async fn given_a_message_that_does_not_decode_when_invalid_messages_stop_should_stop_before_it()
    {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::new(&[(0, vec![br#"{"id":1}"#, b"{not json", br#"{"id":3}"#])]);

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert!(
            consumed(plugin_id).is_empty(),
            "nothing of the batch reaches the sink"
        );
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_message_that_does_not_decode_when_invalid_messages_skip_should_store_past_it()
    {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::new(&[(0, vec![br#"{"id":1}"#, b"{not json", br#"{"id":3}"#])]);
        let delivery = delivery(DeliveryOptions {
            invalid_messages: InvalidMessages::Skip,
            ..test_options()
        });

        deliver_all(plugin_id, &mut log, delivery)
            .await
            .expect("the delivery should skip the message");

        assert_eq!(consumed(plugin_id), vec![(vec![0, 2], 0)]);
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test]
    async fn given_a_partition_with_a_new_history_when_read_should_stop_instead_of_skipping() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.errors
            .push_back(ReadError::new(Some(0), IggyError::HistoryUnavailable));

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert!(log.seeks.is_empty(), "no seek to the next message");
    }

    #[tokio::test]
    async fn given_a_failed_read_from_tiered_storage_when_read_should_stop_instead_of_resuming() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        // The reader fails the same way after every seek.
        for _ in 0..3 {
            log.errors
                .push_back(ReadError::new(Some(0), IggyError::TieredReadFailed));
        }

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(reason.contains("tiered storage"), "{reason}");
        assert!(log.seeks.is_empty(), "no seek polls the partition again");
    }

    #[tokio::test]
    async fn given_accepted_messages_when_shutdown_arrives_should_flush_and_store_them() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.endless = true;
        let delivery = delivery(DeliveryOptions {
            // Longer than the test, so only the stop flushes.
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });
        let (shutdown, shutdown_rx) = watch::channel(());
        // The log is read at once, then the reads wait, so the stop finds the batch accepted.
        let stop = tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
        });

        deliver(
            plugin_id,
            &mut log,
            delivery,
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("the delivery should stop cleanly");
        stop.await.expect("the stop task should finish");

        assert_eq!(
            flushed(plugin_id),
            vec![vec![FlushPartition {
                partition_id: 0,
                offset: 2
            }]]
        );
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test]
    async fn given_a_flush_that_fails_at_shutdown_when_stopping_should_store_nothing() {
        let plugin_id = plugin(&[], &[1]);
        let mut log = FakeLog::json(&[(0, 3)]);
        let delivery = delivery(DeliveryOptions {
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });

        deliver_all(plugin_id, &mut log, delivery)
            .await
            .expect("a failed final flush still stops cleanly");

        assert_eq!(flushed(plugin_id).len(), 1);
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_flush_interval_when_a_partition_reaches_the_message_cap_should_flush_at_once()
    {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 6)]);
        let delivery = delivery(DeliveryOptions {
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 4,
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());

        // Batches of two: the cap flushes after the second, the end of the log after the third.
        deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
            .await
            .expect("the delivery should succeed");

        assert_eq!(
            flushed(plugin_id),
            vec![
                vec![FlushPartition {
                    partition_id: 0,
                    offset: 3
                }],
                vec![FlushPartition {
                    partition_id: 0,
                    offset: 5
                }],
            ]
        );
        assert_eq!(log.commits(), vec![(0, 3), (0, 5)]);
    }

    #[tokio::test]
    async fn given_a_transform_failure_when_invalid_messages_stop_should_stop_before_the_message() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);

        let result = deliver_with(
            plugin_id,
            &mut log,
            test_delivery(),
            vec![Arc::new(FailingTransform { offset: 1 })],
        )
        .await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(reason.contains("offset: 1"), "{reason}");
        assert!(
            consumed(plugin_id).is_empty(),
            "nothing of the batch reaches the sink"
        );
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_transform_failure_when_invalid_messages_skip_should_store_past_the_message() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        let delivery = delivery(DeliveryOptions {
            invalid_messages: InvalidMessages::Skip,
            ..test_options()
        });

        deliver_with(
            plugin_id,
            &mut log,
            delivery,
            vec![Arc::new(FailingTransform { offset: 1 })],
        )
        .await
        .expect("the delivery should skip the message");

        assert_eq!(consumed(plugin_id), vec![(vec![0, 2], 0)]);
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test]
    async fn given_a_serialization_failure_when_invalid_messages_stop_should_stop_before_the_message()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);

        let result = deliver_with(
            plugin_id,
            &mut log,
            test_delivery(),
            vec![Arc::new(ClearingTransform { offset: 1 })],
        )
        .await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(reason.contains("offset: 1"), "{reason}");
        assert!(
            consumed(plugin_id).is_empty(),
            "nothing of the batch reaches the sink"
        );
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_serialization_failure_when_invalid_messages_skip_should_store_past_the_message()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        let delivery = delivery(DeliveryOptions {
            invalid_messages: InvalidMessages::Skip,
            ..test_options()
        });

        deliver_with(
            plugin_id,
            &mut log,
            delivery,
            vec![Arc::new(ClearingTransform { offset: 1 })],
        )
        .await
        .expect("the delivery should skip the message");

        assert_eq!(consumed(plugin_id), vec![(vec![0, 2], 0)]);
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test]
    async fn given_a_flush_refused_because_its_instance_closed_when_delivered_should_store_nothing()
    {
        // `-1` is what a plugin returns for an instance that is no longer open.
        let plugin_id = plugin(&[], &[-1]);
        let mut log = FakeLog::json(&[(0, 3)]);

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert!(
            log.commits().is_empty(),
            "a stale completion stores no offset"
        );
        assert!(log.seeks.is_empty(), "a closed instance is not retried");
    }

    #[tokio::test]
    async fn given_a_partition_moved_to_another_member_when_retrying_should_store_nothing_for_it() {
        // Partition 0 is delivered, then partition 1 fails and moves away before its retry.
        let plugin_id = plugin(&[0, 1], &[]);
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);
        log.moved_on_seek = vec![1];

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("a moved partition does not stop the delivery");

        assert_eq!(
            log.seeks,
            vec![(1, resume_at(1, PartitionContext::default()))]
        );
        assert_eq!(
            log.commits(),
            vec![(0, 1)],
            "nothing is stored for the moved partition"
        );
    }

    #[tokio::test]
    async fn given_a_transient_failure_when_reading_again_should_keep_the_partition_history() {
        let plugin_id = plugin(&[1], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.context = PartitionContext {
            incarnation: 7,
            owner_generation: 3,
            metadata_op: 11,
        };

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the retry should deliver the batch");

        assert_eq!(log.seeks, vec![(0, resume_at(0, log.context))]);
    }

    #[tokio::test]
    async fn given_one_transient_failure_in_each_of_two_partitions_when_each_recovers_should_not_stop()
     {
        // Partition 0 fails once and recovers, then partition 1 does the same, with no flush
        // in between.
        let plugin_id = plugin(&[1, 0, 1, 0], &[]);
        let mut log = FakeLog::json(&[(0, 2), (1, 2)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });

        deliver_all(plugin_id, &mut log, delivery)
            .await
            .expect("each failed call recovered within its attempts");

        assert_eq!(log.commits(), vec![(0, 1), (1, 1)]);
    }

    #[tokio::test]
    async fn given_a_partition_that_fails_again_after_a_flush_proved_the_failed_message_should_count_anew()
     {
        // The batch of offsets 0 and 1 fails, goes again and is flushed. The batch of offsets
        // 2 and 3 then fails once.
        let plugin_id = plugin(&[1, 0, 1, 0], &[]);
        let mut log = FakeLog::json(&[(0, 4)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());

        deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
            .await
            .expect("each failed call recovered within its attempts");

        assert_eq!(log.commits(), vec![(0, 1), (0, 3)]);
    }

    #[tokio::test]
    async fn given_a_consume_failure_and_then_a_flush_failure_when_delivered_should_count_both_against_the_limit()
     {
        // The batch fails in `consume`, goes again, and its flush fails.
        let plugin_id = plugin(&[1, 0], &[1]);
        let mut log = FakeLog::json(&[(0, 3)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(reason.contains("after 2 attempts"), "{reason}");
        assert_eq!(consumed(plugin_id).len(), 2);
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_replay_that_fails_before_a_failed_batch_when_it_recovers_should_keep_counting_the_failed_batch()
     {
        // Offsets 0 and 1 are accepted and offsets 2 and 3 fail. The replay of offsets 0 and 1
        // fails once and then succeeds, and offsets 2 and 3 fail again.
        let plugin_id = plugin(&[0, 1, 1, 0, 1], &[]);
        let mut log = FakeLog::json(&[(0, 4)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(3),
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());

        let result = deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx).await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(reason.contains("after 3 attempts"), "{reason}");
        assert_eq!(
            consumed(plugin_id).len(),
            5,
            "the third failed call stops the topic"
        );
    }

    #[tokio::test]
    async fn given_a_batch_that_keeps_failing_behind_accepted_messages_when_retried_should_stop() {
        // Offsets 0 and 1 are accepted, then offsets 2 and 3 fail. Each retry hands over
        // offsets 0 and 1 again, which succeed without delivering the failed message.
        let plugin_id = plugin(&[0, 1, 0, 1], &[]);
        let mut log = FakeLog::json(&[(0, 4)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());

        let result = deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert_eq!(
            consumed(plugin_id).len(),
            4,
            "two attempts of offsets 2 and 3"
        );
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_failed_flush_when_a_seek_of_its_retry_fails_should_not_flush_its_partitions_again()
     {
        let plugin_id = plugin(&[], &[1]);
        // Partition 1 reaches the cap and flushes both partitions, and the flush fails.
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);
        log.failing_seeks = vec![0];
        let delivery = delivery(DeliveryOptions {
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 3,
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        assert_eq!(stopped_partitions(result), [0]);
        assert_eq!(
            flushed(plugin_id).len(),
            1,
            "the failed flush may have dropped partition 1 too"
        );
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_permanent_failure_when_another_partition_holds_accepted_messages_should_flush_and_store_it()
     {
        let plugin_id = plugin(&[0, 2], &[]);
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);
        let delivery = delivery(DeliveryOptions {
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        assert_eq!(stopped_partitions(result), [1]);
        assert_eq!(
            flushed(plugin_id),
            vec![vec![FlushPartition {
                partition_id: 0,
                offset: 1
            }]],
            "only the partition that did not fail flushes"
        );
        assert_eq!(log.commits(), vec![(0, 1)]);
    }

    #[tokio::test]
    async fn given_a_flush_that_fails_for_good_when_it_covered_two_partitions_should_name_both() {
        let plugin_id = plugin(&[], &[2]);
        // Partition 1 reaches the cap and flushes both partitions.
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);
        let delivery = delivery(DeliveryOptions {
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 3,
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0, 1]);
        assert!(reason.contains("[(0, 0), (1, 0)]"), "{reason}");
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test]
    async fn given_a_partition_whose_flushes_keep_failing_when_another_flushes_should_stop_at_the_attempt_limit()
     {
        let plugin_id = plugin(&[], &[]);
        FLUSH_REFUSED.insert(plugin_id, vec![1]);
        let mut log = FakeLog::json(&[(0, 10), (1, 10)]);
        log.alternate = true;
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(3),
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        assert_eq!(stopped_partitions(result), [1]);
        let refused = flushed(plugin_id)
            .into_iter()
            .filter(|partitions| {
                partitions
                    .iter()
                    .any(|partition| partition.partition_id == 1)
            })
            .count();
        assert_eq!(
            refused, 3,
            "the flushes of partition 0 do not reset the attempts of partition 1"
        );
    }

    #[tokio::test]
    async fn given_a_partition_that_failed_a_flush_and_moved_away_when_another_fails_once_should_retry_it()
     {
        // Partition 0 flushes, partition 1 fails its flush and moves away, then partition 0
        // fails its flush once.
        let plugin_id = plugin(&[], &[0, 1, 1]);
        let mut log = FakeLog::json(&[(0, 2), (1, 1)]);
        log.alternate = true;
        log.moved_on_seek = vec![1];
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            ..test_options()
        });

        deliver_all(plugin_id, &mut log, delivery)
            .await
            .expect("the first failure of partition 0 is its first attempt");

        assert_eq!(log.stored(0), Some(1));
    }

    #[tokio::test]
    async fn given_a_joint_flush_that_fails_for_one_partition_when_flushed_again_should_store_the_other()
     {
        let plugin_id = plugin(&[], &[]);
        FLUSH_REFUSED.insert(plugin_id, vec![1]);
        // Partition 1 reaches the cap and flushes both partitions, and every flush that lists
        // partition 1 fails.
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(3),
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 3,
            ..test_options()
        });

        let result = deliver_all(plugin_id, &mut log, delivery).await;

        assert_eq!(stopped_partitions(result), [1]);
        assert_eq!(
            log.commits(),
            vec![(0, 1)],
            "partition 0 flushes apart from partition 1 after their joint flush failed"
        );
    }

    #[tokio::test]
    async fn given_a_partition_assigned_again_when_its_retry_resumes_should_start_after_the_other_owner()
     {
        // Offsets 0 and 1 fail once and are accepted again. The partition then moves to
        // another member, which stores offset 4, and back. Offsets 5 and 6 fail once.
        let plugin_id = plugin(&[1, 0, 1, 0], &[]);
        let mut log = FakeLog::json(&[(1, 7)]);
        log.reassignments = vec![(1, 2, 4)];
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            flush_interval: Some(Duration::from_secs(3600)),
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());
        let first_context = log.context_of(1);

        deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
            .await
            .expect("a failure before the move does not count after it");

        let returned = PartitionContext {
            owner_generation: first_context.owner_generation + 2,
            ..first_context
        };
        assert_eq!(
            log.seeks,
            vec![
                (1, resume_at(1, first_context)),
                (1, resume_at(1, returned)),
            ],
            "the retry after the return starts at its first message"
        );
        assert_eq!(
            consumed(plugin_id),
            vec![
                (vec![0, 1], 1),
                (vec![0, 1], 0),
                (vec![5, 6], 1),
                (vec![5, 6], 0)
            ]
        );
        assert_eq!(
            log.commits(),
            vec![(1, 4), (1, 6)],
            "the stored offset never moves back"
        );
    }

    #[tokio::test]
    async fn given_a_partition_assigned_again_before_its_replay_when_a_new_batch_fails_should_count_anew()
     {
        // Offsets 0 and 1 fail their flush. Before their replay the partition moves to another
        // member, which stores offset 4, and back. Offsets 5 and 6 then fail once.
        let plugin_id = plugin(&[0, 1], &[1]);
        let mut log = FakeLog::json(&[(1, 7)]);
        log.reassigned_on_seek = vec![(1, 4)];
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());

        deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
            .await
            .expect("the failed flush before the move does not count after it");

        assert_eq!(
            consumed(plugin_id),
            vec![(vec![0, 1], 0), (vec![5, 6], 1), (vec![5, 6], 0)]
        );
        assert_eq!(log.commits(), vec![(1, 4), (1, 6)]);
    }

    #[tokio::test]
    async fn given_a_held_batch_when_its_partition_is_assigned_again_should_not_mix_the_generations()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(1, 8)]);
        // The head lies ahead, so the batch waits for more messages when the partition moves.
        log.head = Some(100);
        log.reassignments = vec![(1, 2, 4)];

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the delivery should succeed");

        assert_eq!(consumed(plugin_id), vec![(vec![5, 6, 7], 0)]);
        assert_eq!(log.commits(), vec![(1, 4), (1, 7)]);
    }

    #[tokio::test]
    async fn given_a_proven_offset_whose_stores_fail_when_a_retry_stops_for_good_should_store_it_first()
     {
        // Offsets 0 and 1 are flushed and their store fails twice. Offsets 2 and 3 fail once,
        // then for good.
        let plugin_id = plugin(&[0, 1, 2], &[]);
        let mut log = FakeLog::json(&[(0, 4)]);
        log.fail_stores([
            IggyError::TransientNotCommitted,
            IggyError::TransientNotCommitted,
        ]);
        let (_shutdown, shutdown_rx) = watch::channel(());

        let result = deliver(
            plugin_id,
            &mut log,
            test_delivery(),
            Vec::new(),
            2,
            shutdown_rx,
        )
        .await;

        assert_eq!(stopped_partitions(result), [0]);
        assert_eq!(
            log.commits(),
            vec![(0, 1)],
            "the flush proved offset 1, so a restart must not deliver it again"
        );
    }

    #[tokio::test]
    async fn given_a_shutdown_during_a_retry_backoff_when_stopping_should_store_the_proven_offset_without_a_seek()
     {
        let plugin_id = plugin(&[0, 1], &[]);
        let mut log = FakeLog::json(&[(0, 4)]);
        log.endless = true;
        log.fail_stores([IggyError::TransientNotCommitted]);
        let delivery = delivery(DeliveryOptions {
            retry_initial_backoff: Duration::from_secs(5),
            retry_max_backoff: Duration::from_secs(5),
            ..test_options()
        });
        let (shutdown, shutdown_rx) = watch::channel(());
        let stop = tokio::spawn(async move {
            sleep(Duration::from_millis(100)).await;
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            shutdown
        });

        deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
            .await
            .expect("a shutdown stops cleanly");
        let _shutdown = stop.await.expect("the stop task should finish");

        assert!(log.seeks.is_empty(), "no read follows the shutdown");
        assert_eq!(log.commits(), vec![(0, 1)]);
    }

    #[tokio::test]
    async fn given_a_last_batch_that_fails_transiently_when_the_reads_end_should_stop_without_a_retry()
     {
        let plugin_id = plugin(&[1], &[]);
        let mut log = FakeLog::json(&[(0, 2)]);
        // The head lies ahead, so the batch is still held when the reads end.
        log.head = Some(10);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(1),
            retry_initial_backoff: Duration::from_secs(5),
            retry_max_backoff: Duration::from_secs(5),
            ..test_options()
        });

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            deliver_all(plugin_id, &mut log, delivery),
        )
        .await
        .expect("the stop waits for no backoff");

        result.expect("a transient failure at the stop is left to the next start");
        assert!(log.seeks.is_empty(), "no read follows the stop");
        assert_eq!(consumed(plugin_id).len(), 1);
    }

    #[tokio::test]
    async fn given_a_proven_offset_whose_store_failed_when_the_reader_refuses_the_partition_should_store_it_before_the_seek()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.fail_stores([IggyError::TransientNotCommitted]);
        log.scheduled_errors
            .push_back((3, ReadError::new(Some(0), IggyError::Unauthorized)));

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the delivery should resume the partition");

        assert_eq!(log.commits(), vec![(0, 2)]);
        assert_eq!(
            consumed(plugin_id),
            vec![(vec![0, 1, 2], 0)],
            "the seek reads on after the stored offset"
        );
    }

    #[tokio::test]
    async fn given_a_flush_while_another_partition_stores_when_a_seek_collects_that_store_should_store_the_flush_on_an_idle_topic()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 2), (1, 2)]);
        log.endless = true;
        // Partition 1 flushes while the store of partition 0 runs, and the reader then refuses
        // partition 0, whose seek waits for that store.
        log.offsets
            .delays
            .lock()
            .expect("the delays were poisoned")
            .insert(0, Duration::from_millis(100));
        log.scheduled_errors
            .push_back((4, ReadError::new(Some(0), IggyError::Unauthorized)));
        let offsets = log.offsets();
        let (shutdown, shutdown_rx) = watch::channel(());
        let stored_before_stop = tokio::spawn(async move {
            sleep(Duration::from_millis(400)).await;
            let commits = offsets
                .commits
                .lock()
                .expect("the commits were poisoned")
                .clone();
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            (commits, shutdown)
        });

        deliver(
            plugin_id,
            &mut log,
            test_delivery(),
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("the delivery should stop cleanly");
        let (commits, _shutdown) = stored_before_stop
            .await
            .expect("the stop task should finish");

        assert!(
            commits.contains(&(1, 1)),
            "the idle topic must store the flushed offset of partition 1 before the stop, stored: {commits:?}"
        );
        assert_eq!(log.stored(0), Some(1));
    }

    #[tokio::test]
    async fn given_messages_before_an_undecodable_one_when_it_is_skipped_should_store_their_offset()
    {
        let undecodable = |offset| {
            let mut error = ReadError::new(Some(0), IggyError::CannotDecryptData);
            error.skip = Some(PollingStrategy::offset(offset + 1));
            error.offset = Some(offset);
            error
        };
        for flush_interval in [None, Some(Duration::from_secs(3600))] {
            let plugin_id = plugin(&[], &[]);
            let mut log = FakeLog::json(&[(0, 5)]);
            // Without a flush interval the batch waits for the head, with one the flush waits.
            if flush_interval.is_none() {
                log.head = Some(10);
            }
            log.scheduled_errors.push_back((5, undecodable(5)));
            let delivery = delivery(DeliveryOptions {
                invalid_messages: InvalidMessages::Skip,
                flush_interval,
                ..test_options()
            });

            deliver_all(plugin_id, &mut log, delivery)
                .await
                .expect("the delivery should skip the message");

            assert_eq!(consumed(plugin_id), vec![(vec![0, 1, 2, 3, 4], 0)]);
            assert_eq!(
                log.commits(),
                vec![(0, 4)],
                "the skip makes the checkpoints before it stale, flush interval: {flush_interval:?}"
            );
            assert_eq!(log.seeks, vec![(0, PollingStrategy::offset(6))]);
        }
    }

    #[tokio::test]
    async fn given_a_store_that_fails_when_a_flush_interval_is_set_should_not_flush_early() {
        let plugin_id = plugin(&[], &[]);
        // Partition 0 reaches the cap and flushes, and its stores fail for a while. Partition 1
        // holds accepted messages below the cap meanwhile.
        let mut log = FakeLog::json(&[(0, 3), (1, 1)]);
        log.endless = true;
        log.fail_stores_of(0, std::iter::repeat_n(IggyError::TransientNotCommitted, 3));
        let delivery = delivery(DeliveryOptions {
            retry_initial_backoff: Duration::from_millis(10),
            retry_max_backoff: Duration::from_millis(40),
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 3,
            ..test_options()
        });
        let (shutdown, shutdown_rx) = watch::channel(());
        let flushes_before_stop = tokio::spawn(async move {
            sleep(Duration::from_millis(300)).await;
            let flushes = FLUSHED.get(&plugin_id).map_or(0, |calls| calls.len());
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            (flushes, shutdown)
        });

        deliver(
            plugin_id,
            &mut log,
            delivery,
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("the delivery should stop cleanly");
        let (flushes, _shutdown) = flushes_before_stop
            .await
            .expect("the stop task should finish");

        assert_eq!(flushes, 1, "only the cap flushed before the stop");
        assert_eq!(
            log.stored(0),
            Some(2),
            "the store went through after its retries"
        );
        assert_eq!(log.store_attempts(0).len(), 4);
    }

    #[tokio::test]
    async fn given_a_store_that_keeps_failing_when_other_partitions_flush_should_retry_it_after_its_backoff()
     {
        const BACKOFF: Duration = Duration::from_millis(50);
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 1), (1, 40)]);
        log.endless = true;
        log.fail_stores_of(0, std::iter::repeat_n(IggyError::TransientNotCommitted, 2));
        let delivery = delivery(DeliveryOptions {
            retry_initial_backoff: BACKOFF,
            retry_max_backoff: Duration::from_secs(1),
            ..test_options()
        });
        let (shutdown, shutdown_rx) = watch::channel(());
        let stop = tokio::spawn(async move {
            sleep(Duration::from_millis(500)).await;
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            shutdown
        });

        // Batches of one message, each flushed and stored on its own.
        deliver(plugin_id, &mut log, delivery, Vec::new(), 1, shutdown_rx)
            .await
            .expect("the delivery should stop cleanly");
        let _shutdown = stop.await.expect("the stop task should finish");

        let attempts = log.store_attempts(0);
        assert_eq!(
            attempts.len(),
            3,
            "two failures, then the store that succeeds"
        );
        for pair in attempts.windows(2) {
            // The backoff draws within 20 percent of its target.
            assert!(
                pair[1] - pair[0] >= BACKOFF.mul_f64(0.8),
                "stores of partition 0 went out {:?} apart",
                pair[1] - pair[0]
            );
        }
        assert_eq!(log.stored(0), Some(0));
        assert_eq!(log.stored(1), Some(39));
    }

    #[test]
    fn given_delivery_settings_when_validated_should_refuse_zero_and_overlong_waits() {
        let valid = SinkDeliveryConfig {
            guarantee: DeliveryGuarantee::AtLeastOnce,
            ..SinkDeliveryConfig::default()
        };
        assert!(DeliveryOptions::try_from(&valid).is_ok());

        for invalid in [
            SinkDeliveryConfig {
                retry_initial_backoff: "0s".to_owned(),
                ..valid.clone()
            },
            SinkDeliveryConfig {
                flush_interval: Some("0s".to_owned()),
                ..valid.clone()
            },
            SinkDeliveryConfig {
                flush_interval: Some("100000y".to_owned()),
                ..valid.clone()
            },
            SinkDeliveryConfig {
                retry_initial_backoff: "25h".to_owned(),
                ..valid.clone()
            },
            SinkDeliveryConfig {
                retry_max_backoff: "100000y".to_owned(),
                ..valid
            },
        ] {
            assert!(
                matches!(
                    DeliveryOptions::try_from(&invalid),
                    Err(RuntimeError::InvalidConfiguration(_))
                ),
                "{invalid:?} must be refused"
            );
        }
    }

    #[tokio::test]
    async fn given_a_store_when_committed_should_enforce_the_client_deadline() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 2)]);

        deliver_all(plugin_id, &mut log, test_delivery())
            .await
            .expect("the delivery should succeed");

        let deadlines = log
            .offsets
            .deadlines
            .lock()
            .expect("the deadlines were poisoned")
            .clone();
        assert_eq!(deadlines.len(), 1);
        assert!(
            deadlines[0].is_some(),
            "every offset commit must run under a binary operation deadline"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_hung_stores_of_two_partitions_when_stopping_should_finish_within_one_deadline_without_retrying()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 1), (1, 1)]);
        log.endless = true;
        // Partition 0 fails immediately so its 1 s backoff becomes due while partition 1 hangs.
        log.fail_stores_of(0, [IggyError::TransientNotCommitted]);
        log.offsets.hang.store(true, Ordering::SeqCst);
        let delivery = delivery(DeliveryOptions {
            retry_initial_backoff: Duration::from_secs(1),
            retry_max_backoff: Duration::from_secs(30),
            ..test_options()
        });
        let (shutdown, shutdown_rx) = watch::channel(());
        let stop = tokio::spawn(async move {
            // Let partition 0 fail its first store and partition 1 enter its 30 s hung store.
            sleep(Duration::from_secs(2)).await;
            let stopped_at = Instant::now();
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            (stopped_at, shutdown)
        });

        let result = tokio::time::timeout(
            Duration::from_secs(60),
            deliver(plugin_id, &mut log, delivery, Vec::new(), 1, shutdown_rx),
        )
        .await
        .expect("shutdown with hung stores must not loop across partitions");
        result.expect("shutdown should finish cleanly");
        let (stopped_at, _shutdown) = stop.await.expect("the stop task should finish");
        let drain_elapsed = Instant::now().saturating_duration_since(stopped_at);
        assert!(
            drain_elapsed <= BINARY_OPERATION_TIMEOUT + Duration::from_secs(1),
            "final stores should finish within one shared deadline, took {drain_elapsed:?}"
        );
        assert_eq!(
            log.store_attempts(1).len(),
            1,
            "partition 1 should not be retried once the shared shutdown deadline is spent"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_two_unflushed_partitions_when_stopping_with_hung_server_should_share_one_final_store_deadline()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 1), (1, 1)]);
        log.offsets.hang.store(true, Ordering::SeqCst);
        let delivery = delivery(DeliveryOptions {
            flush_interval: Some(Duration::from_secs(3600)),
            retry_initial_backoff: Duration::from_secs(1),
            retry_max_backoff: Duration::from_secs(30),
            ..test_options()
        });
        let started = Instant::now();

        deliver_all(plugin_id, &mut log, delivery)
            .await
            .expect("shutdown should finish cleanly");

        let elapsed = started.elapsed();
        assert!(
            elapsed <= BINARY_OPERATION_TIMEOUT + Duration::from_secs(1),
            "both final stores should share one deadline instead of taking 60 s, took {elapsed:?}"
        );
        assert_eq!(log.store_attempts(0).len(), 1);
    }

    #[tokio::test]
    async fn given_not_owned_store_before_rejoin_when_retrying_should_store_the_offset() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.endless = true;
        log.fail_stores([IggyError::ConsumerGroupPartitionNotOwned(1, 0)]);
        let (shutdown, shutdown_rx) = watch::channel(());
        let stop = tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            shutdown
        });

        deliver(
            plugin_id,
            &mut log,
            test_delivery(),
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("the retry after rejoin should store the offset");
        let _shutdown = stop.await.expect("the stop task should finish");

        assert_eq!(
            log.commits(),
            vec![(0, 2)],
            "ConsumerGroupPartitionNotOwned must be retried so the flushed offset of an idle partition is not lost"
        );
        assert_eq!(log.store_attempts(0).len(), 2);
    }

    #[tokio::test]
    async fn given_not_owned_store_when_partition_generation_changes_should_stop_retrying_without_storing()
     {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.endless = true;
        log.fail_stores([IggyError::ConsumerGroupPartitionNotOwned(1, 0)]);
        log.offsets
            .advance_after_failure
            .lock()
            .expect("the advancing partitions were poisoned")
            .push(0);
        let (shutdown, shutdown_rx) = watch::channel(());
        let stop = tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            shutdown
        });

        deliver(
            plugin_id,
            &mut log,
            test_delivery(),
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("a generation change should end the store retries cleanly");
        let _shutdown = stop.await.expect("the stop task should finish");

        assert!(
            log.commits().is_empty(),
            "a stale generation must not store its offset"
        );
        assert_eq!(log.store_attempts(0).len(), 2);
    }

    #[tokio::test]
    async fn given_a_lasting_store_refusal_when_retrying_before_a_seek_should_stop_delivery_and_count_error()
     {
        // Offsets 0 and 1 flush and their store fails transiently once, then with a lasting
        // refusal while offsets 2 and 3 retry transiently and enter `store_before_seek`.
        let plugin_id = plugin(&[0, 1, 0], &[]);
        let mut log = FakeLog::json(&[(0, 4)]);
        log.fail_stores([
            IggyError::TransientNotCommitted,
            IggyError::TooManyConsumerOffsets,
        ]);
        let (_shutdown, shutdown_rx) = watch::channel(());

        let (result, metrics) = tokio::time::timeout(
            Duration::from_secs(5),
            deliver_with_metrics(
                plugin_id,
                &mut log,
                test_delivery(),
                Vec::new(),
                2,
                shutdown_rx,
            ),
        )
        .await
        .expect("a lasting store refusal must stop delivery instead of looping forever");

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(
            reason.contains("Consumer offset limit reached"),
            "unexpected stop reason: {reason}"
        );
        assert!(
            metrics.get_errors("test_sink", ConnectorType::Sink) >= 2,
            "failed stores must increment the errors metric, got: {}",
            metrics.get_errors("test_sink", ConnectorType::Sink)
        );
    }

    #[tokio::test]
    async fn given_a_lasting_store_refusal_after_flush_should_stop_delivery_and_count_error() {
        for refusal in [IggyError::TooManyConsumerOffsets, IggyError::Unauthorized] {
            let plugin_id = plugin(&[], &[]);
            let mut log = FakeLog::json(&[(0, 3)]);
            log.endless = true;
            log.fail_stores([refusal.clone()]);
            let (_shutdown, shutdown_rx) = watch::channel(());

            let (result, metrics) = tokio::time::timeout(
                Duration::from_secs(5),
                deliver_with_metrics(
                    plugin_id,
                    &mut log,
                    test_delivery(),
                    Vec::new(),
                    BATCH_SIZE,
                    shutdown_rx,
                ),
            )
            .await
            .expect("a lasting store refusal after flush must stop delivery");

            let (partitions, reason) = stopped(result);
            assert_eq!(partitions, [0], "{refusal:?}");
            assert!(
                reason.contains(&refusal.to_string()),
                "unexpected stop reason for {refusal:?}: {reason}"
            );
            assert_eq!(
                metrics.get_errors("test_sink", ConnectorType::Sink),
                1,
                "failed store must be counted once for {refusal:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_a_store_error_from_before_a_reassignment_when_it_arrives_should_count_it_and_store_the_new_offset()
     {
        for error in [
            IggyError::TooManyConsumerOffsets,
            IggyError::TransientNotCommitted,
        ] {
            // Offsets 0 and 1 flush, and their store waits for its reply while the partition
            // moves to another member, which stores offset 4, and back. Offsets 5 and 6 flush
            // before that store fails.
            let plugin_id = plugin(&[], &[]);
            let mut log = FakeLog::json(&[(1, 7)]);
            log.endless = true;
            log.yields = VecDeque::from([2]);
            log.reassignments = vec![(1, 2, 4)];
            log.fail_stores_of(1, [error.clone()]);
            log.offsets
                .delays
                .lock()
                .expect("the delays were poisoned")
                .insert(1, Duration::from_millis(100));
            let delivery = delivery(DeliveryOptions {
                retry_initial_backoff: Duration::from_secs(10),
                retry_max_backoff: Duration::from_secs(10),
                ..test_options()
            });
            let offsets = log.offsets();
            let (shutdown, shutdown_rx) = watch::channel(());
            let stored_before_stop = tokio::spawn(async move {
                sleep(Duration::from_millis(400)).await;
                let commits = offsets
                    .commits
                    .lock()
                    .expect("the commits were poisoned")
                    .clone();
                shutdown
                    .send(())
                    .expect("the delivery should hold a receiver");
                (commits, shutdown)
            });

            let (result, metrics) =
                deliver_with_metrics(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
                    .await;

            assert!(
                result.is_ok(),
                "a store error of the previous assignment must not stop the delivery, {error:?}: {result:?}"
            );
            let (commits, _shutdown) = stored_before_stop
                .await
                .expect("the stop task should finish");
            assert_eq!(
                commits,
                vec![(1, 4), (1, 6)],
                "the new assignment stores its first offset without a backoff, {error:?}"
            );
            assert_eq!(
                metrics.get_errors("test_sink", ConnectorType::Sink),
                1,
                "the failed store still counts, {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_a_transient_store_failure_when_retried_should_count_each_failed_store() {
        let plugin_id = plugin(&[], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.endless = true;
        log.fail_stores([
            IggyError::TransientNotCommitted,
            IggyError::TransientNotCommitted,
        ]);
        let (shutdown, shutdown_rx) = watch::channel(());
        let stop = tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            shutdown
        });

        let (result, metrics) = deliver_with_metrics(
            plugin_id,
            &mut log,
            test_delivery(),
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await;
        result.expect("the delivery should succeed after transient store retries");
        let _shutdown = stop.await.expect("the stop task should finish");

        assert_eq!(metrics.get_errors("test_sink", ConnectorType::Sink), 2);
        assert_eq!(log.commits(), vec![(0, 2)]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_store_retry_due_at_or_before_now_when_arming_timer_should_still_arm_it() {
        let plugin_id = plugin(&[], &[]);
        let topic_metadata = TopicMetadata {
            stream: "test_stream".to_owned(),
            topic: "test_topic".to_owned(),
        };
        let task = SinkTask {
            plugin_id,
            plugin_key: "test_sink".to_owned(),
            consume: scripted_consume,
            decoder: Schema::Json.decoder(),
            batch_size: BATCH_SIZE as usize,
            transforms: Vec::new(),
            topic_meta: serialize_topic_metadata(plugin_id, &topic_metadata)
                .expect("the topic metadata should serialize"),
            topic_metadata,
            verbose: false,
            benchmark: false,
            metrics: Arc::new(Metrics::init()),
            labels: Arc::new(SinkLabels::new("test_sink")),
        };
        let mut log = FakeLog::json(&[(0, 0)]);
        log.endless = true;
        let offsets = log.offsets();
        let (_shutdown, shutdown_rx) = watch::channel(());
        let mut deliverer = Deliverer {
            task: &task,
            delivery: test_delivery(),
            messages: &mut log,
            offsets,
            shutdown_rx,
            batch: None,
            next: None,
            partitions: BTreeMap::from([(
                0,
                PartitionProgress {
                    unstored: Some(Checkpoint::new(0, 0, PartitionContext::default())),
                    store_due: Some(Instant::now()),
                    ..PartitionProgress::default()
                },
            )]),
            retries: BTreeMap::new(),
            rewinds: 0,
            flush_due: None,
            flush_timer: Box::pin(sleep_until(Instant::now())),
            store_due: None,
            store_timer: Box::pin(sleep_until(Instant::now())),
            storing: None,
            stopping: false,
        };

        deliverer.arm_store_timer();

        assert!(
            deliverer.store_due.is_some(),
            "a due retry must stay armed when no store is active"
        );
        let event = tokio::time::timeout(Duration::from_millis(10), deliverer.next_event())
            .await
            .expect("an already-due store retry must wake immediately");
        assert!(matches!(event, Event::StoreDue));
    }

    #[tokio::test]
    async fn given_messages_in_the_same_batch_and_generation_when_added_should_skip_partition_lookup()
     {
        let plugin_id = plugin(&[], &[]);
        let topic_metadata = TopicMetadata {
            stream: "test_stream".to_owned(),
            topic: "test_topic".to_owned(),
        };
        let task = SinkTask {
            plugin_id,
            plugin_key: "test_sink".to_owned(),
            consume: scripted_consume,
            decoder: Schema::Json.decoder(),
            batch_size: BATCH_SIZE as usize,
            transforms: Vec::new(),
            topic_meta: serialize_topic_metadata(plugin_id, &topic_metadata)
                .expect("the topic metadata should serialize"),
            topic_metadata,
            verbose: false,
            benchmark: false,
            metrics: Arc::new(Metrics::init()),
            labels: Arc::new(SinkLabels::new("test_sink")),
        };
        let mut log = FakeLog::json(&[(0, 3)]);
        let offsets = log.offsets();
        let (_shutdown, shutdown_rx) = watch::channel(());
        let mut deliverer = Deliverer {
            task: &task,
            delivery: test_delivery(),
            messages: &mut log,
            offsets,
            shutdown_rx,
            batch: None,
            next: None,
            partitions: BTreeMap::new(),
            retries: BTreeMap::new(),
            rewinds: 0,
            flush_due: None,
            flush_timer: Box::pin(sleep_until(Instant::now())),
            store_due: None,
            store_timer: Box::pin(sleep_until(Instant::now())),
            storing: None,
            stopping: false,
        };
        let gen1 = PartitionContext {
            owner_generation: 1,
            ..PartitionContext::default()
        };
        let gen2 = PartitionContext {
            owner_generation: 2,
            ..PartitionContext::default()
        };

        deliverer.add(ReceivedMessage::new(
            message(0, br#"{"id":1}"#),
            10,
            0,
            gen1,
        ));
        assert_eq!(deliverer.partitions[&0].generation, Some(1));
        // Clear the entry to observe whether a same-generation message in the same batch re-inserts it.
        deliverer.partitions.remove(&0);

        deliverer.add(ReceivedMessage::new(
            message(1, br#"{"id":2}"#),
            10,
            0,
            gen1,
        ));
        assert!(
            !deliverer.partitions.contains_key(&0),
            "same-batch same-generation message should compare against batch.last instead of looking up the partition"
        );
        assert_eq!(
            deliverer
                .batch
                .as_ref()
                .expect("batch should hold both messages")
                .messages
                .len(),
            2
        );

        // A generation change mid-batch must still call `renew` and reset the batch.
        deliverer.partitions.insert(
            0,
            PartitionProgress {
                generation: Some(1),
                ..PartitionProgress::default()
            },
        );
        deliverer.add(ReceivedMessage::new(
            message(5, br#"{"id":3}"#),
            10,
            0,
            gen2,
        ));
        assert_eq!(deliverer.partitions[&0].generation, Some(2));
        assert_eq!(
            deliverer
                .batch
                .as_ref()
                .expect("batch should restart for the new generation")
                .messages
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn given_messages_before_a_failed_tiered_read_when_stopping_should_deliver_and_store_them()
     {
        for flush_interval in [None, Some(Duration::from_secs(3600))] {
            let plugin_id = plugin(&[], &[]);
            let mut log = FakeLog::json(&[(0, 5)]);
            // Without a flush interval the batch waits for the head; with one the flush waits.
            if flush_interval.is_none() {
                log.head = Some(10);
            }
            log.scheduled_errors
                .push_back((5, ReadError::new(Some(0), IggyError::TieredReadFailed)));
            let delivery = delivery(DeliveryOptions {
                flush_interval,
                ..test_options()
            });

            let result = deliver_all(plugin_id, &mut log, delivery).await;

            let (partitions, reason) = stopped(result);
            assert_eq!(partitions, [0]);
            assert!(reason.contains("tiered storage"), "{reason}");
            assert_eq!(
                consumed(plugin_id),
                vec![(vec![0, 1, 2, 3, 4], 0)],
                "readable messages held before TieredReadFailed must be delivered, flush_interval: {flush_interval:?}"
            );
            assert_eq!(
                log.commits(),
                vec![(0, 4)],
                "readable messages delivered before TieredReadFailed must be stored, flush_interval: {flush_interval:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_a_held_batch_that_fails_transiently_before_a_tiered_read_when_settling_should_still_stop()
     {
        let plugin_id = plugin(&[1], &[]);
        let mut log = FakeLog::json(&[(0, 3)]);
        log.head = Some(10);
        log.scheduled_errors
            .push_back((3, ReadError::new(Some(0), IggyError::TieredReadFailed)));

        let result = deliver_all(plugin_id, &mut log, test_delivery()).await;

        let (partitions, reason) = stopped(result);
        assert_eq!(partitions, [0]);
        assert!(reason.contains("tiered storage"), "{reason}");
        assert_eq!(
            consumed(plugin_id),
            vec![(vec![0, 1, 2], 1)],
            "a transient failure while settling must still stop the topic instead of looping"
        );
        assert_eq!(log.commits(), [] as [(u32, u64); 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_partition_reassigned_during_retry_backoff_when_retry_seeks_should_resume_after_the_other_owner()
     {
        // Offsets 0 and 1 fail transiently. During the backoff, another member takes partition 1,
        // stores offset 4, and the partition returns. Offsets 5 and 6 then fail once transiently.
        let plugin_id = plugin(&[1, 1, 0], &[]);
        let mut log = FakeLog::json(&[(1, 7)]);
        let offsets = log.offsets();
        let first_context = log.context_of(1);
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(2),
            retry_initial_backoff: Duration::from_secs(10),
            retry_max_backoff: Duration::from_secs(10),
            ..test_options()
        });
        let (_shutdown, shutdown_rx) = watch::channel(());
        let other_member = tokio::spawn(async move {
            sleep(Duration::from_secs(5)).await;
            offsets
                .commits
                .lock()
                .expect("the commits were poisoned")
                .push((1, 4));
        });

        deliver(plugin_id, &mut log, delivery, Vec::new(), 2, shutdown_rx)
            .await
            .expect("the retry should resume after what the other member stored");
        other_member
            .await
            .expect("the other member task should finish");

        assert_eq!(
            log.seeks.first().copied(),
            Some((1, resume_at(1, first_context))),
            "recover must seek with PollingKind::Next and the same partition context"
        );
        assert_eq!(
            consumed(plugin_id),
            vec![(vec![0, 1], 1), (vec![5, 6], 1), (vec![5, 6], 0)],
            "offsets already stored by the other member during backoff must not be replayed"
        );
        assert_eq!(log.commits(), vec![(1, 4), (1, 6)]);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_failed_joint_flush_when_destination_keeps_failing_transiently_should_stop_after_first_partition_failure()
     {
        let plugin_id = plugin(&[], &[]);
        FLUSH_REFUSED.insert(plugin_id, vec![0, 1, 2]);
        let mut log = FakeLog::json(&[(0, 2), (1, 2), (2, 3)]);
        log.endless = true;
        let delivery = delivery(DeliveryOptions {
            retry_initial_backoff: Duration::from_secs(10),
            retry_max_backoff: Duration::from_secs(10),
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 3,
            ..test_options()
        });
        let (shutdown, shutdown_rx) = watch::channel(());
        let observer = tokio::spawn(async move {
            // t=0: joint flush [0, 1, 2] fails -> 10s backoff.
            // t=10s: replay + per-partition flush runs -> must stop after [0] fails -> 10s backoff.
            sleep(Duration::from_secs(15)).await;
            let seen: Vec<Vec<u32>> = FLUSHED.get(&plugin_id).map_or_default(|calls| {
                calls
                    .iter()
                    .map(|call| call.iter().map(|p| p.partition_id).collect())
                    .collect()
            });
            shutdown
                .send(())
                .expect("the delivery should hold a receiver");
            (seen, shutdown)
        });

        deliver(
            plugin_id,
            &mut log,
            delivery,
            Vec::new(),
            BATCH_SIZE,
            shutdown_rx,
        )
        .await
        .expect("shutdown should finish cleanly");
        let (seen, _shutdown) = observer.await.expect("observer task should finish");

        assert_eq!(
            seen,
            vec![vec![0, 1, 2], vec![0]],
            "per-partition flush after a failed joint flush must stop after the first transient failure"
        );
    }

    #[tokio::test]
    async fn given_a_joint_flush_that_fails_for_the_first_partition_when_flushed_again_should_still_store_the_healthy_partition()
     {
        let plugin_id = plugin(&[], &[]);
        FLUSH_REFUSED.insert(plugin_id, vec![0]);
        let mut log = FakeLog::json(&[(0, 2), (1, 3)]);
        log.endless = true;
        let delivery = delivery(DeliveryOptions {
            retry_max_attempts: NonZeroU32::new(3),
            flush_interval: Some(Duration::from_secs(3600)),
            flush_max_messages: 3,
            ..test_options()
        });

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            deliver_all(plugin_id, &mut log, delivery),
        )
        .await
        .expect("the delivery should flush partition 1 and stop partition 0");

        assert_eq!(stopped_partitions(result), [0]);
        assert_eq!(
            log.commits(),
            vec![(1, 2)],
            "a persistently failing low-id partition must not starve healthy partitions"
        );
    }
}
