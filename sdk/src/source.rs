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

#![expect(
    unsafe_code,
    reason = "This FFI adapter borrows plugin buffers only for the duration of a call under the documented pointer contracts"
)]

use crate::connector_macro_support::{drop_panic_payload, panic_message};
use crate::log::{LogCallback, init_plugin_logging};
use crate::retry::exponential_backoff;
use crate::{ConnectorState, ProducedMessages, Source, get_runtime};
use serde::de::DeserializeOwned;
use std::num::NonZeroU32;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicBool, AtomicU32, Ordering},
};
use std::time::Duration;
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
};
use tracing::{error, info, warn};

/// Borrowed source message passed across the plugin boundary.
#[repr(C)]
pub struct RawMessage {
    /// Position of the message in the source.
    pub offset: u64,
    /// Start of the serialized headers.
    pub headers_ptr: *const u8,
    /// Length of the header buffer in bytes.
    pub headers_len: usize,
    /// Start of the message body.
    pub payload_ptr: *const u8,
    /// Length of the message body in bytes.
    pub payload_len: usize,
}

/// Register the host function that accepts source batches.
pub type HandleCallback = extern "C" fn(plugin_id: u32, callback: SendCallback) -> i32;

/// Host function that receives a serialized batch from a source.
pub type SendCallback = extern "C" fn(
    plugin_id: u32,
    batch_id: u64,
    messages_ptr: *const u8,
    messages_len: usize,
) -> i32;

/// Report the delivery outcome for an outstanding batch.
pub type BatchResultCallback = extern "C" fn(plugin_id: u32, batch_id: u64, result: u8) -> i32;
/// Returned by `iggy_source_batch_result` when the source received the result and stops polling.
///
/// The source stops at its NACK limit or because it could not apply the result, and the stop
/// callback reports why. A runtime that does not know this code takes it for a failed delivery,
/// as it took the -1 that earlier SDKs returned for these results.
pub const BATCH_RESULT_STOPS_SOURCE: i32 = 1;

/// Notify the host that polling stopped and supply the reason.
pub type SourceStoppedCallback = extern "C" fn(plugin_id: u32, reason: u8);

/// Tell the host that one `poll()` call returned an error. The source keeps polling.
pub type SourcePollErrorCallback = extern "C" fn(plugin_id: u32);

/// Reason source polling stopped, reported by the SDK callback or the runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SourceStopReason {
    /// The SDK poll task panicked, or the runtime received an unknown reason byte.
    Unexpected = 0,
    /// The SDK reached the source's configured consecutive-NACK limit.
    NackLimit = 1,
    /// The SDK could not apply a batch result to the source.
    BatchResultError = 2,
    /// The SDK lost the pending batch's result channel.
    ResultChannelClosed = 3,
    /// The runtime could not register the SDK's stop callback.
    RegistrationFailed = 4,
    /// The runtime could not start the source handler.
    HandlerFailed = 5,
    /// Normal SDK shutdown; this reason is not sent to the runtime callback.
    Shutdown = 6,
}

impl std::fmt::Display for SourceStopReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unexpected => "source poll task exited unexpectedly",
            Self::NackLimit => "consecutive NACK limit reached",
            Self::BatchResultError => "batch result could not be applied",
            Self::ResultChannelClosed => "batch result channel closed",
            Self::RegistrationFailed => "source stop callback registration failed",
            Self::HandlerFailed => "source handler failed to start",
            Self::Shutdown => "source shut down",
        })
    }
}

impl From<u8> for SourceStopReason {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::NackLimit,
            2 => Self::BatchResultError,
            3 => Self::ResultChannelClosed,
            4 => Self::RegistrationFailed,
            5 => Self::HandlerFailed,
            6 => Self::Shutdown,
            _ => Self::Unexpected,
        }
    }
}

struct StopNotification {
    plugin_id: u32,
    callback: Option<SourceStoppedCallback>,
    closing: Arc<AtomicBool>,
}

impl StopNotification {
    fn report(mut self, reason: SourceStopReason) {
        let callback = self.callback.take();
        if reason != SourceStopReason::Shutdown
            && !self.closing.load(Ordering::Acquire)
            && let Some(callback) = callback
        {
            callback(self.plugin_id, reason as u8);
        }
    }
}

impl Drop for StopNotification {
    fn drop(&mut self) {
        if !self.closing.load(Ordering::Acquire)
            && let Some(callback) = self.callback
        {
            callback(self.plugin_id, SourceStopReason::Unexpected as u8);
        }
    }
}

/// Time after which a missing source batch result is logged as a warning.
pub const BATCH_RESULT_TIMEOUT: Duration = Duration::from_secs(30);
const NACK_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_NACK_RETRY_DELAY: Duration = Duration::from_secs(5);
/// Default number of consecutive rejected batches after which a source is stopped.
pub const MAX_CONSECUTIVE_NACKS: u32 = 5;

/// Delivery result for the single batch currently in flight from a source plugin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SourceBatchResult {
    /// The runtime sent the complete batch and persisted its candidate state.
    Ack = 0,
    /// The runtime could not send the batch or persist its candidate state.
    Nack = 1,
}

impl TryFrom<u8> for SourceBatchResult {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Ack),
            1 => Ok(Self::Nack),
            _ => Err(()),
        }
    }
}

#[derive(Debug)]
struct PendingBatch {
    id: u64,
    result_sender: oneshot::Sender<BatchCompletion>,
    result_received: bool,
    /// The batch has messages or state, so its ACK shows that delivery works. The runtime ACKs
    /// an empty batch without a send or a save.
    proves_delivery: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingBatchClearResult {
    Cleared,
    ResultReceived,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BatchCompletion {
    Applied(SourceBatchResult),
    Stop(SourceStopReason),
}

/// Polling policy for one source instance. The default stops after five NACKs.
#[derive(Debug, Clone, Copy)]
pub struct BatchPolicy {
    result_timeout: Duration,
    nack_retry_delay: Duration,
    max_nack_retry_delay: Duration,
    max_consecutive_nacks: Option<NonZeroU32>,
}

impl BatchPolicy {
    /// Consecutive rejection limit, or `None` for unlimited retries.
    #[must_use]
    pub const fn max_consecutive_nacks(&self) -> Option<NonZeroU32> {
        self.max_consecutive_nacks
    }

    /// Sets the NACK limit. `None` keeps polling with capped backoff until shutdown.
    #[must_use]
    pub const fn with_max_consecutive_nacks(
        mut self,
        max_consecutive_nacks: Option<NonZeroU32>,
    ) -> Self {
        self.max_consecutive_nacks = max_consecutive_nacks;
        self
    }
}

impl Default for BatchPolicy {
    fn default() -> Self {
        Self {
            result_timeout: BATCH_RESULT_TIMEOUT,
            nack_retry_delay: NACK_RETRY_DELAY,
            max_nack_retry_delay: MAX_NACK_RETRY_DELAY,
            max_consecutive_nacks: NonZeroU32::new(MAX_CONSECUTIVE_NACKS),
        }
    }
}

/// Owns a source instance and tracks its outstanding batch.
#[derive(Debug)]
pub struct SourceContainer<T: Source + std::fmt::Debug> {
    id: u32,
    source: Option<Arc<T>>,
    shutdown: Option<watch::Sender<()>>,
    task: Option<JoinHandle<()>>,
    pending_batch: Arc<Mutex<Option<PendingBatch>>>,
    consecutive_nacks: Arc<AtomicU32>,
    batch_policy: BatchPolicy,
    stop_callback: Option<SourceStoppedCallback>,
    poll_error_callback: Option<SourcePollErrorCallback>,
    closing: Arc<AtomicBool>,
}

impl<T: Source + std::fmt::Debug + 'static> SourceContainer<T> {
    /// Reserve a source handle before opening the connector.
    #[must_use]
    pub fn new(id: u32) -> Self {
        Self {
            id,
            source: None,
            shutdown: None,
            task: None,
            pending_batch: Arc::new(Mutex::new(None)),
            consecutive_nacks: Arc::new(AtomicU32::new(0)),
            batch_policy: BatchPolicy::default(),
            stop_callback: None,
            poll_error_callback: None,
            closing: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Whether the container holds a source instance. A reservation whose open still runs holds
    /// none. An open that the plugin rejected can still leave its instance here, so this does not
    /// tell whether the open succeeded.
    #[must_use]
    pub const fn has_instance(&self) -> bool {
        self.source.is_some()
    }

    /// # Safety
    /// Do not copy the configuration pointer
    #[expect(
        clippy::too_many_arguments,
        reason = "The plugin entry point supplies each FFI buffer as a pointer and a length"
    )]
    pub unsafe fn open<F, C>(
        &mut self,
        id: u32,
        config_ptr: *const u8,
        config_len: usize,
        state_ptr: *const u8,
        state_len: usize,
        log_callback: LogCallback,
        factory: F,
    ) -> i32
    where
        F: FnOnce(u32, C, Option<ConnectorState>) -> T,
        C: DeserializeOwned,
    {
        unsafe {
            init_plugin_logging(log_callback);
            let slice = std::slice::from_raw_parts(config_ptr, config_len);
            let Ok(config_text) = std::str::from_utf8(slice) else {
                error!("Failed to read configuration for source connector with ID: {id}");
                return -1;
            };

            let config = match serde_json::from_str::<C>(config_text) {
                Ok(config) => config,
                Err(error) => {
                    error!(
                        "Failed to parse configuration for source connector with ID: {id}. {error}"
                    );
                    return -1;
                }
            };

            let state = if state_ptr.is_null() {
                None
            } else {
                let state = std::slice::from_raw_parts(state_ptr, state_len);
                let state = ConnectorState(state.to_vec());
                Some(state)
            };

            let mut source = factory(id, config, state);
            let runtime = get_runtime();
            let result = runtime.block_on(source.open());
            self.batch_policy = source.batch_policy();
            self.id = id;
            self.source = Some(Arc::new(source));
            match result {
                Ok(()) => 0,
                Err(error) => {
                    error!("Failed to open source connector with ID: {id}. {error}");
                    1
                }
            }
        }
    }

    /// Returns 0 after a clean close, 1 when the source's own `close` failed and -1 for an
    /// instance that was never opened or that something else still holds.
    ///
    /// # Safety
    /// This is safe to invoke
    pub unsafe fn close(&mut self) -> i32 {
        let Some(source) = self.source.take() else {
            error!(
                "Source connector with ID: {} is not initialized - cannot close.",
                self.id
            );
            return -1;
        };

        info!("Closing source connector with ID: {}...", self.id);
        self.closing.store(true, Ordering::Release);
        if let Some(sender) = self.shutdown.take() {
            // Polling may have stopped before the host requested shutdown.
            let _: Option<()> = sender.send(()).ok();
        }

        let runtime = get_runtime();
        if let Some(handle) = self.task.take() {
            // A failed polling task must not prevent the source from closing.
            let _: Option<()> = runtime.block_on(handle).ok();
        }

        let Ok(mut source) = Arc::try_unwrap(source) else {
            error!("Source connector with ID: {} was already closed.", self.id);
            return -1;
        };

        match runtime.block_on(source.close()) {
            Ok(()) => {
                info!("Closed source connector with ID: {}", self.id);
                0
            }
            Err(err) => {
                error!(
                    "Failed to close source connector with ID: {}. {err}",
                    self.id
                );
                1
            }
        }
    }

    /// # Safety
    /// Do not copy the pointer to the messages.
    pub unsafe fn handle(&mut self, callback: SendCallback) -> i32 {
        let Some(source) = self.source.as_ref() else {
            error!(
                "Source connector with ID: {} is not initialized - cannot handle.",
                self.id
            );
            return -1;
        };
        if self.task.is_some() {
            // A second poll task would share the pending batch of the first,
            // so batch results could reach the wrong batch.
            error!(
                "Source connector with ID: {} is already started - cannot handle it again.",
                self.id
            );
            return -1;
        }

        let runtime = get_runtime();
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let plugin_id = self.id;
        let source = Arc::clone(source);
        let pending_batch = Arc::clone(&self.pending_batch);
        let consecutive_nacks = Arc::clone(&self.consecutive_nacks);
        let batch_policy = self.batch_policy;
        let poll_error_callback = self.poll_error_callback;
        let stop_notification = StopNotification {
            plugin_id,
            callback: self.stop_callback,
            closing: Arc::clone(&self.closing),
        };
        let handle = runtime.spawn(async move {
            let reason = handle_messages(
                plugin_id,
                source,
                move |plugin_id, batch_id, messages_ptr, messages_len| {
                    callback(plugin_id, batch_id, messages_ptr, messages_len)
                },
                shutdown_rx,
                pending_batch,
                consecutive_nacks,
                batch_policy,
                poll_error_callback,
            )
            .await;
            stop_notification.report(reason);
        });

        self.shutdown = Some(shutdown_tx);
        self.task = Some(handle);
        0
    }

    #[doc(hidden)]
    pub fn register_stop_callback(&mut self, callback: SourceStoppedCallback) -> i32 {
        if self.source.is_none() || self.task.is_some() {
            return -1;
        }
        self.stop_callback = Some(callback);
        0
    }

    #[doc(hidden)]
    pub fn register_poll_error_callback(&mut self, callback: SourcePollErrorCallback) -> i32 {
        if self.source.is_none() || self.task.is_some() {
            return -1;
        }
        self.poll_error_callback = Some(callback);
        0
    }

    #[doc(hidden)]
    pub fn complete_batch(&self, batch_id: u64, result: u8) -> i32 {
        let Some(source) = self.source.as_ref() else {
            error!("Source connector with ID: {} is not initialized.", self.id);
            return -1;
        };

        complete_pending_batch(
            &self.pending_batch,
            source,
            &self.consecutive_nacks,
            batch_id,
            result,
            self.id,
            self.batch_policy.max_consecutive_nacks,
        )
    }
}

async fn reject_batch<T: Source>(
    source: &Arc<T>,
    consecutive_nacks: &AtomicU32,
    plugin_id: u32,
    policy: BatchPolicy,
    shutdown: &mut watch::Receiver<()>,
) -> Option<SourceStopReason> {
    let completion = apply_batch_result(
        source,
        consecutive_nacks,
        SourceBatchResult::Nack,
        false,
        plugin_id,
        policy.max_consecutive_nacks,
    )
    .await;
    if let BatchCompletion::Stop(reason) = completion {
        return Some(reason);
    }
    sleep_after_nack(consecutive_nacks, policy, shutdown)
        .await
        .then_some(SourceStopReason::Shutdown)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The poll task takes the host callbacks and the batch state of its container"
)]
async fn handle_messages<T, F>(
    plugin_id: u32,
    source: Arc<T>,
    callback: F,
    shutdown: watch::Receiver<()>,
    pending_batch: Arc<Mutex<Option<PendingBatch>>>,
    consecutive_nacks: Arc<AtomicU32>,
    policy: BatchPolicy,
    poll_error_callback: Option<SourcePollErrorCallback>,
) -> SourceStopReason
where
    T: Source,
    F: Fn(u32, u64, *const u8, usize) -> i32,
{
    handle_messages_with_serializer(
        plugin_id,
        source,
        callback,
        shutdown,
        BatchTracking {
            pending_batch,
            consecutive_nacks,
        },
        policy,
        poll_error_callback,
        postcard::to_allocvec,
    )
    .await
}

struct BatchTracking {
    pending_batch: Arc<Mutex<Option<PendingBatch>>>,
    consecutive_nacks: Arc<AtomicU32>,
}

impl BatchTracking {
    async fn wait_for_result<T: Source>(
        &self,
        source: &Arc<T>,
        plugin_id: u32,
        batch_id: u64,
        shutdown: &mut watch::Receiver<()>,
        mut result_receiver: oneshot::Receiver<BatchCompletion>,
        policy: BatchPolicy,
    ) -> (BatchCompletion, bool) {
        let mut timeout_warned = false;
        loop {
            let outcome = tokio::select! {
                biased;
                result = &mut result_receiver => {
                    let stop_pending = shutdown.has_changed().unwrap_or(true);
                    (result.unwrap_or(BatchCompletion::Stop(SourceStopReason::ResultChannelClosed)), stop_pending)
                },
                _ = shutdown.changed() => {
                    let completion = match clear_pending_batch(
                        &self.pending_batch,
                        batch_id,
                        plugin_id,
                    ) {
                        PendingBatchClearResult::Cleared => apply_batch_result(
                            source,
                            &self.consecutive_nacks,
                            SourceBatchResult::Nack,
                            false,
                            plugin_id,
                            policy.max_consecutive_nacks,
                        ).await,
                        PendingBatchClearResult::ResultReceived
                        | PendingBatchClearResult::Unavailable => (&mut result_receiver)
                            .await
                            .unwrap_or(BatchCompletion::Stop(SourceStopReason::ResultChannelClosed)),
                    };
                    (completion, true)
                },
                () = tokio::time::sleep(policy.result_timeout), if !timeout_warned => {
                    warn!(
                        "Still waiting for batch result for source connector with ID: {plugin_id}, batch ID: {batch_id}"
                    );
                    timeout_warned = true;
                    continue;
                }
            };
            break outcome;
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The poll task takes the host callbacks and the batch state of its container"
)]
async fn handle_messages_with_serializer<T, F, S>(
    plugin_id: u32,
    source: Arc<T>,
    callback: F,
    mut shutdown: watch::Receiver<()>,
    tracking: BatchTracking,
    policy: BatchPolicy,
    poll_error_callback: Option<SourcePollErrorCallback>,
    serialize: S,
) -> SourceStopReason
where
    T: Source,
    F: Fn(u32, u64, *const u8, usize) -> i32,
    S: Fn(&ProducedMessages) -> Result<Vec<u8>, postcard::Error>,
{
    let mut batch_id = 1u64;
    loop {
        tokio::select! {
            // A poll that starts once a stop is pending reads data that the stopping runtime
            // can no longer take.
            biased;
            _ = shutdown.changed() => {
                info!("Shutting down source connector with ID: {plugin_id}");
                break SourceStopReason::Shutdown;
            }
            messages = source.poll() => {
                let messages = match messages {
                    Ok(messages) => messages,
                    Err(err) => {
                        error!("Failed to poll messages for source connector with ID: {plugin_id}. {err}");
                        if let Some(report_poll_error) = poll_error_callback {
                            report_poll_error(plugin_id);
                        }
                        continue;
                    }
                };

                let proves_delivery = !messages.messages.is_empty() || messages.state.is_some();
                let messages = match serialize(&messages) {
                    Ok(messages) => messages,
                    Err(err) => {
                        error!("Failed to serialize messages for source connector with ID: {plugin_id}. {err}");
                        if let Some(reason) = reject_batch(&source, &tracking.consecutive_nacks, plugin_id, policy, &mut shutdown).await {
                            break reason;
                        }
                        continue;
                    }
                };

                let result_receiver = register_pending_batch(&tracking.pending_batch, batch_id, proves_delivery);

                let callback_result = callback(plugin_id, batch_id, messages.as_ptr(), messages.len());
                drop(messages);

                if callback_result != 0 {
                    if clear_pending_batch(&tracking.pending_batch, batch_id, plugin_id)
                        != PendingBatchClearResult::Cleared
                    {
                        break SourceStopReason::Unexpected;
                    }
                    if let Some(reason) = reject_batch(&source, &tracking.consecutive_nacks, plugin_id, policy, &mut shutdown).await {
                        break reason;
                    }
                    batch_id += 1;
                    continue;
                }

                let (completion, shutting_down) = tracking.wait_for_result(
                    &source, plugin_id, batch_id, &mut shutdown, result_receiver, policy,
                ).await;

                if let BatchCompletion::Stop(reason) = completion {
                    break reason;
                }

                if shutting_down {
                    info!("Shutting down source connector with ID: {plugin_id}");
                    break SourceStopReason::Shutdown;
                }

                if matches!(
                    completion,
                    BatchCompletion::Applied(SourceBatchResult::Nack)
                ) && sleep_after_nack(&tracking.consecutive_nacks, policy, &mut shutdown).await
                {
                    break SourceStopReason::Shutdown;
                }
                batch_id += 1;
            }
        }
    }
}

fn register_pending_batch(
    pending_batch: &Mutex<Option<PendingBatch>>,
    id: u64,
    proves_delivery: bool,
) -> oneshot::Receiver<BatchCompletion> {
    let (result_sender, receiver) = oneshot::channel();
    *lock_pending_batch(pending_batch) = Some(PendingBatch {
        id,
        result_sender,
        result_received: false,
        proves_delivery,
    });
    receiver
}

fn complete_pending_batch<T>(
    pending_batch: &Mutex<Option<PendingBatch>>,
    source: &Arc<T>,
    consecutive_nacks: &Arc<AtomicU32>,
    batch_id: u64,
    result_code: u8,
    plugin_id: u32,
    max_consecutive_nacks: Option<NonZeroU32>,
) -> i32
where
    T: Source + 'static,
{
    let (result, invalid_result) = SourceBatchResult::try_from(result_code).map_or_else(|()| {
        error!(
            "Invalid batch result: {result_code} for source connector with ID: {plugin_id}; treating it as Nack"
        );
        (SourceBatchResult::Nack, true)
    }, |result| (result, false));

    let Some(proves_delivery) = mark_batch_result_received(pending_batch, batch_id, plugin_id)
    else {
        return -1;
    };

    // The batch stays pending until it is taken below, so a panic of the
    // hook must still reach that step, or the poll task and with it `close`
    // wait for this result forever.
    let completion = catch_unwind(AssertUnwindSafe(|| {
        get_runtime().block_on(apply_batch_result(
            source,
            consecutive_nacks,
            result,
            proves_delivery,
            plugin_id,
            max_consecutive_nacks,
        ))
    }))
    .unwrap_or_else(|payload| {
        error!(
            "Failed to process {result:?} for source connector with ID: {plugin_id}, the source panicked: {}",
            panic_message(payload.as_ref())
        );
        drop_panic_payload(payload);
        BatchCompletion::Stop(SourceStopReason::BatchResultError)
    });
    let Some(current) = take_pending_batch(pending_batch, batch_id, plugin_id) else {
        return -1;
    };
    if current.result_sender.send(completion).is_err() {
        error!(
            "Failed to deliver batch result for source connector with ID: {plugin_id}, batch ID: {batch_id}"
        );
        return -1;
    }

    if invalid_result {
        -1
    } else if matches!(completion, BatchCompletion::Stop(_)) {
        BATCH_RESULT_STOPS_SOURCE
    } else {
        0
    }
}

/// Marks the result of the batch as received and returns whether the batch proves delivery,
/// or `None` when no such batch waits for a result.
fn mark_batch_result_received(
    pending_batch: &Mutex<Option<PendingBatch>>,
    batch_id: u64,
    plugin_id: u32,
) -> Option<bool> {
    let mut pending = lock_pending_batch(pending_batch);
    let Some(current) = pending.as_mut() else {
        error!("No batch is awaiting a result for source connector with ID: {plugin_id}");
        return None;
    };
    if current.id != batch_id {
        error!(
            "Batch result ID mismatch for source connector with ID: {plugin_id}. Expected: {}, received: {batch_id}",
            current.id
        );
        return None;
    }
    if current.result_received {
        error!(
            "Batch result was already received for source connector with ID: {plugin_id}, batch ID: {batch_id}"
        );
        return None;
    }

    current.result_received = true;
    let proves_delivery = current.proves_delivery;
    drop(pending);
    Some(proves_delivery)
}

fn take_pending_batch(
    pending_batch: &Mutex<Option<PendingBatch>>,
    batch_id: u64,
    plugin_id: u32,
) -> Option<PendingBatch> {
    let mut pending = lock_pending_batch(pending_batch);
    let Some(current) = pending.as_ref() else {
        error!("No batch is awaiting a result for source connector with ID: {plugin_id}");
        return None;
    };
    if current.id != batch_id {
        error!(
            "Batch result ID mismatch for source connector with ID: {plugin_id}. Expected: {}, received: {batch_id}",
            current.id
        );
        return None;
    }

    pending.take()
}

fn clear_pending_batch(
    pending_batch: &Mutex<Option<PendingBatch>>,
    batch_id: u64,
    plugin_id: u32,
) -> PendingBatchClearResult {
    let mut pending = lock_pending_batch(pending_batch);
    let Some(current) = pending.as_ref() else {
        return PendingBatchClearResult::Unavailable;
    };
    if current.id != batch_id {
        error!(
            "Batch result ID mismatch for source connector with ID: {plugin_id}. Expected: {}, received: {batch_id}",
            current.id
        );
        return PendingBatchClearResult::Unavailable;
    }
    if current.result_received {
        return PendingBatchClearResult::ResultReceived;
    }

    let _: Option<_> = pending.take();
    PendingBatchClearResult::Cleared
}

fn lock_pending_batch(
    pending_batch: &Mutex<Option<PendingBatch>>,
) -> MutexGuard<'_, Option<PendingBatch>> {
    pending_batch.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Hands the result to the source and counts consecutive NACKs. An ACK resets the count only
/// when `proves_delivery` is set, so that empty batches between failing ones do not keep a
/// failing source below its limit.
async fn apply_batch_result<T: Source>(
    source: &Arc<T>,
    consecutive_nacks: &AtomicU32,
    result: SourceBatchResult,
    proves_delivery: bool,
    plugin_id: u32,
    max_consecutive_nacks: Option<NonZeroU32>,
) -> BatchCompletion {
    if let Err(err) = source.on_batch_result(result).await {
        error!("Failed to process {result:?} for source connector with ID: {plugin_id}. {err}");
        return BatchCompletion::Stop(SourceStopReason::BatchResultError);
    }

    let consecutive_nacks = match result {
        SourceBatchResult::Ack if proves_delivery => {
            consecutive_nacks.store(0, Ordering::Relaxed);
            0
        }
        SourceBatchResult::Ack => consecutive_nacks.load(Ordering::Relaxed),
        SourceBatchResult::Nack => consecutive_nacks
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                Some(count.saturating_add(1))
            })
            .map_or(u32::MAX, |previous| previous.saturating_add(1)),
    };
    if max_consecutive_nacks.is_some_and(|limit| consecutive_nacks >= limit.get()) {
        error!(
            "Stopping source connector with ID: {plugin_id} after {consecutive_nacks} consecutive NACKs"
        );
        return BatchCompletion::Stop(SourceStopReason::NackLimit);
    }

    BatchCompletion::Applied(result)
}

async fn sleep_after_nack(
    consecutive_nacks: &AtomicU32,
    policy: BatchPolicy,
    shutdown: &mut watch::Receiver<()>,
) -> bool {
    tokio::select! {
        biased;
        _ = shutdown.changed() => true,
        () = tokio::time::sleep(nack_retry_delay(consecutive_nacks, policy)) => false,
    }
}

fn nack_retry_delay(consecutive_nacks: &AtomicU32, policy: BatchPolicy) -> Duration {
    let attempt = consecutive_nacks.load(Ordering::Relaxed).saturating_sub(1);
    exponential_backoff(
        policy.nack_retry_delay,
        attempt,
        policy.max_nack_retry_delay,
    )
}

/// Export the source plugin entry points for the supplied implementation.
#[macro_export]
macro_rules! source_connector {
    ($type:ty) => {
        const _: fn() = || {
            fn assert_trait<T: $crate::Source>() {}
            assert_trait::<$type>();
        };

        use $crate::connector_macro_support::DashMap;
        use std::sync::LazyLock;
        use $crate::LogCallback;
        use $crate::source::SendCallback;
        use $crate::source::SourceStoppedCallback;
        use $crate::source::SourceContainer;

        static INSTANCES: LazyLock<$crate::connector_macro_support::Instances<SourceContainer<$type>>> =
            LazyLock::new(DashMap::new);

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        unsafe extern "C" fn iggy_source_open(
            id: u32,
            config_ptr: *const u8,
            config_len: usize,
            state_ptr: *const u8,
            state_len: usize,
            log_callback: LogCallback,
        ) -> i32 {
            $crate::connector_macro_support::open_instance(
                &INSTANCES,
                id,
                $crate::connector_macro_support::new_instance(SourceContainer::new),
                |container| unsafe {
                    container
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .open(
                            id,
                            config_ptr,
                            config_len,
                            state_ptr,
                            state_len,
                            log_callback,
                            <$type>::new,
                        )
                },
            )
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        unsafe extern "C" fn iggy_source_handle_v2(id: u32, callback: SendCallback) -> i32 {
            $crate::connector_macro_support::catch_panic("iggy_source_handle_v2", id, || {
                $crate::connector_macro_support::with_instance_mut(
                    &INSTANCES,
                    id,
                    || {
                        tracing::error!(
                            "Source connector with ID: {id} was not found and cannot be handled."
                        );
                        -1
                    },
                    |instance| unsafe { instance.handle(callback) },
                )
            })
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        extern "C" fn iggy_source_register_stop_callback(
            id: u32,
            callback: SourceStoppedCallback,
        ) -> i32 {
            $crate::connector_macro_support::catch_panic("iggy_source_register_stop_callback", id, || {
                $crate::connector_macro_support::with_instance_mut(
                    &INSTANCES,
                    id,
                    || -1,
                    |instance| instance.register_stop_callback(callback),
                )
            })
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        extern "C" fn iggy_source_register_poll_error_callback(
            id: u32,
            callback: $crate::source::SourcePollErrorCallback,
        ) -> i32 {
            $crate::connector_macro_support::catch_panic("iggy_source_register_poll_error_callback", id, || {
                $crate::connector_macro_support::with_instance_mut(
                    &INSTANCES,
                    id,
                    || -1,
                    |instance| instance.register_poll_error_callback(callback),
                )
            })
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        extern "C" fn iggy_source_batch_result(id: u32, batch_id: u64, result: u8) -> i32 {
            $crate::connector_macro_support::catch_panic("iggy_source_batch_result", id, || {
                $crate::connector_macro_support::with_instance(
                    &INSTANCES,
                    id,
                    || {
                        tracing::error!(
                            "Source connector with ID: {id} was not found and cannot complete batch {batch_id}."
                        );
                        -1
                    },
                    |instance| instance.complete_batch(batch_id, result),
                )
            })
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        unsafe extern "C" fn iggy_source_close(id: u32) -> i32 {
            $crate::connector_macro_support::catch_panic("iggy_source_close", id, || {
                // Removed before the close, so a close that panics leaves no
                // dead instance registered under the id.
                $crate::connector_macro_support::close_instance(
                    &INSTANCES,
                    id,
                    SourceContainer::has_instance,
                    || {
                        tracing::error!(
                            "Source connector with ID: {id} was not found and cannot be closed."
                        );
                        -1
                    },
                    |instance| unsafe { instance.close() },
                )
            })
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        extern "C" fn iggy_source_version() -> *const std::ffi::c_char {
            static VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\0");
            VERSION.as_ptr() as *const std::ffi::c_char
        }

        #[cfg(not(test))]
        #[unsafe(no_mangle)]
        extern "C" fn iggy_source_interface_version() -> u32 {
            $crate::PLUGIN_INTERFACE_VERSION
        }
    };
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "Tests inspect recorded batches and counters after the polling loop exits"
)]
mod tests {
    use super::*;
    use crate::{ConnectorState, ProducedMessage};
    use crate::{ProducedMessages, Schema};
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::{Notify, mpsc};

    static STOPPED_PLUGIN: AtomicU32 = AtomicU32::new(0);
    static STOP_REASON: AtomicU32 = AtomicU32::new(0);
    static STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static CLOSE_STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static SHUTDOWN_STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static CLOSING_NACK_STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static PANIC_STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static PANIC_STOP_REASON: AtomicU32 = AtomicU32::new(u32::MAX);
    static RESULT_PANIC_STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static RESULT_PANIC_STOP_REASON: AtomicU32 = AtomicU32::new(u32::MAX);
    static PAYLOAD_PANIC_STOP_COUNT: AtomicUsize = AtomicUsize::new(0);
    static PAYLOAD_PANIC_STOP_REASON: AtomicU32 = AtomicU32::new(u32::MAX);
    static SENT_BATCHES: AtomicUsize = AtomicUsize::new(0);
    static POLL_ERROR_COUNT: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn record_stop(plugin_id: u32, reason: u8) {
        STOPPED_PLUGIN.store(plugin_id, Ordering::SeqCst);
        STOP_REASON.store(u32::from(reason), Ordering::SeqCst);
        STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn reject_batch(_: u32, _: u64, _: *const u8, _: usize) -> i32 {
        -1
    }

    extern "C" fn accept_batch(_: u32, _: u64, _: *const u8, _: usize) -> i32 {
        0
    }

    extern "C" fn record_close_stop(_: u32, _: u8) {
        CLOSE_STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn record_shutdown_stop(_: u32, _: u8) {
        SHUTDOWN_STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn record_closing_nack_stop(_: u32, _: u8) {
        CLOSING_NACK_STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn record_panic_stop(_: u32, reason: u8) {
        PANIC_STOP_REASON.store(u32::from(reason), Ordering::SeqCst);
        PANIC_STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn record_result_panic_stop(_: u32, reason: u8) {
        RESULT_PANIC_STOP_REASON.store(u32::from(reason), Ordering::SeqCst);
        RESULT_PANIC_STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn record_payload_panic_stop(_: u32, reason: u8) {
        PAYLOAD_PANIC_STOP_REASON.store(u32::from(reason), Ordering::SeqCst);
        PAYLOAD_PANIC_STOP_COUNT.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn count_poll_error(plugin_id: u32) {
        if plugin_id == 44 {
            POLL_ERROR_COUNT.fetch_add(1, Ordering::SeqCst);
        }
    }

    extern "C" fn count_sent_batch(_: u32, _: u64, _: *const u8, _: usize) -> i32 {
        SENT_BATCHES.fetch_add(1, Ordering::SeqCst);
        0
    }

    fn open_test_source(container: &mut SourceContainer<TestSource>, source: TestSource) {
        let config = b"{}";
        let id = container.id;
        let result = unsafe {
            container.open(
                id,
                config.as_ptr(),
                config.len(),
                std::ptr::null(),
                0,
                ignore_log,
                |_, _: serde_json::Value, _| source,
            )
        };
        assert_eq!(result, 0, "the test source should open");
    }

    fn wait_for_pending_batch(container: &SourceContainer<TestSource>, batch_id: u64) {
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while lock_pending_batch(&container.pending_batch)
                    .as_ref()
                    .is_none_or(|pending| pending.id != batch_id)
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("source did not send its batch");
        });
    }

    #[test]
    fn given_batch_result_panic_when_completed_should_stop_polling_and_close() {
        RESULT_PANIC_STOP_COUNT.store(0, Ordering::SeqCst);
        RESULT_PANIC_STOP_REASON.store(u32::MAX, Ordering::SeqCst);
        let mut container = SourceContainer::<TestSource>::new(41);
        open_test_source(
            &mut container,
            TestSource {
                panic_on_batch_result: AtomicBool::new(true),
                ..TestSource::default()
            },
        );
        assert_eq!(
            container.register_stop_callback(record_result_panic_stop),
            0
        );
        assert_eq!(unsafe { container.handle(accept_batch) }, 0);
        wait_for_pending_batch(&container, 1);

        let status = container.complete_batch(1, SourceBatchResult::Ack as u8);

        assert_eq!(
            status, BATCH_RESULT_STOPS_SOURCE,
            "a panicking result hook must stop the source"
        );
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while RESULT_PANIC_STOP_COUNT.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the poll task should stop after the panic");
        });
        assert_eq!(
            RESULT_PANIC_STOP_REASON.load(Ordering::SeqCst),
            SourceStopReason::BatchResultError as u32
        );
        assert_eq!(unsafe { container.close() }, 0);
    }

    #[test]
    fn given_batch_result_panic_whose_payload_panics_on_drop_should_stop_polling_and_close() {
        let mut container = SourceContainer::<TestSource>::new(43);
        open_test_source(
            &mut container,
            TestSource {
                panic_on_batch_result_with_payload_that_panics_on_drop: AtomicBool::new(true),
                ..TestSource::default()
            },
        );
        assert_eq!(
            container.register_stop_callback(record_payload_panic_stop),
            0
        );
        assert_eq!(unsafe { container.handle(accept_batch) }, 0);
        wait_for_pending_batch(&container, 1);

        let status = container.complete_batch(1, SourceBatchResult::Ack as u8);

        assert_eq!(
            status, BATCH_RESULT_STOPS_SOURCE,
            "a panicking result hook must stop the source"
        );
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while PAYLOAD_PANIC_STOP_COUNT.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the poll task should get the result and stop");
        });
        assert_eq!(
            PAYLOAD_PANIC_STOP_REASON.load(Ordering::SeqCst),
            SourceStopReason::BatchResultError as u32
        );
        assert_eq!(unsafe { container.close() }, 0);
    }

    #[test]
    fn given_a_source_whose_close_fails_when_closed_should_not_report_success() {
        let mut container = SourceContainer::<TestSource>::new(42);
        open_test_source(
            &mut container,
            TestSource {
                close_error: Some(crate::Error::Storage("checkpoint failed".to_owned())),
                ..TestSource::default()
            },
        );

        let status = unsafe { container.close() };

        assert_ne!(status, 0, "a failed close must not read as a clean one");
    }

    #[test]
    fn given_running_source_when_handled_again_should_refuse_the_second_start() {
        SENT_BATCHES.store(0, Ordering::SeqCst);
        let mut container = SourceContainer::<TestSource>::new(43);
        open_test_source(&mut container, TestSource::default());
        assert_eq!(unsafe { container.handle(count_sent_batch) }, 0);
        wait_for_pending_batch(&container, 1);

        let second = unsafe { container.handle(count_sent_batch) };
        get_runtime().block_on(async { tokio::time::sleep(Duration::from_millis(200)).await });

        assert_eq!(second, -1, "a running source must refuse a second start");
        assert_eq!(
            SENT_BATCHES.load(Ordering::SeqCst),
            1,
            "only one poll task may send batches"
        );
        assert_eq!(unsafe { container.close() }, 0);
    }

    #[test]
    fn given_failing_polls_when_callback_is_registered_should_report_each_once_and_keep_polling() {
        POLL_ERROR_COUNT.store(0, Ordering::SeqCst);
        let mut container = SourceContainer::<TestSource>::new(44);
        assert_eq!(
            container.register_poll_error_callback(count_poll_error),
            -1,
            "a source that is not open must refuse the callback"
        );
        open_test_source(
            &mut container,
            TestSource {
                failing_polls: 3,
                ..TestSource::default()
            },
        );
        assert_eq!(container.register_poll_error_callback(count_poll_error), 0);
        assert_eq!(unsafe { container.handle(accept_batch) }, 0);
        assert_eq!(
            container.register_poll_error_callback(count_poll_error),
            -1,
            "a running source must refuse the callback"
        );

        wait_for_pending_batch(&container, 1);

        assert_eq!(POLL_ERROR_COUNT.load(Ordering::SeqCst), 3);
        assert_eq!(unsafe { container.close() }, 0);
        assert_eq!(POLL_ERROR_COUNT.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn given_failing_polls_when_no_callback_is_registered_should_keep_polling() {
        let mut container = SourceContainer::<TestSource>::new(45);
        open_test_source(
            &mut container,
            TestSource {
                failing_polls: 3,
                ..TestSource::default()
            },
        );
        assert_eq!(unsafe { container.handle(accept_batch) }, 0);

        wait_for_pending_batch(&container, 1);

        let polls = container
            .source
            .as_ref()
            .map(|source| source.polls.load(Ordering::SeqCst));
        assert_eq!(polls, Some(4), "three polls fail before the first batch");
        assert_eq!(unsafe { container.close() }, 0);
    }

    #[test]
    fn given_unopened_source_when_registering_stop_callback_should_reject() {
        let mut container = SourceContainer::<TestSource>::new(39);
        assert_eq!(container.register_stop_callback(record_panic_stop), -1);
    }

    #[test]
    fn given_nack_limit_when_polling_stops_should_notify_runtime() {
        STOPPED_PLUGIN.store(0, Ordering::SeqCst);
        STOP_REASON.store(0, Ordering::SeqCst);
        STOP_COUNT.store(0, Ordering::SeqCst);
        let mut container = SourceContainer::<TestSource>::new(32);
        let config = b"{}";
        assert_eq!(
            unsafe {
                container.open(
                    32,
                    config.as_ptr(),
                    config.len(),
                    std::ptr::null(),
                    0,
                    ignore_log,
                    |_, _: serde_json::Value, _| TestSource {
                        batch_policy: test_policy().with_max_consecutive_nacks(NonZeroU32::new(2)),
                        ..TestSource::default()
                    },
                )
            },
            0
        );
        assert_eq!(container.register_stop_callback(record_stop), 0);
        assert_eq!(unsafe { container.handle(reject_batch) }, 0);
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while STOPPED_PLUGIN.load(Ordering::SeqCst) != 32 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("source did not report its terminal NACK limit");
        });
        let source = Arc::clone(container.source.as_ref().expect("source should be open"));
        assert_eq!(source.polls.load(Ordering::SeqCst), 2);
        drop(source);
        assert_eq!(unsafe { container.close() }, 0);
        assert_eq!(STOPPED_PLUGIN.load(Ordering::SeqCst), 32);
        assert_eq!(
            STOP_REASON.load(Ordering::SeqCst),
            SourceStopReason::NackLimit as u32
        );
        assert_eq!(STOP_COUNT.load(Ordering::SeqCst), 1);
        assert_eq!(container.consecutive_nacks.load(Ordering::SeqCst), 2);

        drop(StopNotification {
            plugin_id: 33,
            callback: Some(record_stop),
            closing: Arc::new(AtomicBool::new(true)),
        });
        assert_eq!(STOP_COUNT.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn given_running_source_when_closed_should_not_notify_runtime() {
        CLOSE_STOP_COUNT.store(0, Ordering::SeqCst);
        let mut container = SourceContainer::<TestSource>::new(35);
        let config = b"{}";
        assert_eq!(
            unsafe {
                container.open(
                    35,
                    config.as_ptr(),
                    config.len(),
                    std::ptr::null(),
                    0,
                    ignore_log,
                    |_, _: serde_json::Value, _| TestSource::default(),
                )
            },
            0
        );
        assert_eq!(container.register_stop_callback(record_close_stop), 0);
        assert_eq!(unsafe { container.handle(accept_batch) }, 0);
        let source = Arc::clone(container.source.as_ref().expect("source should be open"));
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(1), async {
                while source.polls.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("source did not begin polling");
        });
        drop(source);

        assert_eq!(unsafe { container.close() }, 0);
        assert_eq!(CLOSE_STOP_COUNT.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn given_shutdown_reason_without_close_should_not_notify_runtime() {
        SHUTDOWN_STOP_COUNT.store(0, Ordering::SeqCst);
        StopNotification {
            plugin_id: 36,
            callback: Some(record_shutdown_stop),
            closing: Arc::new(AtomicBool::new(false)),
        }
        .report(SourceStopReason::Shutdown);
        assert_eq!(SHUTDOWN_STOP_COUNT.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn given_nack_limit_during_close_should_not_notify_runtime() {
        CLOSING_NACK_STOP_COUNT.store(0, Ordering::SeqCst);
        let nack_entered = Arc::new(Notify::new());
        let finish_nack = Arc::new(Notify::new());
        let mut container = SourceContainer::<TestSource>::new(37);
        let config = b"{}";
        assert_eq!(
            unsafe {
                container.open(
                    37,
                    config.as_ptr(),
                    config.len(),
                    std::ptr::null(),
                    0,
                    ignore_log,
                    |_, _: serde_json::Value, _| TestSource {
                        batch_policy: test_policy().with_max_consecutive_nacks(NonZeroU32::new(1)),
                        nack_pause: Some((Arc::clone(&nack_entered), Arc::clone(&finish_nack))),
                        ..TestSource::default()
                    },
                )
            },
            0
        );
        assert_eq!(
            container.register_stop_callback(record_closing_nack_stop),
            0
        );
        assert_eq!(unsafe { container.handle(reject_batch) }, 0);
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(2), nack_entered.notified())
                .await
                .expect("source did not enter NACK handling");
        });

        let closing = Arc::clone(&container.closing);
        let close_thread = std::thread::spawn(move || unsafe { container.close() });
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while !closing.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("close did not mark the source as closing");
        });
        finish_nack.notify_one();
        assert_eq!(
            close_thread.join().expect("source close thread panicked"),
            0
        );
        assert_eq!(CLOSING_NACK_STOP_COUNT.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn given_poll_panic_should_notify_runtime_once_as_unexpected() {
        PANIC_STOP_COUNT.store(0, Ordering::SeqCst);
        PANIC_STOP_REASON.store(u32::MAX, Ordering::SeqCst);
        let mut container = SourceContainer::<TestSource>::new(38);
        let config = b"{}";
        assert_eq!(
            unsafe {
                container.open(
                    38,
                    config.as_ptr(),
                    config.len(),
                    std::ptr::null(),
                    0,
                    ignore_log,
                    |_, _: serde_json::Value, _| TestSource {
                        panic_on_poll: AtomicBool::new(true),
                        ..TestSource::default()
                    },
                )
            },
            0
        );
        assert_eq!(container.register_stop_callback(record_panic_stop), 0);
        assert_eq!(unsafe { container.handle(accept_batch) }, 0);
        assert_eq!(container.register_stop_callback(record_panic_stop), -1);
        get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(1), async {
                while PANIC_STOP_COUNT.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("poll panic should report a stop");
        });
        assert_eq!(
            PANIC_STOP_REASON.load(Ordering::SeqCst),
            SourceStopReason::Unexpected as u32
        );
        assert_eq!(unsafe { container.close() }, 0);
        assert_eq!(PANIC_STOP_COUNT.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn source_stop_reasons_should_keep_their_wire_bytes() {
        for (reason, byte) in [
            (SourceStopReason::Unexpected, 0),
            (SourceStopReason::NackLimit, 1),
            (SourceStopReason::BatchResultError, 2),
            (SourceStopReason::ResultChannelClosed, 3),
            (SourceStopReason::RegistrationFailed, 4),
            (SourceStopReason::HandlerFailed, 5),
            (SourceStopReason::Shutdown, 6),
        ] {
            assert_eq!(reason as u8, byte);
            assert_eq!(SourceStopReason::from(byte), reason);
        }
        assert_eq!(
            SourceStopReason::from(u8::MAX),
            SourceStopReason::Unexpected
        );
    }

    fn test_policy() -> BatchPolicy {
        BatchPolicy {
            result_timeout: Duration::from_millis(500),
            nack_retry_delay: Duration::from_millis(1),
            max_nack_retry_delay: Duration::from_millis(2),
            max_consecutive_nacks: test_nack_limit(),
        }
    }

    fn test_nack_limit() -> Option<NonZeroU32> {
        NonZeroU32::new(MAX_CONSECUTIVE_NACKS)
    }

    #[derive(Debug, Default)]
    struct TestSource {
        polls: AtomicUsize,
        results: Mutex<Vec<SourceBatchResult>>,
        fail_batch_result: AtomicBool,
        /// How many of the first polls return an error.
        failing_polls: usize,
        panic_on_poll: AtomicBool,
        panic_on_batch_result: AtomicBool,
        panic_on_batch_result_with_payload_that_panics_on_drop: AtomicBool,
        close_error: Option<crate::Error>,
        batch_result_delay: Duration,
        batch_policy: BatchPolicy,
        nack_pause: Option<(Arc<Notify>, Arc<Notify>)>,
        batches: Mutex<VecDeque<ProducedMessages>>,
    }

    #[async_trait::async_trait]
    impl Source for TestSource {
        async fn open(&mut self) -> Result<(), crate::Error> {
            Ok(())
        }

        fn batch_policy(&self) -> BatchPolicy {
            self.batch_policy
        }

        async fn poll(&self) -> Result<ProducedMessages, crate::Error> {
            let previous_polls = self.polls.fetch_add(1, Ordering::SeqCst);
            assert!(!self.panic_on_poll.load(Ordering::SeqCst));
            if previous_polls < self.failing_polls {
                return Err(crate::Error::Storage("the poll fails".to_owned()));
            }
            let planned = self
                .batches
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            Ok(planned.unwrap_or_else(|| ProducedMessages {
                schema: Schema::Raw,
                messages: Vec::new(),
                state: None,
            }))
        }

        async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), crate::Error> {
            assert!(!self.panic_on_batch_result.load(Ordering::SeqCst));
            if self
                .panic_on_batch_result_with_payload_that_panics_on_drop
                .load(Ordering::SeqCst)
            {
                std::panic::panic_any(PanicsOnDrop);
            }
            if result == SourceBatchResult::Nack
                && let Some((entered, finish)) = &self.nack_pause
            {
                entered.notify_one();
                finish.notified().await;
            }
            if !self.batch_result_delay.is_zero() {
                tokio::time::sleep(self.batch_result_delay).await;
            }
            self.results
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(result);
            if self.fail_batch_result.load(Ordering::SeqCst) {
                return Err(crate::Error::Storage(
                    "failed to apply batch result".to_string(),
                ));
            }
            Ok(())
        }

        async fn close(&mut self) -> Result<(), crate::Error> {
            self.close_error.clone().map_or(Ok(()), Err)
        }
    }

    /// A panic payload whose `Drop` panics again.
    struct PanicsOnDrop;

    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("the panic payload panics while it is dropped");
        }
    }

    extern "C" fn ignore_log(
        _level: u8,
        _target_ptr: *const u8,
        _target_len: usize,
        _message_ptr: *const u8,
        _message_len: usize,
    ) {
    }

    #[test]
    fn given_custom_source_policy_when_opened_should_capture_nack_limit() {
        let mut container = SourceContainer::<TestSource>::new(31);
        let config = b"{}";
        let result = unsafe {
            container.open(
                31,
                config.as_ptr(),
                config.len(),
                std::ptr::null(),
                0,
                ignore_log,
                |_, _: serde_json::Value, _| TestSource {
                    batch_policy: BatchPolicy::default().with_max_consecutive_nacks(None),
                    ..TestSource::default()
                },
            )
        };

        assert_eq!(result, 0);
        assert_eq!(container.batch_policy.max_consecutive_nacks(), None);
        assert_eq!(unsafe { container.close() }, 0);
    }

    #[test]
    fn given_no_nack_limit_when_completing_six_nacks_should_not_stop() {
        let mut container = SourceContainer::<TestSource>::new(34);
        let config = b"{}";
        assert_eq!(
            unsafe {
                container.open(
                    34,
                    config.as_ptr(),
                    config.len(),
                    std::ptr::null(),
                    0,
                    ignore_log,
                    |_, _: serde_json::Value, _| TestSource {
                        batch_policy: test_policy().with_max_consecutive_nacks(None),
                        ..TestSource::default()
                    },
                )
            },
            0
        );

        for batch_id in 1..=6 {
            let (result_sender, result_receiver) = oneshot::channel();
            *lock_pending_batch(&container.pending_batch) = Some(PendingBatch {
                id: batch_id,
                result_sender,
                result_received: false,
                proves_delivery: true,
            });
            assert_eq!(
                container.complete_batch(batch_id, SourceBatchResult::Nack as u8),
                0
            );
            assert_eq!(
                get_runtime()
                    .block_on(result_receiver)
                    .expect("batch completion should be delivered"),
                BatchCompletion::Applied(SourceBatchResult::Nack)
            );
        }
        assert_eq!(container.consecutive_nacks.load(Ordering::Relaxed), 6);
        assert_eq!(unsafe { container.close() }, 0);
    }

    async fn complete_test_batch(
        pending_batch: Arc<Mutex<Option<PendingBatch>>>,
        source: Arc<TestSource>,
        consecutive_nacks: Arc<AtomicU32>,
        batch_id: u64,
        result: SourceBatchResult,
        plugin_id: u32,
    ) -> i32 {
        tokio::task::spawn_blocking(move || {
            complete_pending_batch(
                &pending_batch,
                &source,
                &consecutive_nacks,
                batch_id,
                result as u8,
                plugin_id,
                test_nack_limit(),
            )
        })
        .await
        .expect("batch result task should complete")
    }

    #[test]
    fn given_batch_without_result_should_not_poll_again() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let pending_for_task = Arc::clone(&pending_batch);
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let nacks_for_task = Arc::clone(&consecutive_nacks);
            let (shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();

            let source_for_task = Arc::clone(&source);
            let task = tokio::spawn(handle_messages(
                7,
                source_for_task,
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    0
                },
                shutdown_receiver,
                pending_for_task,
                nacks_for_task,
                test_policy(),
                None,
            ));

            let batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("first batch was not sent")
                .expect("batch channel closed");
            assert_eq!(batch_id, 1);
            assert_eq!(source.polls.load(Ordering::SeqCst), 1);
            assert!(
                tokio::time::timeout(Duration::from_millis(50), batch_receiver.recv())
                    .await
                    .is_err(),
                "source polled again before the first batch was completed"
            );

            assert_eq!(
                complete_test_batch(
                    Arc::clone(&pending_batch),
                    Arc::clone(&source),
                    Arc::clone(&consecutive_nacks),
                    batch_id,
                    SourceBatchResult::Ack,
                    7,
                )
                .await,
                0
            );
            let next_batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("source did not poll after ACK")
                .expect("batch channel closed");
            assert_eq!(next_batch_id, 2);

            shutdown_sender
                .send(())
                .expect("source task should remain active");
            task.await.expect("source task failed");
            assert_eq!(
                *source
                    .results
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
                vec![SourceBatchResult::Ack, SourceBatchResult::Nack]
            );
        });
    }

    #[test]
    fn given_nack_when_batch_is_pending_should_allow_redelivery() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let pending_for_task = Arc::clone(&pending_batch);
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let nacks_for_task = Arc::clone(&consecutive_nacks);
            let (shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();

            let source_for_task = Arc::clone(&source);
            let task = tokio::spawn(handle_messages(
                9,
                source_for_task,
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    0
                },
                shutdown_receiver,
                pending_for_task,
                nacks_for_task,
                test_policy(),
                None,
            ));

            let batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("first batch was not sent")
                .expect("batch channel closed");
            assert_eq!(
                complete_test_batch(
                    Arc::clone(&pending_batch),
                    Arc::clone(&source),
                    Arc::clone(&consecutive_nacks),
                    batch_id,
                    SourceBatchResult::Nack,
                    9,
                )
                .await,
                0
            );
            let next_batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("source did not poll after NACK")
                .expect("batch channel closed");
            assert_eq!(next_batch_id, 2);

            shutdown_sender
                .send(())
                .expect("source task should remain active");
            task.await.expect("source task failed");
            assert_eq!(
                *source
                    .results
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
                vec![SourceBatchResult::Nack, SourceBatchResult::Nack]
            );
        });
    }

    #[test]
    fn given_mismatched_batch_id_should_reject_result() {
        let source = Arc::new(TestSource::default());
        let consecutive_nacks = Arc::new(AtomicU32::new(0));
        let pending_batch = Mutex::new(None);
        let (result_sender, result_receiver) = oneshot::channel();
        *lock_pending_batch(&pending_batch) = Some(PendingBatch {
            id: 41,
            result_sender,
            result_received: false,
            proves_delivery: true,
        });

        assert_eq!(
            complete_pending_batch(
                &pending_batch,
                &source,
                &consecutive_nacks,
                42,
                SourceBatchResult::Ack as u8,
                11,
                test_nack_limit(),
            ),
            -1
        );
        assert_eq!(
            complete_pending_batch(
                &pending_batch,
                &source,
                &consecutive_nacks,
                41,
                SourceBatchResult::Ack as u8,
                11,
                test_nack_limit(),
            ),
            0
        );

        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        assert_eq!(
            runtime
                .block_on(result_receiver)
                .expect("batch result sender was dropped"),
            BatchCompletion::Applied(SourceBatchResult::Ack)
        );
    }

    #[test]
    fn given_unknown_result_code_should_complete_batch_as_nack() {
        let source = Arc::new(TestSource::default());
        let consecutive_nacks = Arc::new(AtomicU32::new(0));
        let pending_batch = Mutex::new(None);
        let (result_sender, result_receiver) = oneshot::channel();
        *lock_pending_batch(&pending_batch) = Some(PendingBatch {
            id: 51,
            result_sender,
            result_received: false,
            proves_delivery: true,
        });

        assert_eq!(
            complete_pending_batch(
                &pending_batch,
                &source,
                &consecutive_nacks,
                51,
                99,
                17,
                test_nack_limit(),
            ),
            -1
        );

        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        assert_eq!(
            runtime
                .block_on(result_receiver)
                .expect("batch result sender was dropped"),
            BatchCompletion::Applied(SourceBatchResult::Nack)
        );
        assert_eq!(
            *source
                .results
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
            vec![SourceBatchResult::Nack]
        );
    }

    #[test]
    fn given_result_timeout_should_keep_batch_pending_until_result() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let (_shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
            let policy = BatchPolicy {
                result_timeout: Duration::from_millis(10),
                ..test_policy()
            };

            let task = tokio::spawn(handle_messages(
                19,
                Arc::clone(&source),
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    0
                },
                shutdown_receiver,
                Arc::clone(&pending_batch),
                Arc::clone(&consecutive_nacks),
                policy,
                None,
            ));

            assert_eq!(batch_receiver.recv().await, Some(1));
            assert!(
                tokio::time::timeout(Duration::from_millis(50), batch_receiver.recv())
                    .await
                    .is_err(),
                "source must not poll again without a runtime result"
            );
            assert_eq!(source.polls.load(Ordering::Relaxed), 1);
            assert_eq!(consecutive_nacks.load(Ordering::Relaxed), 0);
            assert_eq!(
                lock_pending_batch(&pending_batch)
                    .as_ref()
                    .map(|batch| batch.id),
                Some(1)
            );
            assert_eq!(
                *source
                    .results
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
                Vec::<SourceBatchResult>::new()
            );

            assert_eq!(
                complete_test_batch(
                    Arc::clone(&pending_batch),
                    Arc::clone(&source),
                    Arc::clone(&consecutive_nacks),
                    1,
                    SourceBatchResult::Ack,
                    19,
                )
                .await,
                0
            );
            assert_eq!(batch_receiver.recv().await, Some(2));

            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        });
    }

    #[test]
    fn given_result_received_before_timeout_when_hook_finishes_late_should_continue_polling() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource {
                batch_result_delay: Duration::from_millis(200),
                ..TestSource::default()
            });
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let (_shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
            let policy = BatchPolicy {
                result_timeout: Duration::from_millis(100),
                ..test_policy()
            };

            let task = tokio::spawn(handle_messages(
                29,
                Arc::clone(&source),
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    0
                },
                shutdown_receiver,
                Arc::clone(&pending_batch),
                Arc::clone(&consecutive_nacks),
                policy,
                None,
            ));

            let batch_id = batch_receiver
                .recv()
                .await
                .expect("first batch should be sent");
            assert_eq!(
                complete_test_batch(
                    Arc::clone(&pending_batch),
                    Arc::clone(&source),
                    Arc::clone(&consecutive_nacks),
                    batch_id,
                    SourceBatchResult::Ack,
                    29,
                )
                .await,
                0
            );
            let next_batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("source did not poll after the received ACK was applied")
                .expect("batch channel closed");
            assert_eq!(next_batch_id, 2);

            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        });
    }

    #[test]
    fn given_batch_result_handler_failure_should_stop_polling() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource {
                fail_batch_result: AtomicBool::new(true),
                ..TestSource::default()
            });
            let pending_batch = Arc::new(Mutex::new(None));
            let pending_for_task = Arc::clone(&pending_batch);
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let nacks_for_task = Arc::clone(&consecutive_nacks);
            let (_shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();

            let source_for_task = Arc::clone(&source);
            let task = tokio::spawn(handle_messages(
                13,
                source_for_task,
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    0
                },
                shutdown_receiver,
                pending_for_task,
                nacks_for_task,
                test_policy(),
                None,
            ));

            let batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("first batch was not sent")
                .expect("batch channel closed");
            assert_eq!(
                complete_test_batch(
                    Arc::clone(&pending_batch),
                    Arc::clone(&source),
                    Arc::clone(&consecutive_nacks),
                    batch_id,
                    SourceBatchResult::Nack,
                    13,
                )
                .await,
                BATCH_RESULT_STOPS_SOURCE
            );
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .expect("source task did not stop after batch result failure")
                .expect("source task failed");

            assert_eq!(source.polls.load(Ordering::SeqCst), 1);
            assert_eq!(
                *source
                    .results
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
                vec![SourceBatchResult::Nack]
            );
        });
    }

    #[test]
    fn given_repeated_nacks_when_limit_is_reached_should_stop() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let consecutive_nacks = AtomicU32::new(0);

            for expected_count in 1..MAX_CONSECUTIVE_NACKS {
                assert_eq!(
                    apply_batch_result(
                        &source,
                        &consecutive_nacks,
                        SourceBatchResult::Nack,
                        false,
                        23,
                        test_nack_limit(),
                    )
                    .await,
                    BatchCompletion::Applied(SourceBatchResult::Nack)
                );
                assert_eq!(consecutive_nacks.load(Ordering::Relaxed), expected_count);
            }

            assert_eq!(
                apply_batch_result(
                    &source,
                    &consecutive_nacks,
                    SourceBatchResult::Nack,
                    false,
                    23,
                    test_nack_limit(),
                )
                .await,
                BatchCompletion::Stop(SourceStopReason::NackLimit)
            );
            assert_eq!(
                consecutive_nacks.load(Ordering::Relaxed),
                MAX_CONSECUTIVE_NACKS
            );
        });
    }

    #[test]
    fn given_no_nack_limit_when_repeated_nacks_should_keep_polling() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let consecutive_nacks = AtomicU32::new(0);

            for expected_count in 1..=MAX_CONSECUTIVE_NACKS + 1 {
                assert_eq!(
                    apply_batch_result(
                        &source,
                        &consecutive_nacks,
                        SourceBatchResult::Nack,
                        false,
                        23,
                        None,
                    )
                    .await,
                    BatchCompletion::Applied(SourceBatchResult::Nack)
                );
                assert_eq!(consecutive_nacks.load(Ordering::Relaxed), expected_count);
            }
        });
    }

    #[test]
    fn given_result_hook_failure_should_stop_even_without_nack_limit() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource {
                fail_batch_result: AtomicBool::new(true),
                ..TestSource::default()
            });
            let consecutive_nacks = AtomicU32::new(0);

            assert_eq!(
                apply_batch_result(
                    &source,
                    &consecutive_nacks,
                    SourceBatchResult::Nack,
                    false,
                    23,
                    None,
                )
                .await,
                BatchCompletion::Stop(SourceStopReason::BatchResultError)
            );
            assert_eq!(consecutive_nacks.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn given_no_nack_limit_when_callback_rejects_batches_should_poll_past_default_limit() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let (shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
            let policy = test_policy().with_max_consecutive_nacks(None);

            let task = tokio::spawn(handle_messages(
                23,
                Arc::clone(&source),
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    -1
                },
                shutdown_receiver,
                pending_batch,
                Arc::clone(&consecutive_nacks),
                policy,
                None,
            ));

            for expected_batch_id in 1..=u64::from(MAX_CONSECUTIVE_NACKS + 1) {
                let batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                    .await
                    .expect("source stopped polling after repeated NACKs");
                assert_eq!(batch_id, Some(expected_batch_id));
            }

            shutdown_sender
                .send(())
                .expect("source task should still be running");
            task.await.expect("source task should shut down cleanly");
            assert!(
                consecutive_nacks.load(Ordering::Relaxed) >= MAX_CONSECUTIVE_NACKS,
                "the source should have handled more NACKs than the default limit"
            );
        });
    }

    #[test]
    fn given_unlimited_nacks_when_shutdown_during_backoff_should_stop_promptly() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let (shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
            let policy = BatchPolicy {
                nack_retry_delay: Duration::from_secs(10),
                max_nack_retry_delay: Duration::from_secs(10),
                ..test_policy().with_max_consecutive_nacks(None)
            };

            let task = tokio::spawn(handle_messages(
                23,
                source,
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    -1
                },
                shutdown_receiver,
                pending_batch,
                consecutive_nacks,
                policy,
                None,
            ));

            let batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("source should submit a batch");
            assert_eq!(batch_id, Some(1));
            shutdown_sender
                .send(())
                .expect("source task should still be running");
            tokio::time::timeout(Duration::from_millis(500), task)
                .await
                .expect("shutdown should interrupt NACK backoff")
                .expect("source task should shut down cleanly");
        });
    }

    #[test]
    fn given_runtime_nack_when_shutdown_during_backoff_should_stop_promptly() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let (shutdown_sender, shutdown_receiver) = watch::channel(());
            let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
            let policy = BatchPolicy {
                nack_retry_delay: Duration::from_secs(10),
                max_nack_retry_delay: Duration::from_secs(10),
                ..test_policy().with_max_consecutive_nacks(None)
            };

            let task = tokio::spawn(handle_messages(
                24,
                Arc::clone(&source),
                move |_, batch_id, _, _| {
                    batch_sender
                        .send(batch_id)
                        .expect("batch receiver should remain open");
                    0
                },
                shutdown_receiver,
                Arc::clone(&pending_batch),
                Arc::clone(&consecutive_nacks),
                policy,
                None,
            ));

            assert_eq!(batch_receiver.recv().await, Some(1));
            assert_eq!(
                complete_test_batch(
                    Arc::clone(&pending_batch),
                    Arc::clone(&source),
                    Arc::clone(&consecutive_nacks),
                    1,
                    SourceBatchResult::Nack,
                    24,
                )
                .await,
                0
            );
            shutdown_sender
                .send(())
                .expect("source task should still be running");
            assert_eq!(
                tokio::time::timeout(Duration::from_millis(500), task)
                    .await
                    .expect("shutdown should interrupt result-NACK backoff")
                    .expect("source task should complete"),
                SourceStopReason::Shutdown
            );
            assert_eq!(source.polls.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn given_nack_backoff_when_shutdown_should_interrupt_shared_delay() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let consecutive_nacks = AtomicU32::new(1);
            let policy = BatchPolicy {
                nack_retry_delay: Duration::from_secs(10),
                max_nack_retry_delay: Duration::from_secs(10),
                ..test_policy()
            };
            let (shutdown_sender, mut shutdown_receiver) = watch::channel(());
            let waiting = tokio::spawn(async move {
                sleep_after_nack(&consecutive_nacks, policy, &mut shutdown_receiver).await
            });
            shutdown_sender
                .send(())
                .expect("delay should still be active");
            assert!(
                tokio::time::timeout(Duration::from_millis(500), waiting)
                    .await
                    .expect("shutdown should interrupt shared NACK delay")
                    .expect("delay task should complete")
            );
        });
    }

    #[test]
    fn given_serialization_failure_when_shutdown_during_backoff_should_stop_promptly() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(0));
            let (shutdown_sender, shutdown_receiver) = watch::channel(());
            let policy = BatchPolicy {
                nack_retry_delay: Duration::from_secs(10),
                max_nack_retry_delay: Duration::from_secs(10),
                ..test_policy().with_max_consecutive_nacks(None)
            };

            let source_for_task = Arc::clone(&source);
            let nacks_for_task = Arc::clone(&consecutive_nacks);
            let task = tokio::spawn(handle_messages_with_serializer(
                25,
                source_for_task,
                |_, _, _, _| panic!("serialization failure must prevent the callback"),
                shutdown_receiver,
                BatchTracking {
                    pending_batch,
                    consecutive_nacks: nacks_for_task,
                },
                policy,
                None,
                |_| Err(postcard::Error::SerdeSerCustom),
            ));

            tokio::time::timeout(Duration::from_secs(1), async {
                while consecutive_nacks.load(Ordering::Relaxed) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("serialization failure should NACK the batch");
            shutdown_sender
                .send(())
                .expect("source task should still be running");
            assert_eq!(
                tokio::time::timeout(Duration::from_millis(500), task)
                    .await
                    .expect("shutdown should interrupt serialization-failure backoff")
                    .expect("source task should complete"),
                SourceStopReason::Shutdown
            );
            assert_eq!(source.polls.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn given_custom_nack_limit_when_reached_should_stop() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let consecutive_nacks = AtomicU32::new(1);

            assert_eq!(
                apply_batch_result(
                    &source,
                    &consecutive_nacks,
                    SourceBatchResult::Nack,
                    false,
                    23,
                    NonZeroU32::new(2),
                )
                .await,
                BatchCompletion::Stop(SourceStopReason::NackLimit)
            );
        });
    }

    #[test]
    fn given_ack_after_nack_should_reset_consecutive_nacks() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let consecutive_nacks = AtomicU32::new(3);

            assert_eq!(
                apply_batch_result(
                    &source,
                    &consecutive_nacks,
                    SourceBatchResult::Ack,
                    true,
                    29,
                    test_nack_limit(),
                )
                .await,
                BatchCompletion::Applied(SourceBatchResult::Ack)
            );
            assert_eq!(consecutive_nacks.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn given_an_empty_ack_between_nacks_when_the_limit_is_reached_should_stop_the_source() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        let reason = runtime.block_on(run_batches(&[
            (1, None, SourceBatchResult::Nack),
            (1, None, SourceBatchResult::Nack),
            (1, None, SourceBatchResult::Nack),
            (1, None, SourceBatchResult::Nack),
            (0, None, SourceBatchResult::Ack),
            (1, None, SourceBatchResult::Nack),
        ]));

        assert_eq!(
            reason,
            Some(SourceStopReason::NackLimit),
            "an acknowledged batch without messages or state proves no delivery"
        );
    }

    #[test]
    fn given_an_empty_ack_with_state_between_nacks_should_reset_the_limit() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        let reason = runtime.block_on(run_batches(&[
            (1, None, SourceBatchResult::Nack),
            (1, None, SourceBatchResult::Nack),
            (1, None, SourceBatchResult::Nack),
            (1, None, SourceBatchResult::Nack),
            (0, Some(1), SourceBatchResult::Ack),
            (1, None, SourceBatchResult::Nack),
        ]));

        assert_eq!(
            reason, None,
            "a saved checkpoint shows that the state store works again"
        );
    }

    #[test]
    fn given_the_nack_that_reaches_the_limit_when_completed_should_report_it_applied() {
        let runtime = tokio::runtime::Runtime::new().expect("failed to create test runtime");
        runtime.block_on(async {
            let source = Arc::new(TestSource::default());
            let pending_batch = Arc::new(Mutex::new(None));
            let consecutive_nacks = Arc::new(AtomicU32::new(MAX_CONSECUTIVE_NACKS - 1));
            let _receiver = register_pending_batch(&pending_batch, 7, true);

            let result_code = complete_test_batch(
                pending_batch,
                Arc::clone(&source),
                consecutive_nacks,
                7,
                SourceBatchResult::Nack,
                42,
            )
            .await;

            assert_eq!(result_code, BATCH_RESULT_STOPS_SOURCE);
            assert_eq!(
                *source
                    .results
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
                vec![SourceBatchResult::Nack]
            );
        });
    }

    #[test]
    fn given_a_result_and_a_stop_ready_together_should_not_poll_again() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("failed to create test runtime");
        for _ in 0..40 {
            runtime.block_on(async {
                let source = Arc::new(TestSource::default());
                let pending_batch = Arc::new(Mutex::new(None));
                let consecutive_nacks = Arc::new(AtomicU32::new(0));
                let (shutdown_sender, shutdown_receiver) = watch::channel(());
                let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
                let task = tokio::spawn(handle_messages(
                    43,
                    Arc::clone(&source),
                    move |_, batch_id, _, _| {
                        batch_sender
                            .send(batch_id)
                            .expect("batch receiver should remain open");
                        0
                    },
                    shutdown_receiver,
                    Arc::clone(&pending_batch),
                    Arc::clone(&consecutive_nacks),
                    test_policy(),
                    None,
                ));
                assert_eq!(batch_receiver.recv().await, Some(1));

                // The thread of this runtime blocks until both are ready, so the poll task sees
                // them together.
                let completion = std::thread::spawn({
                    let source = Arc::clone(&source);
                    move || {
                        complete_pending_batch(
                            &pending_batch,
                            &source,
                            &consecutive_nacks,
                            1,
                            SourceBatchResult::Ack as u8,
                            43,
                            test_nack_limit(),
                        )
                    }
                });
                assert_eq!(completion.join().expect("the result should complete"), 0);
                shutdown_sender
                    .send(())
                    .expect("source task should still be running");

                let reason = tokio::time::timeout(Duration::from_secs(1), task)
                    .await
                    .expect("the source should stop")
                    .expect("the poll task should not panic");
                assert_eq!(reason, SourceStopReason::Shutdown);
                assert_eq!(
                    source.polls.load(Ordering::SeqCst),
                    1,
                    "no poll may start once the stop is pending"
                );
            });
        }
    }

    fn planned_batch(message_count: usize, state: Option<u8>) -> ProducedMessages {
        ProducedMessages {
            schema: Schema::Raw,
            messages: (0..message_count)
                .map(|_| ProducedMessage {
                    id: None,
                    checksum: None,
                    timestamp: None,
                    origin_timestamp: None,
                    headers: None,
                    payload: vec![1],
                })
                .collect(),
            state: state.map(|marker| ConnectorState(vec![marker])),
        }
    }

    /// Polls batches of the planned message count and state with the default NACK limit and
    /// answers each one with its result. Returns the reason the source stopped for, or `None`
    /// while it still runs.
    async fn run_batches(
        plan: &[(usize, Option<u8>, SourceBatchResult)],
    ) -> Option<SourceStopReason> {
        let source = Arc::new(TestSource {
            batches: Mutex::new(
                plan.iter()
                    .map(|(message_count, state, _)| planned_batch(*message_count, *state))
                    .collect(),
            ),
            ..TestSource::default()
        });
        let pending_batch = Arc::new(Mutex::new(None));
        let consecutive_nacks = Arc::new(AtomicU32::new(0));
        let (_shutdown_sender, shutdown_receiver) = watch::channel(());
        let (batch_sender, mut batch_receiver) = mpsc::unbounded_channel();
        let mut task = tokio::spawn(handle_messages(
            44,
            Arc::clone(&source),
            move |_, batch_id, _, _| {
                if batch_sender.send(batch_id).is_ok() {
                    0
                } else {
                    -1
                }
            },
            shutdown_receiver,
            Arc::clone(&pending_batch),
            Arc::clone(&consecutive_nacks),
            test_policy(),
            None,
        ));
        for (_, _, result) in plan {
            let batch_id = tokio::time::timeout(Duration::from_secs(1), batch_receiver.recv())
                .await
                .expect("the source should poll the planned batch")
                .expect("batch channel closed");
            complete_test_batch(
                Arc::clone(&pending_batch),
                Arc::clone(&source),
                Arc::clone(&consecutive_nacks),
                batch_id,
                *result,
                44,
            )
            .await;
        }
        let stopped = tokio::time::timeout(Duration::from_millis(200), &mut task).await;
        task.abort();
        stopped
            .ok()
            .map(|joined| joined.expect("the poll task should not panic"))
    }

    #[test]
    fn given_consecutive_nacks_should_apply_capped_backoff() {
        let consecutive_nacks = AtomicU32::new(1);
        let policy = BatchPolicy {
            nack_retry_delay: Duration::from_millis(100),
            max_nack_retry_delay: Duration::from_millis(350),
            ..test_policy()
        };

        assert_eq!(
            nack_retry_delay(&consecutive_nacks, policy),
            Duration::from_millis(100)
        );
        consecutive_nacks.store(2, Ordering::Relaxed);
        assert_eq!(
            nack_retry_delay(&consecutive_nacks, policy),
            Duration::from_millis(200)
        );
        consecutive_nacks.store(3, Ordering::Relaxed);
        assert_eq!(
            nack_retry_delay(&consecutive_nacks, policy),
            Duration::from_millis(350)
        );
        consecutive_nacks.store(4, Ordering::Relaxed);
        assert_eq!(
            nack_retry_delay(&consecutive_nacks, policy),
            Duration::from_millis(350)
        );
    }
}
