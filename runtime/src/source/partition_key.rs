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

//! Keyed source partitioning: a stream with a `partition_key_header` places each message by the
//! value of that header, see `StreamProducerConfig::partition_key_header`.

use futures::StreamExt;
use iggy::prelude::{
    Client, HeaderKey, HeaderValue, Identifier, IggyClient, IggyError, IggyMessage, IggyProducer,
    Partitioning, TopicClient,
};
use iggy_common::{BINARY_OPERATION_TIMEOUT, calculate_32};
use std::{
    collections::BTreeMap,
    future::Future,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::time::{self, timeout};
use tracing::warn;

use super::{connects_in_time, is_disconnected, send_with_failed_tail_retries};
use crate::RuntimeError;
use crate::configs::connectors::StreamProducerConfig;

/// The header that routes the messages of `stream` to partitions, or `None` when the stream
/// does not set one.
///
/// Rejects a fixed `partition_id` and `exactly_once`, which both send every message to one
/// partition.
pub(super) fn validate_partition_key_header(
    exactly_once: bool,
    stream: &StreamProducerConfig,
) -> Result<Option<HeaderKey>, RuntimeError> {
    let Some(name) = stream.partition_key_header.as_deref() else {
        return Ok(None);
    };
    let target = format!("{}/{}", stream.stream, stream.topic);
    if stream.partition_id.is_some() {
        return Err(RuntimeError::InvalidConfiguration(format!(
            "Source stream {target:?} sets both partition_id and partition_key_header. \
             partition_id sends every message to one partition, partition_key_header picks \
             the partition of each message by key. Remove one of them."
        )));
    }
    if exactly_once {
        return Err(RuntimeError::InvalidConfiguration(format!(
            "Source stream {target:?} sets partition_key_header, which exactly_once does not \
             support. An exactly-once source writes each batch to one partition under one \
             producer sequence, and keyed routing would split a batch across partitions."
        )));
    }
    HeaderKey::try_from(name).map(Some).map_err(|error| {
        RuntimeError::InvalidConfiguration(format!(
            "Invalid partition_key_header of {} bytes for source stream {target:?}, a header name \
             has 1 to 255 bytes: {error}",
            name.len()
        ))
    })
}

/// The shortest time between two warnings about batches without any key.
pub(super) const UNKEYED_WARNING_INTERVAL: Duration = Duration::from_secs(300);

/// Rate-limits the warning about a batch of a keyed stream that carries no key at all.
#[derive(Debug, Default)]
pub(super) struct UnkeyedWarning {
    warned_at: Option<Instant>,
}

impl UnkeyedWarning {
    /// Whether to warn at `now` about a sent batch of `prepared` messages: none has the key, and no
    /// warning went out in the last [`UNKEYED_WARNING_INTERVAL`].
    pub(super) fn due(&mut self, prepared: usize, without_key: u64, now: Instant) -> bool {
        if u64::try_from(prepared) != Ok(without_key)
            || self
                .warned_at
                .is_some_and(|at| now.duration_since(at) < UNKEYED_WARNING_INTERVAL)
        {
            return false;
        }
        self.warned_at = Some(now);
        true
    }
}

/// The messages of a stream with a `partition_key_header`, each with the hash of its key, `None`
/// for a message without the header.
pub(super) type KeyedBatch = Vec<(IggyMessage, Option<u32>)>;

/// The hash of a message's partition key, `None` when the message has no `header`.
///
/// The key is the raw bytes of the value, so a `Uint64` header hashes 8 bytes, not its decimal
/// text.
pub(super) fn partition_key_hash(
    headers: Option<&BTreeMap<HeaderKey, HeaderValue>>,
    header: &HeaderKey,
) -> Option<u32> {
    headers?
        .get(header)
        .map(|value| calculate_32(value.as_bytes()))
}

/// The partition of a key hash on a topic with `count` partitions.
///
/// This repeats the messages-key selection of the SDK and the server, `calculate_32(key) % count`
/// with 0-based partition ids, because no public core API maps a key to its partition. The
/// integration test `source_partition_key` compares it with messages-key sends of the SDK.
const fn key_partition(hash: u32, count: NonZeroU32) -> u32 {
    hash % count.get()
}

/// How long a partition count is used before the runtime reads it again.
const PARTITION_COUNT_MAX_AGE: Duration = Duration::from_secs(60);

/// How long the last count serves after a failed read before the runtime tries again.
const PARTITION_COUNT_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// How long a read can hold up a batch that the last count can place.
const PARTITION_COUNT_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);

/// The partition count of the topic, cached for [`PARTITION_COUNT_MAX_AGE`] so that partitions
/// added by another client get keys after that time. While reads fail, the last count serves.
#[derive(Debug, Default)]
pub(super) struct PartitionCount {
    /// The last count and when to read it again. `None` before the first read and after a missing
    /// partition, topic or stream.
    last: Option<(NonZeroU32, time::Instant)>,
}

impl PartitionCount {
    /// Drops the count when a keyed batch failed on a missing partition, topic or stream. Returns
    /// whether it did.
    fn observe(&mut self, result: &Result<(), IggyError>) -> bool {
        let missing = result.as_ref().is_err_and(is_missing_target);
        if missing {
            self.last = None;
        }
        missing
    }

    async fn get(
        &mut self,
        client: &impl PartitionCountSource,
        stream: &Identifier,
        topic: &Identifier,
    ) -> Result<NonZeroU32, IggyError> {
        if let Some((count, next_read)) = self.last
            && time::Instant::now() < next_read
        {
            return Ok(count);
        }
        // Taken, so a topic without partitions or a missing one leaves no count behind.
        let last = self.last.take();
        let read = client.topic_partition_count(stream, topic);
        let mut read = if last.is_some() {
            timeout(PARTITION_COUNT_REFRESH_TIMEOUT, read)
                .await
                .unwrap_or(Err(IggyError::TaskTimeout))
        } else {
            read.await
        };
        // Without a last count the batch fails before a send that would connect, so connect here.
        // Otherwise the replays can reach the NACK limit first.
        if last.is_none()
            && read.as_ref().is_err_and(is_disconnected)
            && connects_in_time(client.connect()).await
        {
            read = client.topic_partition_count(stream, topic).await;
        }
        let (count, valid_for) = match (read, last) {
            (Ok(Some(count)), _) => {
                let count = NonZeroU32::new(count).ok_or_else(|| {
                    IggyError::PartitionNotFound(0, topic.clone(), stream.clone())
                })?;
                (count, PARTITION_COUNT_MAX_AGE)
            }
            (Ok(None), _) => {
                return Err(IggyError::TopicIdNotFound(topic.clone(), stream.clone()));
            }
            // A read fails at once while the client reconnects, but the send that follows
            // retries and connects. So the last count serves. If it is too high, a send finds its
            // partition missing.
            (Err(error), Some((count, _))) => {
                warn!(
                    "Failed to read the partition count of {stream}/{topic}, using the last count \
                     {count}: {error}"
                );
                (count, PARTITION_COUNT_RETRY_INTERVAL)
            }
            (Err(error), None) => return Err(error),
        };
        // Counted from the end of the read, so a slow one does not use up the time.
        self.last = Some((count, time::Instant::now() + valid_for));
        Ok(count)
    }
}

/// Where [`PartitionCount`] reads the partition count of a topic. The tests use a fake.
trait PartitionCountSource: Sync {
    /// The count in the topic details, `None` when the topic does not exist.
    fn topic_partition_count(
        &self,
        stream: &Identifier,
        topic: &Identifier,
    ) -> impl Future<Output = Result<Option<u32>, IggyError>> + Send;

    /// Connects the client again when it lost its connection.
    fn connect(&self) -> impl Future<Output = Result<(), IggyError>> + Send;
}

impl PartitionCountSource for IggyClient {
    async fn topic_partition_count(
        &self,
        stream: &Identifier,
        topic: &Identifier,
    ) -> Result<Option<u32>, IggyError> {
        Ok(self
            .get_topic(stream, topic)
            .await?
            .map(|details| details.partitions_count))
    }

    async fn connect(&self) -> Result<(), IggyError> {
        Client::connect(self).await
    }
}

/// Whether a send to a given partition failed because the partition, its topic or its stream does
/// not exist, so a retry fails too.
fn is_missing_target(error: &IggyError) -> bool {
    let cause = if let IggyError::ProducerSendFailed { cause, .. } = error {
        cause.as_ref()
    } else {
        error
    };
    matches!(
        cause,
        IggyError::PartitionNotFound(..)
            | IggyError::TopicIdNotFound(..)
            | IggyError::StreamIdNotFound(..)
    )
}

/// Sends a batch of a stream with a `partition_key_header`, one send per partition.
///
/// On a missing partition, topic or stream it drops the count, so the replay reads it again. A
/// batch without any key needs no count.
pub(super) async fn send_keyed(
    producer: &IggyProducer,
    partition_count: &mut PartitionCount,
    client: &IggyClient,
    plugin_id: u32,
    batch: KeyedBatch,
) -> Result<(), IggyError> {
    send_keyed_with(
        partition_count,
        client,
        producer.stream(),
        producer.topic(),
        plugin_id,
        batch,
        |groups| {
            send_partition_groups(
                groups,
                plugin_id,
                client,
                |messages, partitioning| async move {
                    producer
                        .send_with_partitioning(messages, partitioning)
                        .await
                        .map(drop)
                },
                |op| client.resolve_operation(op, Instant::now() + BINARY_OPERATION_TIMEOUT),
            )
        },
    )
    .await
}

/// [`send_keyed`] with the count source and the group send as parameters.
async fn send_keyed_with<G, GroupsFut>(
    partition_count: &mut PartitionCount,
    counts: &impl PartitionCountSource,
    stream: &Identifier,
    topic: &Identifier,
    plugin_id: u32,
    batch: KeyedBatch,
    send_groups: G,
) -> Result<(), IggyError>
where
    G: FnOnce(PartitionGroups) -> GroupsFut + Send,
    GroupsFut: Future<Output = Result<(), IggyError>> + Send,
{
    let count = if batch.iter().any(|(_, key_hash)| key_hash.is_some()) {
        partition_count.get(counts, stream, topic).await?
    } else {
        // No key to place, so any count will do.
        NonZeroU32::MIN
    };
    let result = send_groups(group_by_partition(batch, count)).await;
    if partition_count.observe(&result) {
        warn!(
            "Source connector with ID: {plugin_id} could not send to {stream}/{topic}: the stream, \
             the topic or a partition is missing. The batch fails, and its replay reads the \
             partition count again."
        );
    }
    result
}

/// The messages of one batch by partition, in their order in the batch. `None` holds the messages
/// without the key header, which the producer partitions itself.
type PartitionGroups = BTreeMap<Option<u32>, Vec<IggyMessage>>;

/// Splits a batch into one group per partition, and one for the messages without a key. Messages
/// keep their batch order within a group.
fn group_by_partition(batch: KeyedBatch, count: NonZeroU32) -> PartitionGroups {
    let mut groups = PartitionGroups::new();
    for (message, key_hash) in batch {
        let partition = key_hash.map(|hash| key_partition(hash, count));
        groups.entry(partition).or_default().push(message);
    }
    groups
}

/// Partition groups of one batch that are sent at the same time.
///
/// A batch has at most one group per partition plus the unkeyed group. A direct send waits out
/// the linger time before it goes, so one group after another would drain a source on a topic
/// with many partitions slower than it produces.
const PARTITION_GROUP_SEND_CONCURRENCY: usize = 16;

/// Sends the partition groups of a batch, at most [`PARTITION_GROUP_SEND_CONCURRENCY`] at a time,
/// each in one send with failed-tail retries: a keyed group to its `partition_id`, the unkeyed
/// group with the producer's own partitioning.
///
/// After the first failure no new group starts and no group in flight retries, because the caller
/// NACKs the batch and the replay sends every group again. The groups in flight still finish. A
/// missing partition, topic or stream is returned over any other error, so that the caller drops
/// the partition count.
///
/// Groups can call `client.connect()` at the same time. The SDK shares one attempt between them.
async fn send_partition_groups<S, SendFut, R, ResolveFut>(
    groups: PartitionGroups,
    plugin_id: u32,
    client: &IggyClient,
    send: S,
    resolve: R,
) -> Result<(), IggyError>
where
    S: Fn(Vec<IggyMessage>, Option<Arc<Partitioning>>) -> SendFut + Sync,
    SendFut: Future<Output = Result<(), IggyError>> + Send,
    R: Fn(u64) -> ResolveFut + Sync,
    ResolveFut: Future<Output = Result<(), IggyError>> + Send,
{
    let failed = AtomicBool::new(false);
    let (send, resolve, failed) = (&send, &resolve, &failed);
    let mut sends = futures::stream::iter(groups)
        .map(|(partition, messages)| async move {
            if failed.load(Ordering::Acquire) {
                return Ok(());
            }
            let partitioning =
                partition.map(|partition| Arc::new(Partitioning::partition_id(partition)));
            let result = send_with_failed_tail_retries(
                messages,
                plugin_id,
                client,
                |cause| {
                    failed.load(Ordering::Acquire)
                        || (partition.is_some() && is_missing_target(cause))
                },
                |messages| send(messages, partitioning.clone()),
                resolve,
            )
            .await;
            if let Err(error) = &result {
                failed.store(true, Ordering::Release);
                let target = partition.map_or_else(
                    || "the messages without a key".to_owned(),
                    |partition| format!("a batch to partition {partition}"),
                );
                warn!("Source connector with ID: {plugin_id} failed to send {target}: {error}");
            }
            result
        })
        .buffer_unordered(PARTITION_GROUP_SEND_CONCURRENCY);
    let mut first_error: Option<IggyError> = None;
    // Drained even after a failure: dropping the stream would cancel sends that the server may
    // already have.
    while let Some(result) = sends.next().await {
        if let Err(error) = result
            && first_error
                .as_ref()
                .is_none_or(|kept| !is_missing_target(kept) && is_missing_target(&error))
        {
            first_error = Some(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
#[expect(unused_results, reason = "Tests verify state after each operation")]
mod tests {
    use super::*;
    use crate::source::MAX_FAILED_TAIL_RETRIES;
    use crate::source::tests::{
        failed_send, failed_send_with, header_key, markers, missing_partition, no_resolve,
        single_header, test_message,
    };
    use std::collections::HashMap;
    use std::future::ready;
    use std::sync::atomic::AtomicUsize;

    fn producer_stream(header: Option<&str>, partition_id: Option<u32>) -> StreamProducerConfig {
        StreamProducerConfig {
            stream: "stream".to_owned(),
            topic: "topic".to_owned(),
            partition_id,
            partition_key_header: header.map(str::to_owned),
            ..StreamProducerConfig::default()
        }
    }

    fn rejection(result: Result<Option<HeaderKey>, RuntimeError>) -> String {
        match result {
            Err(RuntimeError::InvalidConfiguration(message)) => message,
            other => panic!("expected an invalid configuration, got {other:?}"),
        }
    }

    #[test]
    fn given_no_partition_key_header_should_keep_the_default_partitioning() {
        assert_eq!(
            validate_partition_key_header(false, &producer_stream(None, None)).ok(),
            Some(None)
        );
        assert_eq!(
            validate_partition_key_header(false, &producer_stream(None, Some(2))).ok(),
            Some(None)
        );
        assert_eq!(
            validate_partition_key_header(true, &producer_stream(None, Some(0))).ok(),
            Some(None)
        );
        assert_eq!(
            validate_partition_key_header(false, &producer_stream(Some("host"), None)).ok(),
            Some(Some(header_key("host")))
        );
    }

    #[test]
    fn given_partition_id_and_partition_key_header_should_reject_the_stream() {
        let message = rejection(validate_partition_key_header(
            false,
            &producer_stream(Some("host"), Some(0)),
        ));

        assert!(message.contains("stream/topic"), "{message}");
        assert!(message.contains("partition_id"), "{message}");
        assert!(message.contains("partition_key_header"), "{message}");
    }

    #[test]
    fn given_exactly_once_and_partition_key_header_should_reject_the_stream() {
        let message = rejection(validate_partition_key_header(
            true,
            &producer_stream(Some("host"), None),
        ));

        assert!(message.contains("stream/topic"), "{message}");
        assert!(message.contains("exactly_once"), "{message}");
    }

    #[test]
    fn given_empty_partition_key_header_should_reject_the_stream() {
        let message = rejection(validate_partition_key_header(
            false,
            &producer_stream(Some(""), None),
        ));

        assert!(
            message.contains("Invalid partition_key_header"),
            "{message}"
        );
    }

    #[test]
    fn given_too_long_partition_key_header_should_name_only_its_length() {
        let name = "x".repeat(256);
        let mut stream = producer_stream(Some(&name), None);
        stream.topic = "line\nbreak".to_owned();

        let message = rejection(validate_partition_key_header(false, &stream));

        assert!(message.contains("of 256 bytes"), "{message}");
        assert!(!message.contains(&name), "{message}");
        assert!(!message.contains('\n'), "{message}");
    }

    #[test]
    fn given_batches_without_any_key_should_warn_at_most_once_per_interval() {
        let start = Instant::now();
        let mut warning = UnkeyedWarning::default();

        // Only a batch with no key at all warns.
        assert!(!warning.due(3, 2, start));
        assert!(warning.due(3, 3, start));
        // Within the interval the next keyless batch stays silent.
        assert!(!warning.due(3, 3, start + Duration::from_secs(1)));
        let just_before = |at: Duration| start + at.saturating_sub(Duration::from_millis(1));
        assert!(!warning.due(5, 5, just_before(UNKEYED_WARNING_INTERVAL)));
        // A batch with keys neither warns nor resets the interval.
        assert!(!warning.due(5, 4, start + UNKEYED_WARNING_INTERVAL));
        assert!(warning.due(5, 5, start + UNKEYED_WARNING_INTERVAL));
        assert!(!warning.due(5, 5, just_before(UNKEYED_WARNING_INTERVAL * 2)));
        assert!(warning.due(1, 1, start + UNKEYED_WARNING_INTERVAL * 2));
    }

    #[test]
    fn given_partition_key_header_when_hashing_key_should_use_only_that_header() {
        let name = header_key("pk");

        assert_eq!(
            partition_key_hash(Some(&single_header("pk", "host-1")), &name),
            Some(calculate_32(b"host-1"))
        );
        assert_eq!(
            partition_key_hash(Some(&single_header("other", "x")), &name),
            None
        );
        assert_eq!(partition_key_hash(None, &name), None);
        let longest = "x".repeat(255);
        assert_eq!(
            partition_key_hash(Some(&single_header("pk", &longest)), &name),
            Some(calculate_32(longest.as_bytes()))
        );
    }

    fn count(value: u32) -> NonZeroU32 {
        NonZeroU32::new(value).expect("count is not zero")
    }

    #[test]
    fn given_typed_header_when_hashing_key_should_hash_its_raw_bytes() {
        let name = header_key("pk");
        let headers = BTreeMap::from([(name.clone(), HeaderValue::from(7_u64))]);

        assert_eq!(
            partition_key_hash(Some(&headers), &name),
            Some(calculate_32(&7_u64.to_le_bytes()))
        );
        assert_ne!(
            partition_key_hash(Some(&headers), &name),
            Some(calculate_32(b"7"))
        );
    }

    /// A count source whose topic details the test sets, counting the reads.
    struct FakeCounts {
        topic: std::sync::Mutex<Result<Option<u32>, IggyError>>,
        /// How long a read takes.
        read_time: Duration,
        /// The result of a read after a connect, `None` when a connect fails.
        after_connect: Option<Result<Option<u32>, IggyError>>,
        reads: AtomicUsize,
        connects: AtomicUsize,
    }

    impl FakeCounts {
        fn new(topic: u32) -> Self {
            Self {
                topic: std::sync::Mutex::new(Ok(Some(topic))),
                read_time: Duration::ZERO,
                after_connect: None,
                reads: AtomicUsize::new(0),
                connects: AtomicUsize::new(0),
            }
        }

        fn set_topic(&self, topic: Result<Option<u32>, IggyError>) {
            *self.topic.lock().expect("topic lock") = topic;
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }
    }

    impl PartitionCountSource for FakeCounts {
        async fn topic_partition_count(
            &self,
            _: &Identifier,
            _: &Identifier,
        ) -> Result<Option<u32>, IggyError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if !self.read_time.is_zero() {
                time::sleep(self.read_time).await;
            }
            self.topic.lock().expect("topic lock").clone()
        }

        fn connect(&self) -> impl Future<Output = Result<(), IggyError>> + Send {
            self.connects.fetch_add(1, Ordering::SeqCst);
            ready(self.after_connect.clone().map_or(
                Err(IggyError::CannotEstablishConnection),
                |topic| {
                    self.set_topic(topic);
                    Ok(())
                },
            ))
        }
    }

    /// The count now and the number of reads so far.
    async fn count_now(
        partition_count: &mut PartitionCount,
        counts: &FakeCounts,
    ) -> (Result<NonZeroU32, IggyError>, usize) {
        let id = Identifier::default();
        let got = partition_count.get(counts, &id, &id).await;
        (got, counts.reads())
    }

    #[tokio::test(start_paused = true)]
    async fn given_changed_topic_when_getting_count_should_read_it_at_the_max_age() {
        let counts = FakeCounts::new(3);
        let mut partition_count = PartitionCount::default();

        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 1)
        );
        // Another client adds partitions.
        counts.set_topic(Ok(Some(5)));
        time::advance(PARTITION_COUNT_MAX_AGE.saturating_sub(Duration::from_millis(1))).await;
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 1)
        );
        time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(5)), 2)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_missing_partition_when_getting_count_should_read_it_at_once() {
        let counts = FakeCounts::new(5);
        let mut partition_count = PartitionCount::default();
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(5)), 1)
        );
        counts.set_topic(Ok(Some(4)));

        // Only a missing partition forces a read within the max age.
        assert!(!partition_count.observe(&Ok(())));
        assert!(!partition_count.observe(&Err(IggyError::Error)));
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(5)), 1)
        );
        assert!(partition_count.observe(&Err(missing_partition(vec![], 4))));
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(4)), 2)
        );
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(4)), 2)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_failed_read_when_getting_count_should_keep_the_last_count_unless_dropped() {
        let counts = FakeCounts::new(3);
        let mut partition_count = PartitionCount::default();
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 1)
        );
        counts.set_topic(Err(IggyError::Disconnected));

        time::advance(PARTITION_COUNT_MAX_AGE).await;
        // The last count serves, and the next read waits for the retry interval.
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 2)
        );
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 2)
        );
        assert_eq!(counts.connects.load(Ordering::SeqCst), 0);
        // After a missing partition the last count is wrong, so the failed read is an error.
        assert!(partition_count.observe(&Err(missing_partition(vec![], 2))));
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Err(IggyError::Disconnected), 3)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_failed_read_when_topic_is_readable_again_should_soon_use_the_new_count() {
        let counts = FakeCounts::new(3);
        let mut partition_count = PartitionCount::default();
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 1)
        );
        counts.set_topic(Err(IggyError::Disconnected));
        time::advance(PARTITION_COUNT_MAX_AGE).await;
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 2)
        );

        // Another client added partitions while the topic could not be read.
        counts.set_topic(Ok(Some(5)));
        time::advance(PARTITION_COUNT_RETRY_INTERVAL).await;
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(5)), 3)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_slow_read_when_getting_count_should_soon_use_the_last_count_until_the_retry() {
        let mut counts = FakeCounts::new(3);
        let mut partition_count = PartitionCount::default();
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 1)
        );
        counts.read_time = BINARY_OPERATION_TIMEOUT;
        time::advance(PARTITION_COUNT_MAX_AGE).await;

        let asked_at = time::Instant::now();
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 2)
        );
        let waited = asked_at.elapsed();
        assert!(waited < BINARY_OPERATION_TIMEOUT, "{waited:?}");

        // The retry interval starts after the slow read, so the next batch does not wait again.
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 2)
        );
        time::advance(PARTITION_COUNT_RETRY_INTERVAL).await;
        assert_eq!(
            count_now(&mut partition_count, &counts).await,
            (Ok(count(3)), 3)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_connection_and_no_count_when_getting_count_should_connect_once() {
        for error in [IggyError::NotConnected, IggyError::Disconnected] {
            for (after_connect, expected) in [
                (Some(Ok(Some(3))), (Ok(count(3)), 2)),
                (Some(Err(IggyError::Error)), (Err(IggyError::Error), 2)),
                (None, (Err(error.clone()), 1)),
            ] {
                let mut counts = FakeCounts::new(0);
                counts.set_topic(Err(error.clone()));
                counts.after_connect.clone_from(&after_connect);

                let got = count_now(&mut PartitionCount::default(), &counts).await;

                assert_eq!(got, expected, "{error:?}, {after_connect:?}");
                assert_eq!(counts.connects.load(Ordering::SeqCst), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_partition_or_no_topic_when_getting_count_should_forget_the_last_count() {
        for gone in [Some(0), None] {
            let counts = FakeCounts::new(3);
            let mut partition_count = PartitionCount::default();
            assert_eq!(
                count_now(&mut partition_count, &counts).await,
                (Ok(count(3)), 1)
            );
            counts.set_topic(Ok(gone));
            time::advance(PARTITION_COUNT_MAX_AGE).await;
            let (missing, _) = count_now(&mut partition_count, &counts).await;
            assert!(missing.is_err(), "{gone:?}: {missing:?}");

            counts.set_topic(Err(IggyError::Error));

            assert_eq!(
                count_now(&mut partition_count, &counts).await,
                (Err(IggyError::Error), 3),
                "{gone:?}"
            );
        }
    }

    #[tokio::test]
    async fn given_deleted_topic_or_stream_when_sending_should_not_retry_and_read_the_count_again()
    {
        let id = Identifier::default;
        for cause in [
            IggyError::TopicIdNotFound(id(), id()),
            IggyError::StreamIdNotFound(id()),
        ] {
            let counts = FakeCounts::new(3);
            let mut partition_count = PartitionCount::default();
            let mut attempts = Vec::new();

            // The topic comes back with 6 partitions before the replay.
            for exists in [false, true] {
                let sends = AtomicUsize::new(0);
                let result = send_keyed_with(
                    &mut partition_count,
                    &counts,
                    &id(),
                    &id(),
                    70,
                    keyed_batch([(1, Some(5))]),
                    |groups| async {
                        send_partition_groups(
                            groups,
                            70,
                            &IggyClient::default(),
                            |messages, partitioning| {
                                sends.fetch_add(1, Ordering::SeqCst);
                                ready(if exists {
                                    assert_eq!(sent_partition(partitioning.as_deref()), Some(5));
                                    Ok(())
                                } else {
                                    Err(failed_send_with(cause.clone(), messages))
                                })
                            },
                            no_resolve,
                        )
                        .await
                    },
                )
                .await;
                assert_eq!(result.is_ok(), exists, "{result:?}");
                attempts.push(sends.into_inner());
                counts.set_topic(Ok(Some(6)));
            }

            assert_eq!(attempts, [1, 1], "{cause:?}");
            assert_eq!(counts.reads(), 2, "{cause:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_partition_or_no_topic_when_getting_count_should_name_what_is_missing() {
        let counts = FakeCounts::new(0);
        let mut partition_count = PartitionCount::default();

        let (no_partition, _) = count_now(&mut partition_count, &counts).await;
        counts.set_topic(Ok(None));
        let (no_topic, _) = count_now(&mut partition_count, &counts).await;

        assert!(
            matches!(no_partition, Err(IggyError::PartitionNotFound(0, ..))),
            "{no_partition:?}"
        );
        assert!(
            matches!(no_topic, Err(IggyError::TopicIdNotFound(..))),
            "{no_topic:?}"
        );
    }

    #[tokio::test]
    async fn given_partitions_deleted_when_sending_should_nack_once() {
        // Another client deletes 4 of 8 partitions after the first batch.
        let counts = FakeCounts::new(8);
        let id = Identifier::default();
        let mut partition_count = PartitionCount::default();
        let mut sent = Vec::new();

        for existing in [8, 4, 4, 4] {
            counts.set_topic(Ok(Some(existing)));
            let batch = keyed_batch((0..8).map(|marker| (marker, Some(u32::from(marker)))));
            let result = send_keyed_with(
                &mut partition_count,
                &counts,
                &id,
                &id,
                68,
                batch,
                |groups| {
                    let missing = groups
                        .into_keys()
                        .flatten()
                        .find(|partition| *partition >= existing);
                    ready(missing.map_or(Ok(()), |partition| {
                        Err(missing_partition(vec![], partition))
                    }))
                },
            )
            .await;
            sent.push(result.is_ok());
        }

        // Only the batch placed by the old count fails; one more read serves the rest.
        assert_eq!(sent, [true, false, true, true]);
        assert_eq!(counts.reads(), 2);
    }

    #[tokio::test]
    async fn given_batch_without_any_key_when_sending_should_read_no_count() {
        let counts = FakeCounts::new(3);
        let id = Identifier::default();

        let result = send_keyed_with(
            &mut PartitionCount::default(),
            &counts,
            &id,
            &id,
            68,
            keyed_batch([(1, None)]),
            |groups| {
                ready(if groups.len() == 1 {
                    Ok(())
                } else {
                    Err(IggyError::Error)
                })
            },
        )
        .await;

        assert_eq!(result, Ok(()));
        assert_eq!(counts.reads(), 0);
    }

    fn keyed_batch(messages: impl IntoIterator<Item = (u8, Option<u32>)>) -> KeyedBatch {
        messages
            .into_iter()
            .map(|(marker, key_hash)| (test_message(marker), key_hash))
            .collect()
    }

    #[test]
    fn given_keyed_batch_when_grouping_should_group_by_partition_and_keep_order() {
        // Hashes 1 and 4 share partition 1 of 3, hash 5 is partition 2.
        let batch = keyed_batch([
            (1, Some(4)),
            (2, Some(5)),
            (3, None),
            (4, Some(1)),
            (5, Some(4)),
            (6, None),
        ]);

        let groups = group_by_partition(batch, count(3));

        let shape: Vec<(Option<u32>, Vec<u8>)> = groups
            .iter()
            .map(|(partition, messages)| (*partition, markers(messages)))
            .collect();
        assert_eq!(
            shape,
            vec![
                (None, vec![3, 6]),
                (Some(1), vec![1, 4, 5]),
                (Some(2), vec![2]),
            ]
        );
    }

    type RecordedSend = (Option<Partitioning>, Vec<u8>);

    fn partition(id: u32) -> Partitioning {
        Partitioning::partition_id(id)
    }

    fn sent_partition(partitioning: Option<&Partitioning>) -> Option<u32> {
        let bytes = partitioning?.value.get(..4)?;
        Some(u32::from_le_bytes(
            bytes.try_into().expect("partition id is 4 bytes"),
        ))
    }

    #[tokio::test]
    async fn given_many_keys_when_sending_should_send_one_group_per_partition() {
        // 40 keys and one message without a key, on 3 partitions: at most 3 keyed sends and
        // one balanced send, not one send per key.
        let mut messages: Vec<(u8, Option<u32>)> = (0..40)
            .map(|marker| (marker, Some(calculate_32(&[b'k', marker]))))
            .collect();
        messages.push((40, None));
        let hashes: HashMap<u8, u32> = messages
            .iter()
            .filter_map(|(marker, key_hash)| Some((*marker, (*key_hash)?)))
            .collect();
        let sends = std::sync::Mutex::new(Vec::<RecordedSend>::new());

        let result = send_partition_groups(
            group_by_partition(keyed_batch(messages), count(3)),
            61,
            &IggyClient::default(),
            |messages, partitioning| {
                sends
                    .lock()
                    .expect("recorder lock")
                    .push((partitioning.as_deref().cloned(), markers(&messages)));
                ready(Ok(()))
            },
            no_resolve,
        )
        .await;

        assert_eq!(result, Ok(()));
        let sends = sends.into_inner().expect("recorder lock");
        assert!(sends.len() <= 4, "{} sends: {sends:?}", sends.len());
        let mut delivered = Vec::<u8>::new();
        for (partitioning, markers) in &sends {
            match sent_partition(partitioning.as_ref()) {
                Some(partition) => {
                    // Every message of the send belongs to that partition, in batch order.
                    assert!(
                        markers
                            .iter()
                            .all(|marker| key_partition(hashes[marker], count(3)) == partition),
                        "{markers:?} in partition {partition}"
                    );
                    assert!(markers.is_sorted(), "{markers:?}");
                }
                None => assert_eq!(markers, &vec![40]),
            }
            delivered.extend(markers);
        }
        delivered.sort_unstable();
        assert_eq!(delivered, (0..=40).collect::<Vec<u8>>());
    }

    #[tokio::test]
    async fn given_one_partition_group_failing_when_sending_should_fail_the_batch() {
        let sends = std::sync::Mutex::new(Vec::<RecordedSend>::new());
        let batch = keyed_batch([(1, Some(0)), (2, Some(1)), (3, Some(3)), (4, None)]);

        let result = send_partition_groups(
            group_by_partition(batch, count(3)),
            63,
            &IggyClient::default(),
            |messages, partitioning| {
                let partitioning = partitioning.as_deref().cloned();
                let fails = partitioning == Some(partition(0));
                sends
                    .lock()
                    .expect("recorder lock")
                    .push((partitioning, markers(&messages)));
                ready(if fails {
                    Err(failed_send(messages))
                } else {
                    Ok(())
                })
            },
            no_resolve,
        )
        .await;

        assert!(
            matches!(result, Err(IggyError::ProducerSendFailed { .. })),
            "{result:?}"
        );
        let sends = sends.into_inner().expect("recorder lock");
        // The failing group is retried as one unit and never split across partitions.
        let failed_attempts: Vec<_> = sends
            .iter()
            .filter(|(partitioning, _)| *partitioning == Some(partition(0)))
            .map(|(_, markers)| markers.clone())
            .collect();
        assert_eq!(
            failed_attempts.len(),
            usize::try_from(MAX_FAILED_TAIL_RETRIES).expect("retry count fits") + 1
        );
        assert!(failed_attempts.iter().all(|markers| *markers == vec![1, 3]));
        assert!(sends.iter().all(|send| {
            [
                (Some(partition(0)), vec![1, 3]),
                (Some(partition(1)), vec![2]),
                (None, vec![4]),
            ]
            .contains(send)
        }));
    }

    #[tokio::test]
    async fn given_missing_partition_when_sending_should_fail_the_batch_without_retrying_it() {
        // Partition 2 is gone, partition 0 fails for another reason first. The missing partition
        // is tried once, and the batch reports it, so the forwarder reads the count fresh.
        let sends = std::sync::Mutex::new(Vec::<RecordedSend>::new());
        let batch = keyed_batch([(1, Some(0)), (2, Some(1)), (3, Some(2))]);

        let result = send_partition_groups(
            group_by_partition(batch, count(3)),
            64,
            &IggyClient::default(),
            |messages, partitioning| {
                let partitioning = partitioning.as_deref().cloned();
                let id = sent_partition(partitioning.as_ref()).expect("keyed send");
                sends
                    .lock()
                    .expect("recorder lock")
                    .push((partitioning, markers(&messages)));
                let (result, yields) = match id {
                    0 => (Err(IggyError::Error), 1),
                    2 => (Err(missing_partition(messages, id)), 3),
                    _ => (Ok(()), 1),
                };
                // Every group starts before the first failure is seen, and the missing
                // partition fails after the other error.
                async move {
                    for _ in 0..yields {
                        tokio::task::yield_now().await;
                    }
                    result
                }
            },
            no_resolve,
        )
        .await;

        assert!(result.as_ref().is_err_and(is_missing_target), "{result:?}");
        let sends = sends.into_inner().expect("recorder lock");
        let attempts = |id| {
            sends
                .iter()
                .filter(|(partitioning, _)| *partitioning == Some(partition(id)))
                .count()
        };
        assert_eq!((attempts(0), attempts(1), attempts(2)), (1, 1, 1));
    }

    #[tokio::test]
    async fn given_many_partition_groups_when_sending_should_keep_at_most_the_limit_in_flight() {
        let in_flight = AtomicUsize::new(0);
        let most_in_flight = AtomicUsize::new(0);
        let sent = AtomicUsize::new(0);

        let result = send_partition_groups(
            group_by_partition(
                keyed_batch((0..40).map(|marker| (marker, Some(u32::from(marker))))),
                count(40),
            ),
            65,
            &IggyClient::default(),
            |_, _| async {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                most_in_flight.fetch_max(now, Ordering::SeqCst);
                tokio::task::yield_now().await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                sent.fetch_add(1, Ordering::SeqCst);
                Ok::<(), IggyError>(())
            },
            no_resolve,
        )
        .await;

        assert_eq!(result, Ok(()));
        assert_eq!(sent.load(Ordering::SeqCst), 40);
        assert_eq!(
            most_in_flight.load(Ordering::SeqCst),
            PARTITION_GROUP_SEND_CONCURRENCY
        );
    }

    #[tokio::test]
    async fn given_failed_partition_group_when_sending_should_start_no_further_group() {
        let started = std::sync::Mutex::new(Vec::<u8>::new());

        let result = send_partition_groups(
            group_by_partition(
                keyed_batch((0..40).map(|marker| (marker, Some(u32::from(marker))))),
                count(40),
            ),
            66,
            &IggyClient::default(),
            |messages, _| {
                let marker = markers(&messages)[0];
                started.lock().expect("recorder lock").push(marker);
                async move {
                    if marker == 0 {
                        return Err(IggyError::Error);
                    }
                    tokio::task::yield_now().await;
                    Ok(())
                }
            },
            no_resolve,
        )
        .await;

        assert_eq!(result, Err(IggyError::Error));
        let started = started.into_inner().expect("recorder lock");
        // Only groups of the first window can have started before the failure was seen.
        let limit = u8::try_from(PARTITION_GROUP_SEND_CONCURRENCY).expect("limit fits");
        assert!(started.iter().all(|marker| *marker < limit), "{started:?}");
    }

    #[tokio::test]
    async fn given_failed_partition_group_when_sending_should_not_retry_the_groups_in_flight() {
        let attempts = AtomicUsize::new(0);

        let result = send_partition_groups(
            group_by_partition(keyed_batch([(0, Some(0)), (1, Some(1))]), count(2)),
            69,
            &IggyClient::default(),
            |messages, _| {
                let fails_first = markers(&messages) == [0];
                if !fails_first {
                    attempts.fetch_add(1, Ordering::SeqCst);
                }
                // Both groups are in flight before the first one fails.
                async move {
                    tokio::task::yield_now().await;
                    if fails_first {
                        return Err(IggyError::Error);
                    }
                    tokio::task::yield_now().await;
                    Err(failed_send(messages))
                }
            },
            no_resolve,
        )
        .await;

        assert_eq!(result, Err(IggyError::Error));
        // A retry could only add duplicates to a batch that is replayed anyway.
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }
}
