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

//! Streams row changes from SQL Server change data capture tables into Iggy.

mod client;
mod encode;
mod error;
mod lsn;
mod table;

use async_trait::async_trait;
use client::{
    CaptureInstance, CapturedColumn, CdcClient, ChangeKey, DiscoveredInstance, InstanceRef,
    ListedLsns, TrackedTable,
};
use encode::{ChangeRow, Cut, EncodedEvent, group, keep_first_batch, to_events};
use error::{DatabaseChange, GapFound, MssqlError};
use humantime::Duration as HumanDuration;
use iggy_common::{HeaderKey, HeaderValue, IGGY_MESSAGE_HEADER_SIZE, INDEX_SIZE, MAX_PAYLOAD_SIZE};
use iggy_connector_sdk::{
    ConnectorState, Error, ProducedMessage, ProducedMessages, Schema, Source,
    source::{BatchPolicy, SourceBatchResult},
    source_connector,
};
use lsn::{Lsn, Position};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use table::TableName;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

source_connector!(MssqlSource);

const CONNECTOR_NAME: &str = "MSSQL source";
const DEFAULT_POLL_INTERVAL: &str = "1s";
const DEFAULT_QUERY_TIMEOUT: &str = "30s";
const DEFAULT_BATCH_SIZE: usize = 1000;
/// Half of the server's default `message_bus.max_message_size`.
const DEFAULT_MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;
/// Iggy's header and index entry per message.
const MESSAGE_OVERHEAD_BYTES: usize = IGGY_MESSAGE_HEADER_SIZE + INDEX_SIZE;
/// The runtime sends the time of the send as the origin timestamp, so the commit time rides here.
const HEADER_COMMIT_TIME: &str = "mssql.commit_time";
/// A user header is a kind byte and a four-byte length for its key, and the same for its value.
const HEADER_FRAMING_BYTES: usize = 10;
const STUCK_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// A read can grow to this many times the read of the last `ACKed` batch that sent rows.
const ROW_LIMIT_GROWTH: usize = 2;

/// Runtime configuration for the SQL Server CDC source.
#[derive(Debug, Deserialize)]
pub struct MssqlSourceConfig {
    /// ADO.NET connection string, including `Database=`. Never logged.
    pub connection_string: SecretString,
    /// Tables to stream, as unquoted `schema.table`. Each must already be enabled for CDC.
    pub tables: Vec<String>,
    /// Delay between polls. Also the reconnect backoff.
    pub poll_interval: Option<String>,
    /// Target number of change rows in one batch. A batch can exceed it to finish a change.
    pub batch_size: Option<usize>,
    /// Target bytes of one batch: its JSON plus Iggy's cost per message. Keep it below the
    /// server's `message_bus.max_message_size`.
    pub max_batch_bytes: Option<usize>,
    /// Upper bound for connecting and for each query. The connection is dropped when it expires.
    pub query_timeout: Option<String>,
    /// Where to start when there is no saved checkpoint.
    #[serde(default)]
    pub start_position: StartPosition,
    /// Upgrades per-batch logs to `info!`.
    pub verbose_logging: Option<bool>,
}

/// Where reading starts when there is no saved checkpoint.
#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StartPosition {
    /// Read every change still retained by CDC.
    #[default]
    Earliest,
    /// Skip the changes CDC has captured so far and read from the capture job's position at the first
    /// start. Changes committed before that start but not yet captured are still read.
    Latest,
}

/// Polls SQL Server CDC change tables and advances the checkpoint after acknowledgement.
pub struct MssqlSource {
    id: u32,
    config: MssqlSourceConfig,
    validated: Option<ValidatedConfig>,
    /// A saved state was present but could not be decoded. `open()` refuses to start.
    state_unreadable: bool,
    // The client is moved out for I/O so no lock is held across a network await.
    client: Mutex<Option<CdcClient>>,
    instances: Vec<CaptureInstance>,
    state: Mutex<State>,
    /// `open()` changed the state. Until it is `ACKed`, polls stage it and read no changes.
    open_changes_pending: AtomicBool,
    candidate: Mutex<Option<Candidate>>,
    rows_emitted: AtomicU64,
    /// Bytes per change row of the last `ACKed` batch that sent any, with Iggy's cost per message.
    /// Zero until then. It sizes the next read, so rows the byte budget would leave out are not
    /// fetched and converted on every poll.
    bytes_per_row: AtomicU64,
    /// How many rows the read of that batch asked for. Zero until then. The next read grows from
    /// it by a bounded step. Sized by the bytes alone, a backlog that alternates narrow and wide
    /// rows would swing between a full read and a single row.
    acked_row_limit: AtomicUsize,
    /// The next poll starts without waiting. Set when the last `ACKed` batch left changes behind
    /// or only saved the `open()` state, and by `open()` when it changed the state.
    skip_next_sleep: AtomicBool,
    stuck: Mutex<Stuck>,
}

#[derive(Debug, Default)]
struct Stuck {
    /// The stuck position last logged at `error`, and when.
    last_log: Option<(Position, Instant)>,
    /// While a change is stuck, it is read again only after this. Change-table rows never change.
    retry_at: Option<Instant>,
}

impl fmt::Debug for MssqlSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MssqlSource")
            .field("id", &self.id)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct ValidatedConfig {
    tiberius_config: tiberius::Config,
    poll_interval: Duration,
    query_timeout: Duration,
    batch_size: usize,
    max_batch_bytes: usize,
    tables: Vec<TableName>,
    verbose_logging: bool,
}

// Fields are append-only with #[serde(default)]: rmp_serde writes structs as positional arrays.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct State {
    database: Option<DatabaseIdentity>,
    /// Last emitted change, or an idle watermark `Position::end_of(max_lsn)`.
    checkpoint: Option<Position>,
    /// Keyed by the canonical `schema.table`.
    tables: BTreeMap<String, TableState>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DatabaseIdentity {
    name: String,
    recovery_fork_guid: Uuid,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TableState {
    capture_instance: String,
    /// The instance minimum when the table was first read. No rows are expected below it.
    floor: Lsn,
    /// The table's `object_id`, which survives a rename. `None` in state saved before it was kept.
    #[serde(default)]
    source_object_id: Option<i32>,
}

#[derive(Debug)]
enum Candidate {
    Batch {
        state: Option<State>,
        messages: u64,
        behind: bool,
        size: BatchSize,
    },
    Stop(MssqlError),
}

/// What a poll read and what its batch sends.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct BatchSize {
    /// How many rows the read asked for.
    row_limit: usize,
    rows_read: usize,
    /// The change rows behind the messages. An update is one message from two rows.
    rows_sent: usize,
    /// The messages as the byte budget counts them.
    bytes_sent: usize,
}

impl BatchSize {
    /// Zero for a batch that sends nothing.
    const fn bytes_per_row(self) -> u64 {
        if self.rows_sent == 0 {
            return 0;
        }
        (self.bytes_sent as u64).div_ceil(self.rows_sent as u64)
    }
}

/// Keys read so far. `query_error` is the query that found its change table gone.
#[derive(Debug, Default)]
struct KeyScan {
    keys: Vec<ChangeKey>,
    /// The keys filled a batch, so later keys may have been dropped or not read. The source is
    /// treated as not caught up.
    full: bool,
    query_error: Option<MssqlError>,
}

/// Rows read so far. `query_error` is the query that found its change table gone.
#[derive(Debug, Default)]
struct RowScan {
    rows: Vec<ChangeRow>,
    /// An instance returned fewer rows than its keys promised.
    missing_rows: Option<MssqlError>,
    query_error: Option<MssqlError>,
}

/// `cut_at` is the last position sent when the byte budget ended the batch early.
#[derive(Debug)]
struct EncodedBatch {
    messages: Vec<ProducedMessage>,
    cut_at: Option<Position>,
    rows_sent: usize,
    bytes_sent: usize,
}

/// Keeps a batch, which can be one Iggy request, under the server's request limit.
#[derive(Debug)]
struct ByteBudget {
    limit: usize,
    used: usize,
    last: Option<Position>,
}

/// What one change adds to a batch, before Iggy's cost per message.
#[derive(Debug, Clone, Copy)]
struct ChangeSize<'a> {
    table: &'a TableName,
    payload_bytes: usize,
    header_bytes: usize,
}

/// Where reading resumes while a change is stuck: the lowest LSN any table needs next. The
/// source stops once cleanup moves a capture instance's minimum past what its own table needs
/// next, also when no unread change was deleted yet. This is the lowest of those points, so the
/// earliest a stop can come, and the deadline counts from here and not from the stuck change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ResumePoint {
    start_lsn: Lsn,
    age_seconds: Option<i64>,
}

/// A capture instance that `cdc.change_tables` lists.
#[derive(Debug, PartialEq, Eq)]
struct ListedInstance {
    name: String,
    lsns: ListedLsns,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Choice {
    Use(usize),
    Unreadable(usize),
    /// A listed instance has a zero minimum and starts below the minimum of `chosen`.
    EarlierUnreadable {
        unreadable: usize,
        chosen: usize,
    },
    /// `unreadable` is a listed instance with a zero minimum that may still hold the changes.
    Gap {
        min_lsn: Lsn,
        unreadable: Option<usize>,
    },
    NoUsable,
}

impl MssqlSource {
    /// Construct a source and restore any saved checkpoint.
    pub fn new(id: u32, config: MssqlSourceConfig, state: Option<ConnectorState>) -> Self {
        let restored = state.map(|saved| saved.deserialize::<State>(CONNECTOR_NAME, id));
        let state_unreadable = matches!(restored, Some(None));
        Self {
            id,
            config,
            validated: None,
            state_unreadable,
            client: Mutex::new(None),
            instances: Vec::new(),
            state: Mutex::new(restored.flatten().unwrap_or_default()),
            open_changes_pending: AtomicBool::new(false),
            candidate: Mutex::new(None),
            rows_emitted: AtomicU64::new(0),
            bytes_per_row: AtomicU64::new(0),
            acked_row_limit: AtomicUsize::new(0),
            skip_next_sleep: AtomicBool::new(false),
            stuck: Mutex::new(Stuck::default()),
        }
    }

    async fn open_with(&mut self, validated: &ValidatedConfig) -> Result<(), MssqlError> {
        let mut client =
            CdcClient::connect(&validated.tiberius_config, validated.query_timeout).await?;
        let mut state = self.state.lock().await.clone();
        let original = state.clone();

        if !client.has_time_zone_support() {
            warn!(
                "{CONNECTOR_NAME} connector with ID {}: SQL Server is older than 2022, so commit_time uses today's UTC offset for every change",
                self.id
            );
        }
        let (identity, max_lsn) = read_identity(&mut client, &state).await?;
        let database = identity.name.clone();
        state.database = Some(identity);

        let resolved_tables = resolve_tables(&mut client, &validated.tables).await?;
        let configured: HashSet<String> =
            resolved_tables.iter().map(TableName::to_string).collect();
        self.follow_respelled_names(&mut client, &mut state, &configured)
            .await?;
        // A table that is no longer configured may have been renamed. Its state moves to the new
        // name below, when a configured table has its `object_id`. State that a name swap pushes
        // out of `state.tables` waits here for its table as well.
        let (kept, mut unclaimed): (BTreeMap<_, _>, BTreeMap<_, _>) =
            std::mem::take(&mut state.tables)
                .into_iter()
                .partition(|(table, _)| configured.contains(table));
        state.tables = kept;

        if state.checkpoint.is_none() && self.config.start_position == StartPosition::Latest {
            state.checkpoint = Some(latest_checkpoint(max_lsn));
        }

        let mut instances = Vec::with_capacity(resolved_tables.len());
        for resolved in resolved_tables {
            let selected = self
                .select_instance(&mut client, &mut state, &mut unclaimed, resolved)
                .await;
            let instance = match selected {
                Err(MssqlError::TableNotCaptured { table, .. }) => {
                    return Err(
                        replaced_or_not_captured(&mut client, &state, &configured, table).await?,
                    );
                }
                selected => selected?,
            };
            instances.push(instance);
        }
        // The table a configured name was saved for may have been renamed, with a new table under
        // its name. Starting there would move the checkpoint past the changes it has not sent. If
        // it was dropped instead, those changes are gone, and starting would hide that.
        // A table that still holds unsent changes is reported before one that is gone: the reset
        // that a gone table needs would drop those changes.
        let mut gone = None;
        for (table, source_object_id) in displaced(&unclaimed, &configured) {
            if let Some(tracked) = client.tracked_table(source_object_id).await? {
                return Err(table_replaced(table.to_string(), tracked, source_object_id));
            }
            let _: &mut &str = gone.get_or_insert(table);
        }
        // No other table's instance can show that the saved table had stopped writing.
        if let Some(table) = gone {
            return Err(MssqlError::SavedTableGone {
                table: table.to_string(),
                next_needed: next_needed(state.checkpoint, unclaimed[table].floor).start_lsn,
            });
        }

        if state != original {
            self.open_changes_pending.store(true, Ordering::SeqCst);
            // The first poll only saves this state, so it does not wait.
            self.skip_next_sleep.store(true, Ordering::SeqCst);
        }
        info!(
            "Opened {CONNECTOR_NAME} connector with ID {} on database {}, instances [{}], checkpoint {}, start_position {:?}, batch_size {}, max_batch_bytes {}",
            self.id,
            database,
            instances
                .iter()
                .map(|instance| format!("{} ({})", instance.table, instance.name))
                .collect::<Vec<_>>()
                .join(", "),
            describe_checkpoint(state.checkpoint),
            self.config.start_position,
            validated.batch_size,
            validated.max_batch_bytes,
        );
        self.instances = instances;
        *self.state.lock().await = state;
        *self.client.lock().await = Some(client);
        Ok(())
    }

    /// Moves state saved under a name that SQL Server now resolves to a configured table spelled
    /// another way, such as `dbo.orders` for `dbo.Orders`, to that table's name. The database
    /// collation decides whether two spellings are one name, so SQL Server resolves them. Compared
    /// as text, a new `dbo.Orders` under a renamed `dbo.orders` would pass for a table never read,
    /// and the renamed table's unsent changes would be skipped.
    async fn follow_respelled_names(
        &self,
        client: &mut CdcClient,
        state: &mut State,
        configured: &HashSet<String>,
    ) -> Result<(), MssqlError> {
        for (key, saved) in unconfigured_names(&state.tables, configured) {
            let Some(resolved) = current_name(client.resolve_table(&saved).await)? else {
                continue;
            };
            if move_state(&mut state.tables, &key, &resolved, configured) {
                info!(
                    "{CONNECTOR_NAME} connector with ID {}: the state saved under {key} is looked up under {resolved}, the spelling SQL Server resolves {key} to",
                    self.id
                );
            }
        }
        Ok(())
    }

    /// Picks the capture instance one table reads from and records it in `state`.
    async fn select_instance(
        &self,
        client: &mut CdcClient,
        state: &mut State,
        unclaimed: &mut BTreeMap<String, TableState>,
        resolved: TableName,
    ) -> Result<CaptureInstance, MssqlError> {
        let key = resolved.to_string();
        let discovered = client.capture_instances(&resolved).await?;
        let listed_instances: Vec<InstanceRef<'_>> = discovered
            .iter()
            .map(|instance| InstanceRef {
                name: &instance.name,
                source_object_id: instance.source_object_id,
            })
            .collect();
        let listed_lsns = client.listed_lsns(&listed_instances).await?;
        let (mut discovered, listed) = still_listed(discovered, listed_lsns);
        if discovered.is_empty() {
            // `open_with` knows whether the table has saved state and sets it.
            return Err(MssqlError::TableNotCaptured {
                table: key,
                has_saved_state: false,
            });
        }
        let source_object_id = discovered[0].source_object_id;
        let names: Vec<&str> = discovered
            .iter()
            .map(|instance| instance.name.as_str())
            .collect();
        self.reconcile_table_state(state, unclaimed, &key, source_object_id, &names);
        let recorded = state.tables.get(&key);
        let first_read = recorded.is_none();
        let needed = match recorded {
            Some(entry) => Some(next_needed(state.checkpoint, entry.floor)),
            None => state.checkpoint,
        };
        let choice = choose_instance_after(
            &listed,
            needed,
            recorded.map(|entry| entry.capture_instance.as_str()),
        );
        let index = match choice {
            Choice::Use(index) => index,
            Choice::Unreadable(index) => {
                return Err(MssqlError::InstanceUnreadable {
                    table: key,
                    capture_instance: listed[index].name.clone(),
                });
            }
            Choice::EarlierUnreadable { unreadable, chosen } => {
                return Err(MssqlError::EarlierInstanceUnreadable {
                    table: key,
                    capture_instance: listed[unreadable].name.clone(),
                    chosen: listed[chosen].name.clone(),
                });
            }
            Choice::Gap {
                min_lsn,
                unreadable,
            } => {
                let unreadable = unreadable.map(|index| listed[index].name.clone());
                return Err(startup_gap(key, needed, min_lsn, unreadable));
            }
            Choice::NoUsable => {
                return Err(MssqlError::NoUsableInstance {
                    table: key,
                    instances: listed
                        .into_iter()
                        .map(|instance| (instance.name, instance.lsns.min_lsn))
                        .collect(),
                    // The message says "after", so it names the checkpoint's own LSN.
                    next_needed: needed.map(|position| position.start_lsn),
                });
            }
        };
        let (name, min_lsn) = (listed[index].name.clone(), listed[index].lsns.min_lsn);
        if let Some(needed) = needed
            && first_read
            && starts_past(needed, min_lsn)
        {
            warn!(
                "{CONNECTOR_NAME} connector with ID {}: no capture instance of {key} holds every change after checkpoint {}, so it can only start at {name} with minimum {min_lsn}",
                self.id, needed.start_lsn
            );
        }
        self.record_instance(state, &key, name, min_lsn, source_object_id);
        // `index` comes from `listed`, built one entry per discovered instance.
        let chosen = discovered.swap_remove(index);
        CaptureInstance::new(chosen, resolved)
    }

    /// Gives the table the state saved for its `object_id`, under whatever name that was saved.
    /// A table re-created under its name gets none of it.
    fn reconcile_table_state(
        &self,
        state: &mut State,
        unclaimed: &mut BTreeMap<String, TableState>,
        key: &str,
        source_object_id: i32,
        names: &[&str],
    ) {
        let replaced_id = state
            .tables
            .get(key)
            .and_then(|entry| entry.source_object_id)
            .filter(|saved_id| *saved_id != source_object_id);
        // The state saved under this name belongs to another object. That object may be configured
        // under a new name, so its state stays where the table of that name finds it.
        if replaced_id.is_some()
            && let Some(entry) = state.tables.remove(key)
        {
            let _: Option<TableState> = unclaimed.insert(key.to_string(), entry);
        }
        if state.tables.contains_key(key) {
            return;
        }
        let renamed = take_by_object_id(&mut state.tables, source_object_id)
            .or_else(|| take_renamed(unclaimed, source_object_id, names));
        if let Some((old_key, entry)) = renamed {
            info!(
                "{CONNECTOR_NAME} connector with ID {}: {key} is {old_key} renamed (object_id {source_object_id}), so it keeps its state",
                self.id
            );
            let _: Option<TableState> = state.tables.insert(key.to_string(), entry);
        } else if let Some(saved_id) = replaced_id {
            warn!(
                "{CONNECTOR_NAME} connector with ID {}: {key} is now object_id {source_object_id}, not {saved_id}, and no saved table has that id, so the state saved under {key} is not its own",
                self.id
            );
        }
    }

    /// Points the table's state at the chosen instance. A table without state starts at the instance minimum.
    fn record_instance(
        &self,
        state: &mut State,
        key: &str,
        name: String,
        min_lsn: Lsn,
        source_object_id: i32,
    ) {
        match state.tables.get_mut(key) {
            // The floor stays. A switch needs the new minimum at or below the next needed LSN.
            Some(entry) => {
                if entry.capture_instance != name {
                    info!(
                        "{CONNECTOR_NAME} connector with ID {} switches {key} from capture instance {} to {name}",
                        self.id, entry.capture_instance
                    );
                    entry.capture_instance = name;
                }
                entry.source_object_id = Some(source_object_id);
            }
            None => {
                let _: Option<TableState> = state.tables.insert(
                    key.to_string(),
                    TableState {
                        capture_instance: name,
                        floor: min_lsn,
                        source_object_id: Some(source_object_id),
                    },
                );
            }
        }
    }

    async fn read_batch(
        &self,
        client: &mut CdcClient,
        validated: &ValidatedConfig,
    ) -> Result<(Vec<ProducedMessage>, Candidate), MssqlError> {
        let state = self.state.lock().await.clone();
        // `open()` saves the identity.
        let Some(database) = state.database.as_ref() else {
            return Err(MssqlError::MissingMetadata("the saved database identity"));
        };
        // A disabled database has no cdc.lsn_time_mapping, so the maximum fails with error 208.
        let max_lsn = match client.max_lsn().await {
            Err(error) if error.is_missing_object() => {
                return match client.check_cdc_enabled(&database.name).await {
                    Err(disabled @ MssqlError::CdcNotEnabled { .. }) => {
                        Ok((Vec::new(), Candidate::Stop(disabled)))
                    }
                    Err(other) => Err(other),
                    Ok(()) => Err(error),
                };
            }
            result => result?,
        };
        let needed = self.needed_positions(&state);
        let names = self.instance_refs();
        let Some(to) = max_lsn else {
            // No change is captured yet, or CDC was disabled and enabled again between two polls.
            // That empties the mapping table too, and drops every instance, so the instances are
            // checked here as well.
            let minimums = client.min_lsns(&names).await?;
            if let Some(error) = self.first_gap(&minimums, &needed) {
                return Ok((Vec::new(), Candidate::Stop(error)));
            }
            return Ok((
                Vec::new(),
                self.batch_candidate(state.checkpoint, state, 0, false, BatchSize::default()),
            ));
        };
        if let Err(error) = check_checkpoint(state.checkpoint, to) {
            return Ok((Vec::new(), Candidate::Stop(error)));
        }
        // At the idle watermark nothing new can exist, so only the minimums below are read.
        let idle = state.checkpoint == Some(Position::end_of(to));
        let readable: &[CaptureInstance] = if idle { &[] } else { &self.instances };

        if let Some(error) = self.gap_behind_stuck(client, &names, &needed).await? {
            return Ok((Vec::new(), Candidate::Stop(error)));
        }
        let limit = self.row_limit(validated);
        let key_scan = self.read_keys(client, readable, &needed, to, limit).await?;
        let batch = group(&key_scan.keys);
        let row_scan = if key_scan.query_error.is_none() {
            match self.read_rows(client, &batch, &needed).await {
                Ok(row_scan) => row_scan,
                Err(error) => {
                    return self
                        .stop_if_unreadable(client, &names, &needed, error)
                        .await;
                }
            }
        } else {
            RowScan::default()
        };
        let query_error = key_scan.query_error.or(row_scan.query_error);

        // Read after the change queries so a cleanup during the scan is caught too.
        let minimums = client.min_lsns(&names).await?;
        if let Some(error) = self.first_gap(&minimums, &needed) {
            return Ok((Vec::new(), Candidate::Stop(error)));
        }
        if let Some(error) = query_error {
            return Err(error);
        }
        // After the minimum check, so rows removed by cleanup report as a gap. Any other shortfall
        // would move the checkpoint past rows never read.
        if let Some(error) = row_scan.missing_rows {
            return Err(error);
        }

        // After the row queries, like the minimums, so a type that changed during the read is caught.
        if !row_scan.rows.is_empty()
            && let Some(error) = self.changed_column(client, &names).await?
        {
            return Ok((Vec::new(), Candidate::Stop(error)));
        }

        let rows_read = row_scan.rows.len();
        let encoded = self
            .encode_rows(
                client,
                row_scan.rows,
                resume_lsn(&needed),
                database,
                validated.max_batch_bytes,
            )
            .await?;

        let (checkpoint, behind) = next_checkpoint(
            encoded.cut_at,
            batch.last,
            key_scan.full,
            state.checkpoint,
            to,
        );
        let count = encoded.messages.len() as u64;
        // By field name: the read size and the rows read are both counts, and the next read
        // grows from the first.
        let size = BatchSize {
            row_limit: limit,
            rows_read,
            rows_sent: encoded.rows_sent,
            bytes_sent: encoded.bytes_sent,
        };
        Ok((
            encoded.messages,
            self.batch_candidate(checkpoint, state, count, behind, size),
        ))
    }

    /// What each instance's table needs next, in the order of the instances.
    fn needed_positions(&self, state: &State) -> Vec<Position> {
        self.instances
            .iter()
            .map(|instance| {
                let floor = state
                    .tables
                    .get(&instance.key)
                    .map_or(Lsn::ZERO, |entry| entry.floor);
                next_needed(state.checkpoint, floor)
            })
            .collect()
    }

    /// The instances by name and table: once an instance is dropped, another table can take its
    /// name.
    fn instance_refs(&self) -> Vec<InstanceRef<'_>> {
        self.instances
            .iter()
            .map(|instance| InstanceRef {
                name: &instance.name,
                source_object_id: instance.source_object_id,
            })
            .collect()
    }

    /// How many change rows this poll reads.
    fn row_limit(&self, validated: &ValidatedConfig) -> usize {
        let fitting = row_limit(
            validated.batch_size,
            validated.max_batch_bytes,
            self.bytes_per_row.load(Ordering::Relaxed),
        );
        grown_from(self.acked_row_limit.load(Ordering::Relaxed), fitting)
    }

    /// A retried stuck change can fail again before the minimum check after the reads, and a
    /// cleanup past it would then stay hidden, so the minimums are checked first.
    async fn gap_behind_stuck(
        &self,
        client: &mut CdcClient,
        names: &[InstanceRef<'_>],
        needed: &[Position],
    ) -> Result<Option<MssqlError>, MssqlError> {
        if self.stuck.lock().await.retry_at.is_none() {
            return Ok(None);
        }
        let minimums = client.min_lsns(names).await?;
        Ok(self.first_gap(&minimums, needed))
    }

    /// Reads the change keys of each instance and keeps the first batch of them all.
    async fn read_keys(
        &self,
        client: &mut CdcClient,
        readable: &[CaptureInstance],
        needed: &[Position],
        to: Lsn,
        batch_size: usize,
    ) -> Result<KeyScan, MssqlError> {
        let mut scan = KeyScan::default();
        // Once the keys fill a batch, keys above its last start LSN cannot make the cut. Each query
        // still asks for a whole batch, because a later instance can hold earlier keys.
        let mut upper = to;
        for (index, instance) in readable.iter().enumerate() {
            match client
                .change_keys(instance, index, needed[index], upper, batch_size)
                .await
            {
                Ok(instance_keys) => {
                    scan.keys.extend(instance_keys);
                    if let Some(last) = keep_first_batch(&mut scan.keys, batch_size) {
                        scan.full = true;
                        upper = upper.min(last.start_lsn);
                    }
                }
                Err(error) if error.is_missing_object() => {
                    scan.query_error = Some(error);
                    break;
                }
                Err(error @ MssqlError::Conversion { .. }) => {
                    return Err(self.log_stuck(client, error, resume_lsn(needed)).await);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(scan)
    }

    /// Reads the rows of the keys inside the batch.
    async fn read_rows(
        &self,
        client: &mut CdcClient,
        batch: &Cut,
        needed: &[Position],
    ) -> Result<RowScan, MssqlError> {
        let mut scan = RowScan {
            rows: Vec::with_capacity(batch.instances.values().map(|rows| rows.count).sum()),
            ..RowScan::default()
        };
        let Some(last) = batch.last else {
            return Ok(scan);
        };
        for (&index, &instance_rows) in &batch.instances {
            match client
                .change_rows(
                    &self.instances[index],
                    index,
                    needed[index],
                    last,
                    instance_rows,
                )
                .await
            {
                Ok(changes) => {
                    if changes.len() < instance_rows.count && scan.missing_rows.is_none() {
                        scan.missing_rows = Some(MssqlError::MissingRows {
                            table: self.instances[index].table.to_string(),
                            expected: instance_rows.count,
                            found: changes.len(),
                        });
                    }
                    scan.rows.extend(changes);
                }
                Err(error) if error.is_missing_object() => {
                    scan.query_error = Some(error);
                    break;
                }
                Err(error @ MssqlError::Conversion { .. }) => {
                    return Err(self.log_stuck(client, error, resume_lsn(needed)).await);
                }
                // The row stream stopped mid-read, so poll() drops this client and logs without it.
                Err(MssqlError::Decode(message)) => {
                    return Err(MssqlError::Undecodable {
                        table: self.instances[index].table.to_string(),
                        after: needed[index],
                        message,
                    });
                }
                Err(error) => return Err(error),
            }
        }
        Ok(scan)
    }

    /// A row query that the server rejects for a lasting reason is rejected again on every poll,
    /// so the source stops with that reason instead.
    async fn stop_if_unreadable(
        &self,
        client: &mut CdcClient,
        names: &[InstanceRef<'_>],
        needed: &[Position],
        error: MssqlError,
    ) -> Result<(Vec<ProducedMessage>, Candidate), MssqlError> {
        if !matches!(error, MssqlError::Server { .. }) {
            return Err(error);
        }
        let check = self.lasting_cause(client, names, needed).await;
        if let Err(check_error) = &check
            && check_error.breaks_connection()
        {
            warn!(
                "{CONNECTOR_NAME} connector with ID {}: a row query was rejected ({error}), and the connection broke while checking why",
                self.id
            );
        }
        after_stop_check(error, check).map(|candidate| (Vec::new(), candidate))
    }

    /// Why the row queries can no longer work: a gap, or a column that the planned cast no longer
    /// fits, such as a value too wide for it. The minimums come first, because a re-created
    /// instance changes the columns too, and its gap is what a restart would report.
    async fn lasting_cause(
        &self,
        client: &mut CdcClient,
        names: &[InstanceRef<'_>],
        needed: &[Position],
    ) -> Result<Option<MssqlError>, MssqlError> {
        let minimums = client.min_lsns(names).await?;
        if let Some(error) = self.first_gap(&minimums, needed) {
            return Ok(Some(error));
        }
        self.changed_column(client, names).await
    }

    /// The first instance whose minimum no longer covers what its table needs next.
    fn first_gap(&self, minimums: &[Lsn], needed: &[Position]) -> Option<MssqlError> {
        self.instances
            .iter()
            .zip(minimums)
            .zip(needed)
            .find_map(|((instance, min_lsn), needed)| check_minimum(instance, *needed, *min_lsn))
    }

    /// The first captured column that the select list built at `open()` no longer reads right.
    async fn changed_column(
        &self,
        client: &mut CdcClient,
        names: &[InstanceRef<'_>],
    ) -> Result<Option<MssqlError>, MssqlError> {
        let current = client.captured_columns(names).await?;
        Ok(self
            .instances
            .iter()
            .zip(&current)
            .find_map(|(instance, columns)| check_columns(instance, columns)))
    }

    /// Serializes the rows in commit order, up to `max_batch_bytes`. A change that cannot be sent
    /// is logged as stuck.
    async fn encode_rows(
        &self,
        client: &mut CdcClient,
        rows: Vec<ChangeRow>,
        resume: Option<Lsn>,
        database: &DatabaseIdentity,
        max_batch_bytes: usize,
    ) -> Result<EncodedBatch, MssqlError> {
        let events = match to_events(
            rows,
            &self.instances,
            &database.name,
            database.recovery_fork_guid,
        ) {
            Ok(events) => events,
            Err(error) => return Err(self.log_stuck(client, error, resume).await),
        };
        let placed = match place_events(events, max_batch_bytes) {
            Ok(placed) => placed,
            Err(error) => return Err(self.log_stuck(client, error, resume).await),
        };
        if placed.cut_at.is_some() {
            debug!(
                "{CONNECTOR_NAME} connector with ID {} ended a batch after {} changes at {}",
                self.id,
                placed.messages.len(),
                describe_checkpoint(placed.cut_at)
            );
        }
        Ok(placed)
    }

    /// Carries `state` with the new checkpoint when the checkpoint moved or `open()` changes are
    /// pending. Only the checkpoints are compared: only `open()` changes the other fields, and it
    /// raises `open_changes_pending`.
    fn batch_candidate(
        &self,
        checkpoint: Option<Position>,
        mut state: State,
        messages: u64,
        behind: bool,
        size: BatchSize,
    ) -> Candidate {
        let changed =
            checkpoint != state.checkpoint || self.open_changes_pending.load(Ordering::SeqCst);
        state.checkpoint = checkpoint;
        Candidate::Batch {
            state: changed.then_some(state),
            messages,
            behind,
            size,
        }
    }

    /// Logs a change that blocks progress, with its age when the connection can still read it.
    async fn log_stuck(
        &self,
        client: &mut CdcClient,
        error: MssqlError,
        resume: Option<Lsn>,
    ) -> MssqlError {
        let Some(position) = error.stuck_position() else {
            return error;
        };
        // The LSN needs no query, so it is reported also when a query for an age breaks the
        // connection.
        let without_age = resume.map(|start_lsn| ResumePoint {
            start_lsn,
            age_seconds: None,
        });
        let age = match self.lsn_age(client, position.start_lsn).await {
            Ok(age) => age,
            Err(age_error) => {
                self.report_stuck(position, None, without_age, &error).await;
                return age_error;
            }
        };
        let resume = match resume {
            // The stuck change can be the next one needed. Its age is already known then.
            Some(start_lsn) if start_lsn == position.start_lsn => Some(ResumePoint {
                start_lsn,
                age_seconds: age,
            }),
            Some(start_lsn) => match self.lsn_age(client, start_lsn).await {
                Ok(age_seconds) => Some(ResumePoint {
                    start_lsn,
                    age_seconds,
                }),
                Err(age_error) => {
                    self.report_stuck(position, age, without_age, &error).await;
                    return age_error;
                }
            },
            None => None,
        };
        self.report_stuck(position, age, resume, &error).await;
        error
    }

    /// Seconds since `start_lsn` committed. `Err` only when the connection broke. Any other
    /// failure is logged and leaves the age unknown.
    async fn lsn_age(
        &self,
        client: &mut CdcClient,
        start_lsn: Lsn,
    ) -> Result<Option<i64>, MssqlError> {
        match client.lsn_age_seconds(start_lsn).await {
            Ok(age) => Ok(age),
            Err(age_error) if age_error.breaks_connection() => Err(age_error),
            Err(age_error) => {
                warn!(
                    "{CONNECTOR_NAME} connector with ID {} cannot read the commit time of start_lsn {start_lsn}: {age_error}",
                    self.id
                );
                Ok(None)
            }
        }
    }

    /// Logs at `error` at most once a minute per stuck position, and at `debug` in between. It
    /// also starts the wait before the change is read again. The wait is set here and not where
    /// `poll()` sees the stuck error, because the age query can fail first and `poll()` then
    /// sees that failure instead.
    async fn report_stuck(
        &self,
        position: Position,
        age_seconds: Option<i64>,
        resume: Option<ResumePoint>,
        error: &MssqlError,
    ) {
        let location = stuck_location(error, position, age_seconds);
        let deadline = retention_warning(resume);
        let mut stuck = self.stuck.lock().await;
        let now = Instant::now();
        stuck.retry_at = Some(now + STUCK_LOG_INTERVAL);
        if should_log_stuck(stuck.last_log, position, now) {
            error!(
                "{CONNECTOR_NAME} connector with ID {} is stuck {location}. {deadline}. {error}",
                self.id
            );
            stuck.last_log = Some((position, now));
            drop(stuck);
        } else {
            debug!(
                "{CONNECTOR_NAME} connector with ID {} is still stuck {location}: {error}",
                self.id
            );
        }
    }

    async fn reconnect(&self, validated: &ValidatedConfig) -> Result<CdcClient, MssqlError> {
        let mut client =
            CdcClient::connect(&validated.tiberius_config, validated.query_timeout).await?;
        let state = self.state.lock().await.clone();
        let (identity, _) = read_identity(&mut client, &state).await?;
        // debug, not info: a stuck undecodable change reconnects on every poll.
        debug!(
            "{CONNECTOR_NAME} connector with ID {} reconnected to database {}",
            self.id, identity.name
        );
        Ok(client)
    }

    async fn stage_stop(&self, error: MssqlError) -> ProducedMessages {
        error!(
            "{CONNECTOR_NAME} connector with ID {} will stop: {error}",
            self.id
        );
        *self.candidate.lock().await = Some(Candidate::Stop(error));
        ProducedMessages {
            schema: Schema::Json,
            messages: Vec::new(),
            state: None,
        }
    }

    /// An empty batch that reads nothing. When `open()` changes are pending, it carries them and
    /// is marked behind, so the poll after its ACK does not wait.
    async fn state_only_batch(&self) -> Result<ProducedMessages, Error> {
        let committed = self.state.lock().await.clone();
        let pending = self.open_changes_pending.load(Ordering::SeqCst);
        let candidate = self.batch_candidate(
            committed.checkpoint,
            committed,
            0,
            pending,
            BatchSize::default(),
        );
        let serialized = match &candidate {
            Candidate::Batch {
                state: Some(state), ..
            } => Some(self.serialize_state(state)?),
            Candidate::Batch { .. } | Candidate::Stop(_) => None,
        };
        *self.candidate.lock().await = Some(candidate);
        Ok(ProducedMessages {
            schema: Schema::Json,
            messages: Vec::new(),
            state: serialized,
        })
    }

    fn serialize_state(&self, state: &State) -> Result<ConnectorState, Error> {
        ConnectorState::serialize(state, CONNECTOR_NAME, self.id)
            .ok_or_else(|| Error::Serialization("cannot serialize connector state".to_string()))
    }
}

impl ByteBudget {
    const fn new(limit: usize) -> Self {
        Self {
            limit,
            used: 0,
            last: None,
        }
    }

    /// Whether every change at `position` joins this batch. They join or wait together, as the
    /// checkpoint cannot stand between them, and `Ok(false)` leaves them for the next batch. Each
    /// position is placed once, in order.
    ///
    /// Only the first position of a batch can take it over the limit. A change over the payload
    /// limit also ends a batch that holds earlier positions, so they are still sent, and it is an
    /// error when its position is the first.
    fn place(
        &mut self,
        position: Position,
        changes: &[ChangeSize<'_>],
    ) -> Result<bool, MssqlError> {
        let mut bytes = 0usize;
        for change in changes {
            if let Err(error) = check_payload_size(change.table, position, change.payload_bytes) {
                return if self.last.is_some() {
                    Ok(false)
                } else {
                    Err(error)
                };
            }
            bytes = bytes
                .saturating_add(change.payload_bytes)
                .saturating_add(change.header_bytes)
                .saturating_add(MESSAGE_OVERHEAD_BYTES);
        }
        if self.last.is_some() && self.used.saturating_add(bytes) > self.limit {
            return Ok(false);
        }
        self.used = self.used.saturating_add(bytes);
        self.last = Some(position);
        Ok(true)
    }
}

#[async_trait]
impl Source for MssqlSource {
    async fn open(&mut self) -> Result<(), Error> {
        if self.state_unreadable {
            error!(
                "{CONNECTOR_NAME} connector with ID {} cannot decode its saved state",
                self.id
            );
            return Err(Error::InitError(
                "saved state cannot be decoded. Reset the connector's saved state to start over"
                    .to_string(),
            ));
        }
        let validated = validate_config(&self.config).inspect_err(|error| {
            error!(
                "Failed to validate {CONNECTOR_NAME} connector with ID {}: {error}",
                self.id
            );
        })?;
        if let Err(error) = self.open_with(&validated).await {
            error!(
                "Failed to open {CONNECTOR_NAME} connector with ID {}: {error}",
                self.id
            );
            return Err(Error::InitError(error.to_string()));
        }
        self.validated = Some(validated);
        Ok(())
    }

    fn batch_policy(&self) -> BatchPolicy {
        // CDC rows can be read again, so an Iggy outage must not stop the source.
        BatchPolicy::default().with_max_consecutive_nacks(None)
    }

    async fn poll(&self) -> Result<ProducedMessages, Error> {
        let Some(validated) = self.validated.as_ref() else {
            // Unreachable after a successful open(). The sleep keeps an SDK retry from spinning.
            sleep(Duration::from_secs(1)).await;
            return Err(Error::InvalidState);
        };
        if !self.skip_next_sleep.swap(false, Ordering::SeqCst) {
            sleep(validated.poll_interval).await;
        }
        // A restart reads from the saved state. If a batch went out before the state of `open()`
        // was saved, a restart could start at a different checkpoint, such as a newer `latest`,
        // and its first batch would differ from the one sent.
        if self.open_changes_pending.load(Ordering::SeqCst) {
            return self.state_only_batch().await;
        }
        if !stuck_retry_due(self.stuck.lock().await.retry_at, Instant::now()) {
            return self.state_only_batch().await;
        }

        let existing = self.client.lock().await.take();
        let mut client = match existing {
            Some(client) => client,
            None => match self.reconnect(validated).await {
                Ok(client) => client,
                Err(
                    error @ (MssqlError::DatabaseChanged { .. } | MssqlError::CdcNotEnabled { .. }),
                ) => {
                    return Ok(self.stage_stop(error).await);
                }
                // The SDK logs the returned error, so it is not logged here as well.
                Err(error) => return Err(error.into()),
            },
        };

        let outcome = self.read_batch(&mut client, validated).await;
        // A broken client is dropped here. The SDK logs the returned error, so it is not logged twice.
        if !matches!(&outcome, Err(error) if error.breaks_connection()) {
            *self.client.lock().await = Some(client);
        }

        // A stuck change is logged at most once a minute. An Err would make the SDK log it again on
        // every poll.
        if let Err(error) = &outcome
            && let Some(position) = error.stuck_position()
        {
            // Every other stuck error was reported, and its wait started, where it was found.
            if matches!(error, MssqlError::Undecodable { .. }) {
                // The connection is gone, so there is no age, but where reading resumes is known.
                let needed = self.needed_positions(&*self.state.lock().await);
                let resume = resume_lsn(&needed).map(|start_lsn| ResumePoint {
                    start_lsn,
                    age_seconds: None,
                });
                self.report_stuck(position, None, resume, error).await;
            }
            return self.state_only_batch().await;
        }
        let (messages, candidate) = outcome?;
        self.stuck.lock().await.retry_at = None;
        match candidate {
            Candidate::Stop(error) => Ok(self.stage_stop(error).await),
            Candidate::Batch {
                ref state,
                messages: count,
                size,
                ..
            } => {
                let serialized = state
                    .as_ref()
                    .map(|state| self.serialize_state(state))
                    .transpose()?;
                if count > 0 {
                    if validated.verbose_logging {
                        info!(
                            "{CONNECTOR_NAME} connector with ID {} polled {count} changes, rows read: {}",
                            self.id, size.rows_read
                        );
                    } else {
                        debug!(
                            "{CONNECTOR_NAME} connector with ID {} polled {count} changes, rows read: {}",
                            self.id, size.rows_read
                        );
                    }
                }
                *self.candidate.lock().await = Some(candidate);
                Ok(ProducedMessages {
                    schema: Schema::Json,
                    messages,
                    state: serialized,
                })
            }
        }
    }

    async fn on_batch_result(&self, result: SourceBatchResult) -> Result<(), Error> {
        let candidate = self.candidate.lock().await.take();
        match (candidate, result) {
            // stage_stop already logged the cause.
            (Some(Candidate::Stop(error)), _) => Err(error.into()),
            (
                Some(Candidate::Batch {
                    state,
                    messages,
                    behind,
                    size,
                }),
                SourceBatchResult::Ack,
            ) => {
                let bytes_per_row = size.bytes_per_row();
                if bytes_per_row > 0 {
                    self.bytes_per_row.store(bytes_per_row, Ordering::Relaxed);
                    self.acked_row_limit
                        .store(size.row_limit, Ordering::Relaxed);
                }
                if let Some(state) = state {
                    *self.state.lock().await = state;
                    self.open_changes_pending.store(false, Ordering::SeqCst);
                }
                let _: u64 = self.rows_emitted.fetch_add(messages, Ordering::Relaxed);
                self.skip_next_sleep.store(behind, Ordering::SeqCst);
                Ok(())
            }
            (Some(Candidate::Batch { .. }), SourceBatchResult::Nack) => {
                warn!(
                    "{CONNECTOR_NAME} connector with ID {} batch was not acknowledged. It is read again from the last checkpoint",
                    self.id
                );
                Ok(())
            }
            (None, _) => Ok(()),
        }
    }

    async fn close(&mut self) -> Result<(), Error> {
        *self.candidate.lock().await = None;
        *self.client.lock().await = None;
        // An operator compares this checkpoint with the minimum of a new capture instance before
        // dropping the old one. Two sources can read one database, so the line lists the tables.
        let state = self.state.lock().await.clone();
        let database = state
            .database
            .map_or_else(|| "unknown".to_string(), |database| database.name);
        let tables = self
            .instances
            .iter()
            .map(|instance| instance.table.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let saved_checkpoint = describe_saved_checkpoint(
            self.open_changes_pending.load(Ordering::SeqCst),
            state.checkpoint,
        );
        info!(
            "Closed {CONNECTOR_NAME} connector with ID {} on database {database} for tables [{tables}] after emitting {} changes. Saved checkpoint: {saved_checkpoint}",
            self.id,
            self.rows_emitted.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

fn validate_config(config: &MssqlSourceConfig) -> Result<ValidatedConfig, Error> {
    if config.tables.is_empty() {
        return Err(Error::InvalidConfigValue(
            "tables must list at least one schema.table".to_string(),
        ));
    }
    let mut seen = HashSet::with_capacity(config.tables.len());
    let mut tables = Vec::with_capacity(config.tables.len());
    for name in &config.tables {
        let table = TableName::from_str(name)
            .map_err(|error| Error::InvalidConfigValue(format!("tables: '{name}': {error}")))?;
        if !seen.insert(name.as_str()) {
            return Err(Error::InvalidConfigValue(format!(
                "tables: '{name}' is listed twice"
            )));
        }
        tables.push(table);
    }
    let batch_size = config.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
    if batch_size == 0 {
        return Err(Error::InvalidConfigValue(
            "batch_size must be greater than 0".to_string(),
        ));
    }
    let max_batch_bytes = config.max_batch_bytes.unwrap_or(DEFAULT_MAX_BATCH_BYTES);
    if max_batch_bytes == 0 {
        return Err(Error::InvalidConfigValue(
            "max_batch_bytes must be greater than 0".to_string(),
        ));
    }
    let poll_interval = parse_duration(
        config.poll_interval.as_deref(),
        DEFAULT_POLL_INTERVAL,
        "poll_interval",
    )?;
    let query_timeout = parse_duration(
        config.query_timeout.as_deref(),
        DEFAULT_QUERY_TIMEOUT,
        "query_timeout",
    )?;
    // The parse error can quote the string, so it is not passed on.
    let tiberius_config = tiberius::Config::from_ado_string(
        config.connection_string.expose_secret(),
    )
    .map_err(|_| {
        Error::InvalidConfigValue(
            "connection_string is not a valid ADO.NET connection string".to_string(),
        )
    })?;
    if names_no_server(config.connection_string.expose_secret()) {
        return Err(Error::InvalidConfigValue(
            "connection_string names no server. Without the key the driver connects to localhost, and with an \
             empty host it cannot connect. Set Server=<host> or Data Source=<host>. Other keys such as Address are \
             not read"
                .to_string(),
        ));
    }
    if names_instance_without_port(config.connection_string.expose_secret()) {
        return Err(Error::InvalidConfigValue(
            "connection_string names an instance (host\\instance) without a port. SQL Browser lookup is not \
             supported, so add the instance's port: Server=tcp:host,port"
                .to_string(),
        ));
    }
    if names_no_database(config.connection_string.expose_secret()) {
        return Err(Error::InvalidConfigValue(
            "connection_string names no database, so the login's default database would be read. Set \
             Database=<name>"
                .to_string(),
        ));
    }
    Ok(ValidatedConfig {
        tiberius_config,
        poll_interval,
        query_timeout,
        batch_size,
        max_batch_bytes,
        tables,
        verbose_logging: config.verbose_logging.unwrap_or(false),
    })
}

/// Without a server key tiberius 0.13 connects to `localhost`, and an empty host does not resolve.
/// The host is what it takes from the server value: the part after `tcp:` and before the port and
/// the instance.
fn names_no_server(connection_string: &str) -> bool {
    effective_server(connection_string).is_none_or(|server| {
        let address = server.strip_prefix("tcp:").unwrap_or(&server);
        address
            .split([',', '\\'])
            .next()
            .is_none_or(|host| host.trim().is_empty())
    })
}

/// A `Server=host\instance` value without `,port` makes the driver ask SQL Browser on UDP 1434.
fn names_instance_without_port(connection_string: &str) -> bool {
    effective_server(connection_string).is_some_and(|server| {
        let address = server.strip_prefix("tcp:").unwrap_or(&server);
        address.contains('\\') && !address.contains(',')
    })
}

/// The endpoint tiberius connects to: the last `Server` value, else the last `Data Source`. Other
/// aliases such as `Address` are ignored by tiberius 0.13, so they are ignored here too.
fn effective_server(connection_string: &str) -> Option<String> {
    let mut server = None;
    let mut data_source = None;
    for (key, value) in ado_pairs(connection_string) {
        match key.as_str() {
            "server" => server = Some(value),
            "data source" => data_source = Some(value),
            _ => {}
        }
    }
    server.or(data_source)
}

/// An absent or empty database leaves the login in its default database.
fn names_no_database(connection_string: &str) -> bool {
    effective_database(connection_string).is_none_or(|name| name.is_empty())
}

/// The database tiberius 0.13 connects to: `Database`, else `Initial Catalog`, else `DatabaseName`,
/// each by its last value.
fn effective_database(connection_string: &str) -> Option<String> {
    let mut database = None;
    let mut initial_catalog = None;
    let mut database_name = None;
    for (key, value) in ado_pairs(connection_string) {
        match key.as_str() {
            "database" => database = Some(value),
            "initial catalog" => initial_catalog = Some(value),
            "databasename" => database_name = Some(value),
            _ => {}
        }
    }
    database.or(initial_catalog).or(database_name)
}

/// Key and value pairs by the tokenizer rules of tiberius 0.13: `;` separates pairs, keys are trimmed
/// and lower-cased, and a value can be quoted with `'…'` or `"…"` (a doubled quote escapes) or `{…}`.
/// It runs only on a string tiberius already accepted, so malformed input needs no error.
fn ado_pairs(connection_string: &str) -> Vec<(String, String)> {
    let bytes = connection_string.as_bytes();
    let mut pairs = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        while index < bytes.len() && (bytes[index] == b';' || bytes[index].is_ascii_whitespace()) {
            index += 1;
        }
        if index >= bytes.len() {
            break;
        }
        let mut key = String::new();
        while index < bytes.len() && bytes[index] != b';' {
            if bytes[index] == b'=' {
                // `==` in a key is a literal `=`.
                if bytes.get(index + 1) == Some(&b'=') {
                    key.push('=');
                    index += 2;
                    continue;
                }
                index += 1;
                break;
            }
            key.push(char::from(bytes[index]));
            index += 1;
        }
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        let value = match bytes.get(index) {
            Some(&quote @ (b'\'' | b'"')) => {
                index += 1;
                let mut value = String::new();
                while index < bytes.len() {
                    if bytes[index] == quote {
                        if bytes.get(index + 1) == Some(&quote) {
                            value.push(char::from(quote));
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    value.push(char::from(bytes[index]));
                    index += 1;
                }
                value
            }
            Some(b'{') => {
                let start = index + 1;
                let end = connection_string[start..]
                    .find('}')
                    .map_or(bytes.len(), |offset| start + offset);
                index = end + 1;
                connection_string[start..end].to_string()
            }
            _ => {
                let end = connection_string[index..]
                    .find(';')
                    .map_or(bytes.len(), |offset| index + offset);
                let value = connection_string[index..end]
                    .trim_end_matches(|character: char| character.is_ascii_whitespace())
                    .to_string();
                index = end;
                value
            }
        };
        while index < bytes.len() && bytes[index] != b';' {
            index += 1;
        }
        let key = key
            .trim_matches(|character: char| character.is_ascii_whitespace())
            .to_ascii_lowercase();
        pairs.push((key, value));
    }
    pairs
}

fn parse_duration(value: Option<&str>, default: &str, field: &str) -> Result<Duration, Error> {
    let duration = HumanDuration::from_str(value.unwrap_or(default))
        .map(|duration| *duration)
        .map_err(|error| Error::InvalidConfigValue(format!("{field}: {error}")))?;
    if duration.is_zero() {
        return Err(Error::InvalidConfigValue(format!(
            "{field} must be greater than 0"
        )));
    }
    Ok(duration)
}

/// Resolves every configured table and rejects two names that reach the same table.
async fn resolve_tables(
    client: &mut CdcClient,
    tables: &[TableName],
) -> Result<Vec<TableName>, MssqlError> {
    let mut resolved_tables = Vec::with_capacity(tables.len());
    let mut canonical: BTreeMap<TableName, Vec<String>> = BTreeMap::new();
    for table in tables {
        let resolved = client.resolve_table(table).await?;
        canonical
            .entry(resolved.clone())
            .or_default()
            .push(table.to_string());
        resolved_tables.push(resolved);
    }
    if let Some((table, configured)) = canonical.iter().find(|(_, names)| names.len() > 1) {
        return Err(MssqlError::DuplicateTable {
            table: table.to_string(),
            configured: configured.clone(),
        });
    }
    Ok(resolved_tables)
}

/// Reads the database identity and maximum LSN, and fails when they no longer match `state`.
async fn read_identity(
    client: &mut CdcClient,
    state: &State,
) -> Result<(DatabaseIdentity, Option<Lsn>), MssqlError> {
    let (name, recovery_fork_guid) = client.database().await?;
    let identity = DatabaseIdentity {
        name,
        recovery_fork_guid,
    };
    // Before the CDC check. A connection string that reaches another database mostly reaches one
    // without CDC, and that has to read as the wrong database, not as CDC switched off.
    check_identity(state, &identity)?;
    client.check_cdc_enabled(&identity.name).await?;
    let max_lsn = client.max_lsn().await?;
    if let Some(max_lsn) = max_lsn {
        check_checkpoint(state.checkpoint, max_lsn)?;
    }
    Ok((identity, max_lsn))
}

/// Fails when the saved state belongs to another database than the one the connection reaches.
fn check_identity(state: &State, identity: &DatabaseIdentity) -> Result<(), MssqlError> {
    match &state.database {
        Some(saved) if saved != identity => Err(MssqlError::DatabaseChanged {
            cause: DatabaseChange::Identity {
                saved_name: saved.name.clone(),
                saved_fork: saved.recovery_fork_guid,
                name: identity.name.clone(),
                fork: identity.recovery_fork_guid,
            },
        }),
        // Only a state without progress is a fresh start. A position of an unknown database
        // would be applied to this one.
        None if state.checkpoint.is_some() || !state.tables.is_empty() => {
            Err(MssqlError::DatabaseChanged {
                cause: DatabaseChange::NoSavedIdentity,
            })
        }
        _ => Ok(()),
    }
}

/// A checkpoint above the newest LSN means the connection reaches an older state of the database:
/// it was restored or rolled back, or the connection string points at an older copy.
fn check_checkpoint(checkpoint: Option<Position>, max_lsn: Lsn) -> Result<(), MssqlError> {
    match checkpoint {
        Some(checkpoint) if checkpoint.start_lsn > max_lsn => Err(MssqlError::DatabaseChanged {
            cause: DatabaseChange::CheckpointAboveMaximum {
                checkpoint: checkpoint.start_lsn,
                max_lsn,
            },
        }),
        _ => Ok(()),
    }
}

/// The error for a configured table that has no capture instance. A new table without CDC can have
/// taken the name of a renamed one, and then the renamed table is what the operator has to know
/// about. Not when it is configured under its new name: then this table only lacks CDC.
async fn replaced_or_not_captured(
    client: &mut CdcClient,
    state: &State,
    configured: &HashSet<String>,
    table: String,
) -> Result<MssqlError, MssqlError> {
    let entry = state.tables.get(&table);
    let saved = entry.and_then(|entry| entry.source_object_id);
    let tracked = match saved {
        Some(source_object_id) => client
            .tracked_table(source_object_id)
            .await?
            .map(|tracked| (source_object_id, tracked)),
        None => None,
    };
    Ok(not_captured_error(
        table,
        entry.is_some(),
        tracked,
        configured,
    ))
}

/// `tracked` is the table that the state under this name was saved for, when CDC still lists it.
/// When it is configured under a new name, the state follows it there, and this table has none.
/// Otherwise the state stays under this name, and no new instance reaches back to it.
fn not_captured_error(
    table: String,
    has_entry: bool,
    tracked: Option<(i32, TrackedTable)>,
    configured: &HashSet<String>,
) -> MssqlError {
    match tracked {
        Some((source_object_id, tracked)) if !is_configured(&tracked, configured) => {
            table_replaced(table, tracked, source_object_id)
        }
        tracked => MssqlError::TableNotCaptured {
            table,
            has_saved_state: has_entry && tracked.is_none(),
        },
    }
}

/// False for a table whose name cannot be read.
fn is_configured(tracked: &TrackedTable, configured: &HashSet<String>) -> bool {
    tracked
        .name
        .as_ref()
        .is_some_and(|name| configured.contains(&name.to_string()))
}

fn table_replaced(table: String, tracked: TrackedTable, source_object_id: i32) -> MssqlError {
    MssqlError::TableReplaced {
        table,
        saved_for: tracked.name.map(|name| name.to_string()),
        capture_instance: tracked.capture_instance,
        source_object_id,
    }
}

/// The saved names that are not configured names, for SQL Server to resolve. A name that does not
/// parse as `schema.table` cannot be asked about and stays where it is.
fn unconfigured_names(
    tables: &BTreeMap<String, TableState>,
    configured: &HashSet<String>,
) -> Vec<(String, TableName)> {
    tables
        .keys()
        .filter(|key| !configured.contains(*key))
        .filter_map(|key| Some((key.clone(), TableName::from_str(key).ok()?)))
        .collect()
}

/// The name SQL Server now gives the table a saved name resolves to. `None` when it resolves to no
/// table, the usual case: the table was renamed or dropped, or the login cannot see it.
fn current_name(resolved: Result<TableName, MssqlError>) -> Result<Option<String>, MssqlError> {
    match resolved {
        Ok(resolved) => Ok(Some(resolved.to_string())),
        Err(MssqlError::TableNotFound { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Moves the state saved under `key` to `resolved`, the name SQL Server now resolves `key` to.
/// Only to a configured name that has no state of its own.
///
/// An entry saved without an `object_id` moves too. Nothing can then tell it from the table's own
/// state, so a new table under the name fails the start because the recorded capture instance is
/// not one of its own, as it does when the new table has the same spelling. Left in place, the
/// entry would let the new table start as a first read.
fn move_state(
    tables: &mut BTreeMap<String, TableState>,
    key: &str,
    resolved: &str,
    configured: &HashSet<String>,
) -> bool {
    if !configured.contains(resolved) || tables.contains_key(resolved) {
        return false;
    }
    let Some(entry) = tables.remove(key) else {
        return false;
    };
    let _: Option<TableState> = tables.insert(resolved.to_string(), entry);
    true
}

/// The saved `object_id` of each configured name that now names another table and whose state no
/// configured table claimed. State of a table that is no longer configured is not among them.
fn displaced<'a>(
    unclaimed: &'a BTreeMap<String, TableState>,
    configured: &HashSet<String>,
) -> Vec<(&'a str, i32)> {
    unclaimed
        .iter()
        .filter(|(table, _)| configured.contains(*table))
        .filter_map(|(table, entry)| Some((table.as_str(), entry.source_object_id?)))
        .collect()
}

/// The state of a configured table that is this table under an old name: two configured tables
/// swapped names, or `follow_respelled_names` moved the state of a renamed table to the respelled
/// name that a new table took.
fn take_by_object_id(
    tables: &mut BTreeMap<String, TableState>,
    source_object_id: i32,
) -> Option<(String, TableState)> {
    let old_key = tables
        .iter()
        .find(|(_, entry)| entry.source_object_id == Some(source_object_id))
        .map(|(key, _)| key.clone())?;
    tables.remove_entry(&old_key)
}

/// The state of an unconfigured table that is this table under an old name: the same
/// `object_id`, which a rename keeps. State saved without the id falls back to the capture
/// instance, as a rename keeps its name too.
fn take_renamed(
    unclaimed: &mut BTreeMap<String, TableState>,
    source_object_id: i32,
    names: &[&str],
) -> Option<(String, TableState)> {
    let old_key = unclaimed
        .iter()
        .find(|(_, entry)| {
            entry.source_object_id.map_or_else(
                || names.contains(&entry.capture_instance.as_str()),
                |id| id == source_object_id,
            )
        })
        .map(|(key, _)| key.clone())?;
    unclaimed.remove_entry(&old_key)
}

/// The checkpoint when it is at or above the table's floor, else the floor itself.
fn next_needed(checkpoint: Option<Position>, floor: Lsn) -> Position {
    match checkpoint {
        Some(checkpoint) if checkpoint.start_lsn >= floor => checkpoint,
        _ => Position::start_of(floor),
    }
}

/// The instances that are still listed, and the name, minimum and start of each. One that was
/// dropped after it was listed has no minimum. Left in with a zero minimum, it would read as listed
/// without access, and a recorded instance would then stop the source instead of switching.
fn still_listed(
    discovered: Vec<DiscoveredInstance>,
    listed_lsns: Vec<Option<ListedLsns>>,
) -> (Vec<DiscoveredInstance>, Vec<ListedInstance>) {
    let mut kept = Vec::with_capacity(discovered.len());
    let mut listed = Vec::with_capacity(discovered.len());
    for (instance, lsns) in discovered.into_iter().zip(listed_lsns) {
        if let Some(lsns) = lsns {
            listed.push(ListedInstance {
                name: instance.name.clone(),
                lsns,
            });
            kept.push(instance);
        }
    }
    (kept, listed)
}

/// True when a table read for the first time starts at an instance whose minimum lies past the
/// first LSN that can hold a change after `needed`, so changes in between may be missing. Not
/// for a zero LSN, which stands for no position: every table then reads from its minimum.
fn starts_past(needed: Position, min_lsn: Lsn) -> bool {
    !needed.start_lsn.is_zero() && min_lsn > needed.next_lsn()
}

/// [`choose_instance`] for the changes after `needed`. After a completed transaction the first
/// LSN that can hold one is the next LSN, so an instance that starts right there covers them.
fn choose_instance_after(
    instances: &[ListedInstance],
    needed: Option<Position>,
    recorded: Option<&str>,
) -> Choice {
    choose_instance(instances, needed.map(Position::next_lsn), recorded)
}

/// The recorded instance while it covers `next_needed`, else the oldest instance whose minimum is
/// at or below `next_needed`. Zero minimums are unusable.
///
/// A newer instance holds no change from before it was created. SQL Server creates it only once
/// no open transaction has written to the table, so it holds every later change. A table reads
/// the oldest instance that covers it, and moves to a newer one, which can capture other columns,
/// only when the recorded instance stops covering it: it was dropped, or cleanup moved its minimum
/// above `next_needed`. A recorded instance that is listed with a zero minimum still holds its
/// rows, but the login cannot read them, so that is `Unreadable` and never a switch.
///
/// Without `next_needed`, an earliest start with no checkpoint, the instance with the lowest
/// minimum, which retains the most history. A table never read whose `next_needed` is below every
/// minimum also starts at the lowest minimum, as nothing below it is retained. Both are
/// `EarlierUnreadable` when an instance with a zero minimum starts below that minimum.
fn choose_instance(
    instances: &[ListedInstance],
    next_needed: Option<Lsn>,
    recorded: Option<&str>,
) -> Choice {
    let recorded_minimum = recorded.and_then(|recorded| {
        instances
            .iter()
            .position(|instance| instance.name == recorded)
            .map(|index| (index, instances[index].lsns))
    });
    if let Some((index, lsns)) = recorded_minimum
        && !lsns.is_readable()
    {
        return Choice::Unreadable(index);
    }
    let Some(next_needed) = next_needed else {
        return lowest_minimum(instances);
    };
    if let Some((index, lsns)) = recorded_minimum
        && lsns.min_lsn <= next_needed
    {
        return Choice::Use(index);
    }
    if let Some(index) = instances
        .iter()
        .rposition(|instance| instance.lsns.is_readable() && instance.lsns.min_lsn <= next_needed)
    {
        return Choice::Use(index);
    }
    match (recorded, recorded_minimum) {
        (None, _) => lowest_minimum(instances),
        (Some(_), Some((_, lsns))) => Choice::Gap {
            min_lsn: lsns.min_lsn,
            unreadable: unreadable_from(instances, next_needed),
        },
        (Some(_), None) => Choice::NoUsable,
    }
}

/// An instance the login cannot read whose change table starts at or below `next_needed`, so it
/// may still hold what the readable ones lost. One that starts above cannot close the gap.
fn unreadable_from(instances: &[ListedInstance], next_needed: Lsn) -> Option<usize> {
    instances.iter().position(|instance| {
        !instance.lsns.is_readable()
            && instance
                .lsns
                .start_lsn
                .is_some_and(|start_lsn| start_lsn <= next_needed)
    })
}

/// The gap that startup reports once no instance the login can read holds what the table needs.
fn startup_gap(
    table: String,
    needed: Option<Position>,
    min_lsn: Lsn,
    unreadable: Option<String>,
) -> MssqlError {
    MssqlError::LsnGap {
        table,
        next_needed: needed.map_or(Lsn::ZERO, Position::next_lsn),
        min_lsn,
        found: GapFound::AtStartup { unreadable },
    }
}

/// The usable instance with the lowest minimum. The list is newest first, it is walked in reverse,
/// and `min_by_key` keeps the first of equal minimums, so a tie goes to the oldest instance.
///
/// An instance that the login cannot read holds changes the chosen one lacks when its change
/// table starts below the chosen minimum, so the start would skip them. That is normally the
/// older instance, until cleanup has moved its start up to that minimum. An instance without a
/// start holds no changes yet.
fn lowest_minimum(instances: &[ListedInstance]) -> Choice {
    let Some((chosen, minimum)) = instances
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, instance)| instance.lsns.is_readable())
        .map(|(index, instance)| (index, instance.lsns.min_lsn))
        .min_by_key(|(_, min_lsn)| *min_lsn)
    else {
        return Choice::NoUsable;
    };
    instances
        .iter()
        .position(|other| {
            !other.lsns.is_readable()
                && other
                    .lsns
                    .start_lsn
                    .is_some_and(|start_lsn| start_lsn < minimum)
        })
        .map_or(Choice::Use(chosen), |unreadable| {
            Choice::EarlierUnreadable { unreadable, chosen }
        })
}

/// A gap when cleanup moved the minimum past the next needed LSN, or a missing instance when it is zero.
fn check_minimum(
    instance: &CaptureInstance,
    next_needed: Position,
    min_lsn: Lsn,
) -> Option<MssqlError> {
    if min_lsn.is_zero() {
        return Some(MssqlError::InstanceMissing {
            table: instance.key.clone(),
            capture_instance: instance.name.clone(),
            source_object_id: instance.source_object_id,
        });
    }
    (min_lsn > next_needed.next_lsn()).then(|| MssqlError::LsnGap {
        table: instance.key.clone(),
        next_needed: next_needed.next_lsn(),
        min_lsn,
        found: GapFound::WhileRunning,
    })
}

/// What a rejected row query becomes once its lasting causes were checked: a stop for the cause
/// that was found, else the rejection itself.
fn after_stop_check(
    error: MssqlError,
    check: Result<Option<MssqlError>, MssqlError>,
) -> Result<Candidate, MssqlError> {
    match check {
        Ok(Some(cause)) => Ok(Candidate::Stop(cause)),
        // The check found the connection broken, and only this error makes `poll()` drop the client.
        Err(check_error) if check_error.breaks_connection() => Err(check_error),
        Ok(None) | Err(_) => Err(error),
    }
}

/// A column whose type no longer matches the cast or the LOB handling planned for it. An instance
/// that is gone reports no columns here, and the minimum check reports it.
fn check_columns(instance: &CaptureInstance, current: &[CapturedColumn]) -> Option<MssqlError> {
    // Unchanged columns compare equal as lists, so the common case skips the lookup by name.
    if current.is_empty() || instance.columns == current {
        return None;
    }
    instance
        .columns
        .iter()
        .enumerate()
        .find_map(|(index, planned)| {
            // Both lists are in ordinal order, so a column that is still captured sits at the same
            // place unless the list shifted. Only then is it looked up by name.
            let now = match current.get(index) {
                Some(same_place) if same_place.name == planned.name => Some(same_place),
                _ => current.iter().find(|column| column.name == planned.name),
            };
            // After one compatible change the lists differ on every poll. An equal pair is settled
            // here, without building the select expressions that `reads_like` compares.
            if now == Some(planned) || now.is_some_and(|now| planned.reads_like(now)) {
                return None;
            }
            // A restart cannot read this type either, so the stop says what `open()` would say.
            if let Some(now) = now
                && now.select_expression().is_none()
            {
                return Some(MssqlError::UnsupportedType {
                    table: instance.key.clone(),
                    columns: vec![(now.name.clone(), now.sql_type.clone())],
                });
            }
            Some(MssqlError::ColumnChanged {
                table: instance.key.clone(),
                column: planned.name.clone(),
                was: planned.type_label(),
                now: now.map(CapturedColumn::type_label),
            })
        })
}

/// Serializes the events in order and keeps the positions the byte budget admits. Only their
/// change rows and bytes are counted, as they size the next read.
fn place_events(
    events: Vec<EncodedEvent<'_>>,
    max_batch_bytes: usize,
) -> Result<EncodedBatch, MssqlError> {
    let mut messages = Vec::with_capacity(events.len());
    let mut budget = ByteBudget::new(max_batch_bytes);
    // The changes at one position are placed together. Both buffers are reused.
    let mut group = Vec::new();
    let mut sizes = Vec::new();
    let mut rows_sent = 0;
    // Consumed, so each JSON tree is freed once its payload is serialized.
    let mut events = events.into_iter().peekable();
    while let Some(first) = events.next() {
        let position = first.position;
        sizes.clear();
        let mut group_rows = 0;
        let mut next = Some(first);
        while let Some(event) = next {
            group_rows += event.rows;
            let message = produced_message(&event)
                .map_err(|error| MssqlError::Encoding(error.to_string()))?;
            sizes.push(ChangeSize {
                table: event.table,
                payload_bytes: message.payload.len(),
                header_bytes: header_bytes(&event),
            });
            group.push(message);
            next = events.next_if(|following| following.position == position);
        }
        if !budget.place(position, &sizes)? {
            return Ok(EncodedBatch {
                messages,
                cut_at: budget.last,
                rows_sent,
                bytes_sent: budget.used,
            });
        }
        messages.append(&mut group);
        rows_sent += group_rows;
    }
    Ok(EncodedBatch {
        messages,
        cut_at: None,
        rows_sent,
        bytes_sent: budget.used,
    })
}

/// How many change rows fit a batch: about as many as `max_batch_bytes` holds at the size of the
/// last `ACKed` rows, at least one and at most `batch_size`. Without an estimate it is
/// `batch_size`. The poll reads no more than that, and fewer while `grown_from` still caps the
/// read. The cut still extends to the end of its last position.
fn row_limit(batch_size: usize, max_batch_bytes: usize, bytes_per_row: u64) -> usize {
    if bytes_per_row == 0 {
        return batch_size;
    }
    let fitting = (max_batch_bytes as u64) / bytes_per_row;
    usize::try_from(fitting)
        .unwrap_or(usize::MAX)
        .clamp(1, batch_size)
}

/// `fitting` rows, but at most [`ROW_LIMIT_GROWTH`] times the read of the last `ACKed` batch that
/// sent rows. A read shrinks in one step and grows in several. Without such a batch, `fitting`.
fn grown_from(acked_row_limit: usize, fitting: usize) -> usize {
    if acked_row_limit == 0 {
        return fitting;
    }
    fitting.min(acked_row_limit.saturating_mul(ROW_LIMIT_GROWTH))
}

/// The checkpoint a batch stages, and whether changes are left for the next poll. A batch cut by
/// the byte budget ends at `cut_at`, before `last`. Caught up, the checkpoint is the idle watermark.
fn next_checkpoint(
    cut_at: Option<Position>,
    last: Option<Position>,
    keys_left: bool,
    current: Option<Position>,
    to: Lsn,
) -> (Option<Position>, bool) {
    let behind = cut_at.is_some() || keys_left;
    let checkpoint = if behind {
        // One of the two is set whenever the source is behind. The fallback keeps the checkpoint
        // if that ever breaks, as `None` would restart every table from its oldest change.
        cut_at.or(last).or(current)
    } else {
        Some(Position::end_of(to))
    };
    (checkpoint, behind)
}

/// No checkpoint yet under `latest`. A NULL maximum means no change exists, so every table reads from its floor.
fn latest_checkpoint(max_lsn: Option<Lsn>) -> Position {
    max_lsn.map_or_else(|| Position::start_of(Lsn::ZERO), Position::end_of)
}

/// Where a stuck change is. An undecodable change is only known to come after `position`, the
/// one its table needs next. It can share that start LSN, and the commit time is not known.
fn stuck_location(error: &MssqlError, position: Position, age_seconds: Option<i64>) -> String {
    if matches!(error, MssqlError::Undecodable { .. }) {
        return format!("on a change at or after start_lsn {}", position.start_lsn);
    }
    age_seconds.map_or_else(
        || format!("at start_lsn {}", position.start_lsn),
        |seconds| {
            format!(
                "at start_lsn {} (committed {seconds}s ago)",
                position.start_lsn
            )
        },
    )
}

/// The lowest LSN any table needs next. `None` without tables, or when nothing was read yet and
/// the position is still zero.
fn resume_lsn(needed: &[Position]) -> Option<Lsn> {
    needed
        .iter()
        .map(|position| position.start_lsn)
        .min()
        .filter(|start_lsn| !start_lsn.is_zero())
}

/// When the source will stop if the stuck change stays. The age is that of the point where
/// reading resumes. The stop needs a captured commit after that point, so it can come later
/// than the age suggests and never earlier.
fn retention_warning(resume: Option<ResumePoint>) -> String {
    match resume {
        None => {
            "The source stops with a gap once CDC retention passes the saved checkpoint".to_string()
        }
        Some(ResumePoint {
            start_lsn,
            age_seconds: Some(seconds),
        }) => format!(
            "The source stops with a gap once CDC retention passes start_lsn {start_lsn}, where reading resumes (committed {seconds}s ago)"
        ),
        Some(ResumePoint {
            start_lsn,
            age_seconds: None,
        }) => format!(
            "The source stops with a gap once CDC retention passes start_lsn {start_lsn}, where reading resumes"
        ),
    }
}

/// True when no change is stuck, or the wait before reading a stuck change again is over.
fn stuck_retry_due(retry_at: Option<Instant>, now: Instant) -> bool {
    retry_at.is_none_or(|at| now >= at)
}

/// A new stuck position logs at once. The same position logs again once `STUCK_LOG_INTERVAL` passed.
fn should_log_stuck(last: Option<(Position, Instant)>, position: Position, now: Instant) -> bool {
    !matches!(last, Some((logged, at)) if logged == position && now.duration_since(at) < STUCK_LOG_INTERVAL)
}

/// Iggy rejects a larger message, and the batch would be `NACKed` forever.
fn check_payload_size(
    table: &TableName,
    position: Position,
    bytes: usize,
) -> Result<(), MssqlError> {
    if bytes > MAX_PAYLOAD_SIZE as usize {
        return Err(MssqlError::PayloadTooLarge {
            table: table.to_string(),
            position,
            bytes,
            limit: MAX_PAYLOAD_SIZE,
        });
    }
    Ok(())
}

fn produced_message(event: &EncodedEvent<'_>) -> Result<ProducedMessage, serde_json::Error> {
    Ok(ProducedMessage {
        id: Some(event.id),
        checksum: None,
        timestamp: None,
        origin_timestamp: None,
        headers: commit_time_header(event),
        payload: serde_json::to_vec(&event.event)?,
    })
}

/// The commit time as the payload gives it. Left out when SQL Server has no time for the LSN.
fn commit_time_header(event: &EncodedEvent<'_>) -> Option<BTreeMap<HeaderKey, HeaderValue>> {
    let key = HeaderKey::try_from(HEADER_COMMIT_TIME).ok()?;
    let value = HeaderValue::try_from(event.event.commit_time()?).ok()?;
    Some(BTreeMap::from([(key, value)]))
}

/// The bytes that `commit_time_header` adds to the message.
fn header_bytes(event: &EncodedEvent<'_>) -> usize {
    event.event.commit_time().map_or(0, |commit_time| {
        HEADER_FRAMING_BYTES + HEADER_COMMIT_TIME.len() + commit_time.len()
    })
}

fn describe_checkpoint(checkpoint: Option<Position>) -> String {
    checkpoint.map_or_else(|| "none".to_string(), |position| position.to_string())
}

/// A checkpoint that the runtime has saved. The state is committed only on ACK, which follows the
/// save, so this is the saved checkpoint or, when a stop cut off the last ACK, the one before it.
/// What `open()` changed is not saved until the first ACK.
fn describe_saved_checkpoint(open_changes_pending: bool, checkpoint: Option<Position>) -> String {
    if open_changes_pending {
        return "not saved yet".to_string();
    }
    describe_checkpoint(checkpoint)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsn::test_support::{lsn, position};

    const FORK: Uuid = Uuid::from_u128(1);
    const CONNECTION_STRING: &str = "Server=tcp:localhost,1433;Database=shop;User Id=sa;Password=Secret_Passw0rd;TrustServerCertificate=true";

    fn test_config() -> MssqlSourceConfig {
        MssqlSourceConfig {
            connection_string: SecretString::from(CONNECTION_STRING),
            tables: vec!["dbo.users".to_string()],
            poll_interval: None,
            batch_size: None,
            max_batch_bytes: None,
            query_timeout: None,
            start_position: StartPosition::default(),
            verbose_logging: None,
        }
    }

    fn identity(fork: u128) -> DatabaseIdentity {
        DatabaseIdentity {
            name: "shop".to_string(),
            recovery_fork_guid: Uuid::from_u128(fork),
        }
    }

    fn saved_state() -> State {
        State {
            database: Some(identity(1)),
            checkpoint: Some(position(5, 2, 2)),
            tables: BTreeMap::from([(
                "dbo.users".to_string(),
                TableState {
                    capture_instance: "dbo_users".to_string(),
                    floor: lsn(1),
                    source_object_id: None,
                },
            )]),
        }
    }

    fn users_instance() -> CaptureInstance {
        let discovered = DiscoveredInstance {
            name: "dbo_users".to_string(),
            source_object_id: 7,
            columns: vec![CapturedColumn::new(
                "id".to_string(),
                1,
                "int".to_string(),
                4,
            )],
        };
        CaptureInstance::new(discovered, TableName::new("dbo", "users")).expect("supported")
    }

    fn reconciled(state: State, tables: &[(&str, i32, &str)]) -> BTreeMap<String, TableState> {
        reconciled_with_unclaimed(state, tables).0
    }

    /// The table states after every table in `tables` was reconciled, and what no table claimed.
    fn reconciled_with_unclaimed(
        mut state: State,
        tables: &[(&str, i32, &str)],
    ) -> (BTreeMap<String, TableState>, BTreeMap<String, TableState>) {
        let source = MssqlSource::new(1, test_config(), None);
        let mut unclaimed = BTreeMap::new();
        for (key, source_object_id, capture_instance) in tables {
            source.reconcile_table_state(
                &mut state,
                &mut unclaimed,
                key,
                *source_object_id,
                &[capture_instance],
            );
        }
        (state.tables, unclaimed)
    }

    fn configured(tables: &[&str]) -> HashSet<String> {
        tables.iter().map(ToString::to_string).collect()
    }

    fn state_of(tables: &[(&str, TableState)]) -> State {
        State {
            tables: tables
                .iter()
                .map(|(key, entry)| ((*key).to_string(), entry.clone()))
                .collect(),
            ..State::default()
        }
    }

    fn instance_with(sql_type: &str, max_length: i16) -> CaptureInstance {
        instance_of(vec![balance_column(sql_type, max_length)])
    }

    fn balance_column(sql_type: &str, max_length: i16) -> CapturedColumn {
        CapturedColumn::new("balance".to_string(), 1, sql_type.to_string(), max_length)
    }

    fn rejected_query() -> MssqlError {
        MssqlError::Server {
            number: 8115,
            message: "Arithmetic overflow".to_string(),
        }
    }

    /// Each readable instance starts at its minimum. An unreadable one, with a zero minimum, has
    /// no start here, so tests of the start comparison build it with `listed_instance`.
    fn instances(minimums: &[(&str, u8)]) -> Vec<ListedInstance> {
        minimums
            .iter()
            .map(|(name, min_lsn)| {
                let mut instance = listed_instance(name, *min_lsn, *min_lsn);
                if *min_lsn == 0 {
                    instance.lsns.start_lsn = None;
                }
                instance
            })
            .collect()
    }

    fn listed_instance(name: &str, min_lsn: u8, start_lsn: u8) -> ListedInstance {
        ListedInstance {
            name: name.to_string(),
            lsns: ListedLsns {
                min_lsn: lsn(min_lsn),
                start_lsn: Some(lsn(start_lsn)),
            },
        }
    }

    fn stage_batch(source: &MssqlSource, behind: bool) {
        *source.candidate.blocking_lock() = Some(Candidate::Batch {
            state: Some(saved_state()),
            messages: 3,
            behind,
            // The read asked for more rows than came back, so a test can tell the two apart.
            size: BatchSize {
                row_limit: 16,
                rows_read: 10,
                rows_sent: 4,
                bytes_sent: 1001,
            },
        });
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Runtime::new()
            .expect("runtime")
            .block_on(future)
    }

    fn rejected(config: &MssqlSourceConfig) -> String {
        match validate_config(config) {
            Err(Error::InvalidConfigValue(message)) => message,
            other => panic!("expected InvalidConfigValue, got {other:?}"),
        }
    }

    #[test]
    fn given_empty_tables_should_reject_configuration() {
        let config = MssqlSourceConfig {
            tables: Vec::new(),
            ..test_config()
        };

        assert!(rejected(&config).contains("tables"));
    }

    #[test]
    fn given_table_without_schema_should_reject_configuration() {
        let config = MssqlSourceConfig {
            tables: vec!["users".to_string()],
            ..test_config()
        };

        assert!(rejected(&config).contains("'users'"));
    }

    #[test]
    fn given_bracketed_table_should_reject_configuration() {
        let config = MssqlSourceConfig {
            tables: vec!["[dbo].[users]".to_string()],
            ..test_config()
        };

        assert!(rejected(&config).contains("brackets"));
    }

    #[test]
    fn given_duplicate_table_should_reject_configuration() {
        let config = MssqlSourceConfig {
            tables: vec!["dbo.users".to_string(), "dbo.users".to_string()],
            ..test_config()
        };

        assert!(rejected(&config).contains("twice"));
    }

    #[test]
    fn given_zero_batch_size_should_reject_configuration() {
        let config = MssqlSourceConfig {
            batch_size: Some(0),
            ..test_config()
        };

        assert!(rejected(&config).contains("batch_size"));
    }

    #[test]
    fn given_zero_max_batch_bytes_should_reject_configuration() {
        let config = MssqlSourceConfig {
            max_batch_bytes: Some(0),
            ..test_config()
        };

        assert!(rejected(&config).contains("max_batch_bytes"));
    }

    #[test]
    fn given_zero_poll_interval_should_reject_configuration() {
        let config = MssqlSourceConfig {
            poll_interval: Some("0s".to_string()),
            ..test_config()
        };

        assert!(rejected(&config).contains("poll_interval"));
    }

    #[test]
    fn given_invalid_query_timeout_should_reject_configuration() {
        let config = MssqlSourceConfig {
            query_timeout: Some("soon".to_string()),
            ..test_config()
        };

        assert!(rejected(&config).contains("query_timeout"));
    }

    #[test]
    fn given_invalid_connection_string_should_reject_configuration_without_echoing_it() {
        let config = MssqlSourceConfig {
            connection_string: SecretString::from("Server=tcp:localhost,notaport;Password=hunter2"),
            ..test_config()
        };

        let message = rejected(&config);

        assert!(message.contains("connection_string"));
        assert!(!message.contains("hunter2"));
    }

    #[test]
    fn given_missing_optional_fields_should_use_defaults() {
        let validated = validate_config(&test_config()).expect("valid");

        assert_eq!(validated.batch_size, DEFAULT_BATCH_SIZE);
        assert_eq!(validated.max_batch_bytes, DEFAULT_MAX_BATCH_BYTES);
        assert_eq!(validated.poll_interval, Duration::from_secs(1));
        assert_eq!(validated.query_timeout, Duration::from_secs(30));
        assert!(!validated.verbose_logging);
        assert_eq!(validated.tables, vec![TableName::new("dbo", "users")]);
    }

    #[test]
    fn given_missing_start_position_should_default_to_earliest() {
        let config: MssqlSourceConfig = serde_json::from_value(serde_json::json!({
            "connection_string": CONNECTION_STRING,
            "tables": ["dbo.users"],
        }))
        .expect("config");

        assert_eq!(config.start_position, StartPosition::Earliest);
    }

    #[test]
    fn given_latest_start_position_should_deserialize() {
        let config: MssqlSourceConfig = serde_json::from_value(serde_json::json!({
            "connection_string": CONNECTION_STRING,
            "tables": ["dbo.users"],
            "start_position": "latest",
        }))
        .expect("config");

        assert_eq!(config.start_position, StartPosition::Latest);
    }

    #[test]
    fn given_config_debug_should_not_contain_password() {
        let source = MssqlSource::new(1, test_config(), None);

        assert!(!format!("{source:?}").contains("Secret_Passw0rd"));
    }

    // The parsed config holds tiberius::Config, whose Debug includes the login.
    #[test]
    fn given_validated_config_debug_should_not_contain_password() {
        let validated = validate_config(&test_config()).expect("valid");

        assert!(!format!("{validated:?}").contains("Secret_Passw0rd"));
    }

    #[test]
    fn given_persisted_state_should_restore_it() {
        let saved = saved_state();
        let connector_state = ConnectorState(rmp_serde::to_vec(&saved).expect("serialize"));

        let source = MssqlSource::new(1, test_config(), Some(connector_state));

        assert!(!source.state_unreadable);
        assert_eq!(*source.state.blocking_lock(), saved);
    }

    #[test]
    fn given_no_state_should_start_fresh() {
        let source = MssqlSource::new(1, test_config(), None);

        assert!(!source.state_unreadable);
        assert_eq!(*source.state.blocking_lock(), State::default());
    }

    // Starting fresh would lose the restore check and, with `latest`, skip changes.
    #[test]
    fn given_invalid_state_should_refuse_to_open() {
        let invalid = ConnectorState(b"not valid msgpack".to_vec());
        let mut source = MssqlSource::new(1, test_config(), Some(invalid));

        let result = block_on(source.open());

        assert!(
            matches!(&result, Err(Error::InitError(message)) if message.contains("cannot be decoded")),
            "{result:?}"
        );
    }

    #[test]
    fn given_state_with_appended_field_should_keep_saved_values() {
        #[derive(Debug, Deserialize)]
        struct NextState {
            database: Option<DatabaseIdentity>,
            checkpoint: Option<Position>,
            tables: BTreeMap<String, TableState>,
            #[serde(default)]
            added: Option<u32>,
        }
        let saved = saved_state();

        let next: NextState = rmp_serde::from_slice(&rmp_serde::to_vec(&saved).expect("serialize"))
            .expect("deserialize");

        assert_eq!(next.database, saved.database);
        assert_eq!(next.checkpoint, saved.checkpoint);
        assert_eq!(next.tables, saved.tables);
        assert_eq!(next.added, None);
    }

    #[test]
    fn state_should_be_serializable_and_deserializable() {
        let original = saved_state();

        let bytes = rmp_serde::to_vec(&original).expect("serialize");
        let decoded: State = rmp_serde::from_slice(&bytes).expect("deserialize");

        assert_eq!(decoded, original);
    }

    // Saved checkpoints must keep decoding after an upgrade. Change these bytes only with a migration.
    #[test]
    fn given_state_bytes_from_this_version_should_decode() {
        const SAVED: &str = "9392a473686f70c41000000000000000000000000000000001939a00000000000000000005029a0000000000000000000281a964626f2e757365727392a964626f5f75736572739a00000000000000000001";
        let bytes: Vec<u8> = (0..SAVED.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&SAVED[index..index + 2], 16).expect("hex"))
            .collect();

        let decoded: State = rmp_serde::from_slice(&bytes).expect("deserialize");

        assert_eq!(decoded, saved_state());
    }

    #[test]
    fn given_named_instance_without_port_should_reject_configuration() {
        let config = MssqlSourceConfig {
            connection_string: SecretString::from(
                "Server=tcp:sql01\\SALES;Database=shop;User Id=sa;Password=x",
            ),
            ..test_config()
        };

        assert!(rejected(&config).contains("without a port"));
    }

    #[test]
    fn given_named_instance_with_port_should_accept_configuration() {
        let config = MssqlSourceConfig {
            connection_string: SecretString::from(
                "Data Source=sql01\\SALES,1433;Database=shop;User Id=sa;Password=x",
            ),
            ..test_config()
        };

        assert!(validate_config(&config).is_ok());
    }

    #[test]
    fn given_connection_string_without_server_should_reject_configuration() {
        for connection_string in [
            // tiberius reads no alias but `Data Source`, and would connect to localhost.
            "Address=remote;Database=shop;User Id=sa;Password=x",
            "Addr=remote;Database=shop;User Id=sa;Password=x",
            "Network Address=remote;Database=shop;User Id=sa;Password=x",
            "Database=shop;User Id=sa;Password=x",
            "Server=;Database=shop;User Id=sa;Password=x",
            "Server=tcp:,1433;Database=shop;User Id=sa;Password=x",
            "Data Source= ;Database=shop;User Id=sa;Password=x",
            // `Server` wins over `Data Source`, also when it is empty.
            "Data Source=sql;Server=;Database=shop;User Id=sa;Password=x",
            // An instance or a port without a host.
            r"Server=\SALES,1433;Database=shop;User Id=sa;Password=x",
            r"Server=tcp:\SALES,1433;Database=shop;User Id=sa;Password=x",
        ] {
            let config = with_connection_string(connection_string);

            assert!(
                rejected(&config).contains("names no server"),
                "{connection_string}"
            );
        }
    }

    #[test]
    fn given_server_or_data_source_should_accept_configuration() {
        for connection_string in [
            "Server=sql;Database=shop;User Id=sa;Password=x",
            "Server=tcp:sql,1433;Database=shop;User Id=sa;Password=x",
            "Data Source=sql,1433;Database=shop;User Id=sa;Password=x",
            // An ignored alias next to a real server key does no harm.
            "Address=other;Server=sql;Database=shop;User Id=sa;Password=x",
            "Server=(local);Database=shop;User Id=sa;Password=x",
            "Server=.;Database=shop;User Id=sa;Password=x",
        ] {
            let config = with_connection_string(connection_string);

            assert!(validate_config(&config).is_ok(), "{connection_string}");
        }
    }

    #[test]
    fn given_connection_string_without_database_should_reject_configuration() {
        for connection_string in [
            "Server=tcp:sql,1433;User Id=sa;Password=x",
            "Server=tcp:sql,1433;Database=;User Id=sa;Password=x",
            "Server=tcp:sql,1433;Database='';User Id=sa;Password=x",
            "Server=tcp:sql,1433;Database={};User Id=sa;Password=x",
            // `Database` wins over the aliases, also when it is empty.
            "Server=tcp:sql,1433;Initial Catalog=shop;Database=;User Id=sa;Password=x",
        ] {
            let config = with_connection_string(connection_string);

            assert!(
                rejected(&config).contains("names no database"),
                "{connection_string}"
            );
        }
    }

    #[test]
    fn given_database_alias_should_accept_configuration() {
        for connection_string in [
            "Server=tcp:sql,1433;Initial Catalog=shop;User Id=sa;Password=x",
            "Server=tcp:sql,1433;DatabaseName=shop;User Id=sa;Password=x",
            // An empty lower-ranked alias does not hide a database.
            "Server=tcp:sql,1433;DatabaseName=;Initial Catalog=shop;User Id=sa;Password=x",
        ] {
            let config = with_connection_string(connection_string);

            assert!(validate_config(&config).is_ok(), "{connection_string}");
        }
    }

    #[test]
    fn given_several_database_keys_should_follow_tiberius_precedence() {
        assert_eq!(
            effective_database("DatabaseName=c;Initial Catalog=b;Database=a").as_deref(),
            Some("a")
        );
        assert_eq!(
            effective_database("DatabaseName=c;Initial Catalog=b").as_deref(),
            Some("b")
        );
        assert_eq!(
            effective_database("Database=a;Database=z").as_deref(),
            Some("z")
        );
    }

    fn with_connection_string(connection_string: &str) -> MssqlSourceConfig {
        MssqlSourceConfig {
            connection_string: SecretString::from(connection_string),
            ..test_config()
        }
    }

    #[test]
    fn given_server_overridden_with_port_should_accept_configuration() {
        let config = with_connection_string(
            r"Server=sql\INSTANCE;Server=tcp:sql,1433;Database=shop;User Id=sa;Password=x",
        );

        assert!(validate_config(&config).is_ok());
    }

    #[test]
    fn given_server_overridden_with_instance_without_port_should_reject_configuration() {
        let config = with_connection_string(
            r"Server=tcp:sql,1433;Server=sql\INSTANCE;Database=shop;User Id=sa;Password=x",
        );

        assert!(rejected(&config).contains("without a port"));
    }

    #[test]
    fn given_quoted_password_holding_server_entry_should_accept_configuration() {
        for password in [r"'x;Server=h\i'", r#""x"";Server=h\i""#, r"{x;Server=h\i}"] {
            let config = with_connection_string(&format!(
                "Server=tcp:sql,1433;Database=shop;User Id=sa;Password={password}"
            ));

            assert!(validate_config(&config).is_ok(), "{password}");
        }
    }

    #[test]
    fn given_server_and_data_source_should_use_server() {
        let with_port = with_connection_string(
            r"Data Source=sql\SALES;Server=sql,1433;Database=shop;User Id=sa;Password=x",
        );
        let without_port = with_connection_string(
            r"Server=sql\SALES;Data Source=sql,1433;Database=shop;User Id=sa;Password=x",
        );

        assert!(validate_config(&with_port).is_ok());
        assert!(rejected(&without_port).contains("without a port"));
    }

    #[test]
    fn given_address_alias_should_be_ignored_like_the_driver() {
        let config = with_connection_string(
            r"Server=tcp:sql,1433;Address=sql\SALES;Database=shop;User Id=sa;Password=x",
        );

        assert!(validate_config(&config).is_ok());
    }

    #[test]
    fn given_checkpoint_above_floor_should_resume_from_checkpoint() {
        assert_eq!(
            next_needed(Some(position(5, 2, 2)), lsn(3)),
            position(5, 2, 2)
        );
    }

    fn table_state(capture_instance: &str, source_object_id: Option<i32>) -> TableState {
        TableState {
            capture_instance: capture_instance.to_string(),
            floor: lsn(3),
            source_object_id,
        }
    }

    #[test]
    fn given_unconfigured_table_with_same_object_id_should_take_its_state() {
        let mut unclaimed = BTreeMap::from([
            (
                "dbo.accounts".to_string(),
                table_state("dbo_users", Some(7)),
            ),
            ("dbo.orders".to_string(), table_state("dbo_orders", Some(8))),
        ]);

        let taken = take_renamed(&mut unclaimed, 7, &["dbo_users"]);

        assert_eq!(
            taken,
            Some((
                "dbo.accounts".to_string(),
                table_state("dbo_users", Some(7))
            ))
        );
        assert_eq!(unclaimed.len(), 1);
    }

    #[test]
    fn given_unconfigured_table_with_same_instance_name_but_other_object_id_should_take_nothing() {
        let mut unclaimed = BTreeMap::from([(
            "dbo.accounts".to_string(),
            table_state("dbo_users", Some(7)),
        )]);

        assert_eq!(take_renamed(&mut unclaimed, 9, &["dbo_users"]), None);
        assert_eq!(unclaimed.len(), 1);
    }

    #[test]
    fn given_unconfigured_table_saved_without_object_id_should_match_on_instance_name() {
        let mut unclaimed = BTreeMap::from([
            ("dbo.accounts".to_string(), table_state("dbo_users", None)),
            ("dbo.orders".to_string(), table_state("dbo_orders", None)),
        ]);

        let taken = take_renamed(&mut unclaimed, 7, &["dbo_users_v2", "dbo_users"]);

        assert_eq!(
            taken,
            Some(("dbo.accounts".to_string(), table_state("dbo_users", None)))
        );
        assert_eq!(take_renamed(&mut unclaimed, 7, &["dbo_users"]), None);
    }

    #[test]
    fn given_two_configured_tables_with_swapped_names_should_swap_their_state() {
        let users = TableState {
            floor: lsn(4),
            ..table_state("dbo_users", Some(7))
        };
        let orders = TableState {
            floor: lsn(6),
            ..table_state("dbo_orders", Some(8))
        };
        let state = state_of(&[("dbo.users", users.clone()), ("dbo.orders", orders.clone())]);

        let tables = reconciled(
            state,
            &[
                ("dbo.orders", 7, "dbo_users"),
                ("dbo.users", 8, "dbo_orders"),
            ],
        );

        assert_eq!(tables.get("dbo.orders"), Some(&users));
        assert_eq!(tables.get("dbo.users"), Some(&orders));
    }

    #[test]
    fn given_three_configured_tables_with_rotated_names_should_follow_each_object_id() {
        let state = state_of(&[
            ("dbo.items", table_state("dbo_items", Some(9))),
            ("dbo.orders", table_state("dbo_orders", Some(8))),
            ("dbo.users", table_state("dbo_users", Some(7))),
        ]);

        let tables = reconciled(
            state,
            &[
                ("dbo.items", 7, "dbo_users"),
                ("dbo.orders", 9, "dbo_items"),
                ("dbo.users", 8, "dbo_orders"),
            ],
        );

        assert_eq!(
            tables.get("dbo.items"),
            Some(&table_state("dbo_users", Some(7)))
        );
        assert_eq!(
            tables.get("dbo.orders"),
            Some(&table_state("dbo_items", Some(9)))
        );
        assert_eq!(
            tables.get("dbo.users"),
            Some(&table_state("dbo_orders", Some(8)))
        );
    }

    // State saved before the object id was kept matches by name only, so this swap is not followed.
    #[test]
    fn given_swapped_names_and_one_entry_saved_without_object_id_should_keep_that_entry_by_name() {
        let state = state_of(&[
            ("dbo.orders", table_state("dbo_orders", Some(8))),
            ("dbo.users", table_state("dbo_users", None)),
        ]);

        let tables = reconciled(
            state,
            &[
                ("dbo.orders", 7, "dbo_users"),
                ("dbo.users", 8, "dbo_orders"),
            ],
        );

        assert_eq!(tables.get("dbo.orders"), None);
        assert_eq!(
            tables.get("dbo.users"),
            Some(&table_state("dbo_users", None))
        );
    }

    #[test]
    fn given_recreated_table_should_drop_its_state() {
        let state = state_of(&[
            ("dbo.orders", table_state("dbo_orders", Some(8))),
            ("dbo.users", table_state("dbo_users", Some(7))),
        ]);

        let tables = reconciled(
            state,
            &[
                ("dbo.orders", 8, "dbo_orders"),
                ("dbo.users", 9, "dbo_users"),
            ],
        );

        assert_eq!(
            tables.get("dbo.orders"),
            Some(&table_state("dbo_orders", Some(8)))
        );
        assert_eq!(tables.get("dbo.users"), None);
    }

    #[test]
    fn given_saved_name_resolving_to_respelled_configured_table_should_report_it_displaced() {
        let mut state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);
        let configured = configured(&["dbo.Orders"]);

        assert!(move_state(
            &mut state.tables,
            "dbo.orders",
            "dbo.Orders",
            &configured
        ));
        let (_, unclaimed) =
            reconciled_with_unclaimed(state, &[("dbo.Orders", 9, "dbo_orders_new")]);

        assert_eq!(displaced(&unclaimed, &configured), [("dbo.Orders", 7)]);
    }

    #[test]
    fn given_saved_names_should_list_only_unconfigured_ones_that_parse_for_resolving() {
        let state = state_of(&[
            ("dbo.orders", table_state("dbo_orders", Some(7))),
            ("dbo.users", table_state("dbo_users", Some(8))),
            ("not a table name", table_state("dbo_other", Some(9))),
        ]);

        assert_eq!(
            unconfigured_names(&state.tables, &configured(&["dbo.users"])),
            [("dbo.orders".to_string(), TableName::new("dbo", "orders"))]
        );
    }

    #[test]
    fn given_saved_name_that_resolves_should_give_the_current_name() {
        let resolved = current_name(Ok(TableName::new("dbo", "Orders")));

        assert!(matches!(resolved, Ok(Some(name)) if name == "dbo.Orders"));
    }

    #[test]
    fn given_saved_name_of_no_table_should_give_no_current_name() {
        let resolved = current_name(Err(MssqlError::TableNotFound {
            table: "dbo.orders".to_string(),
        }));

        assert!(matches!(resolved, Ok(None)));
    }

    #[test]
    fn given_failed_query_for_saved_name_should_fail() {
        let resolved = current_name(Err(MssqlError::Timeout(Duration::from_secs(30))));

        assert!(matches!(resolved, Err(MssqlError::Timeout(_))));
    }

    #[test]
    fn given_renamed_table_configured_before_respelled_new_table_should_take_the_moved_state() {
        let mut state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);
        let configured = configured(&["dbo.Orders", "dbo.orders_old"]);
        assert!(move_state(
            &mut state.tables,
            "dbo.orders",
            "dbo.Orders",
            &configured
        ));

        let (tables, unclaimed) = reconciled_with_unclaimed(
            state,
            &[
                ("dbo.orders_old", 7, "dbo_orders"),
                ("dbo.Orders", 9, "dbo_orders_new"),
            ],
        );

        assert_eq!(
            tables.get("dbo.orders_old"),
            Some(&table_state("dbo_orders", Some(7)))
        );
        assert_eq!(tables.get("dbo.Orders"), None);
        assert_eq!(
            displaced(&unclaimed, &configured),
            Vec::<(&str, i32)>::new()
        );
    }

    #[test]
    fn given_renamed_table_configured_after_respelled_new_table_should_take_the_moved_state() {
        let mut state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);
        let configured = configured(&["dbo.Orders", "dbo.orders_old"]);
        assert!(move_state(
            &mut state.tables,
            "dbo.orders",
            "dbo.Orders",
            &configured
        ));

        let (tables, unclaimed) = reconciled_with_unclaimed(
            state,
            &[
                ("dbo.Orders", 9, "dbo_orders_new"),
                ("dbo.orders_old", 7, "dbo_orders"),
            ],
        );

        assert_eq!(
            tables.get("dbo.orders_old"),
            Some(&table_state("dbo_orders", Some(7)))
        );
        assert_eq!(tables.get("dbo.Orders"), None);
        assert_eq!(
            displaced(&unclaimed, &configured),
            Vec::<(&str, i32)>::new()
        );
    }

    #[test]
    fn given_saved_name_resolving_to_unconfigured_table_should_keep_its_state_in_place() {
        let mut state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);

        assert!(!move_state(
            &mut state.tables,
            "dbo.orders",
            "dbo.Orders",
            &configured(&["dbo.users"])
        ));

        assert!(state.tables.contains_key("dbo.orders"));
    }

    #[test]
    fn given_saved_name_resolving_to_table_with_its_own_state_should_keep_both_entries() {
        let mut state = state_of(&[
            ("dbo.Orders", table_state("dbo_orders_new", Some(9))),
            ("dbo.orders", table_state("dbo_orders", Some(7))),
        ]);

        assert!(!move_state(
            &mut state.tables,
            "dbo.orders",
            "dbo.Orders",
            &configured(&["dbo.Orders"])
        ));

        assert_eq!(
            state.tables.get("dbo.Orders"),
            Some(&table_state("dbo_orders_new", Some(9)))
        );
        assert!(state.tables.contains_key("dbo.orders"));
    }

    #[test]
    fn given_configured_name_on_another_table_should_report_its_saved_object_as_displaced() {
        let state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);

        let (_, unclaimed) =
            reconciled_with_unclaimed(state, &[("dbo.orders", 9, "dbo_orders_new")]);

        assert_eq!(
            displaced(&unclaimed, &configured(&["dbo.orders"])),
            [("dbo.orders", 7)]
        );
    }

    #[test]
    fn given_original_table_configured_under_its_new_name_should_report_nothing_displaced() {
        let state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);

        let (tables, unclaimed) = reconciled_with_unclaimed(
            state,
            &[
                ("dbo.orders", 9, "dbo_orders_new"),
                ("dbo.orders_old", 7, "dbo_orders"),
            ],
        );

        assert_eq!(
            tables.get("dbo.orders_old"),
            Some(&table_state("dbo_orders", Some(7)))
        );
        assert_eq!(
            displaced(&unclaimed, &configured(&["dbo.orders", "dbo.orders_old"])),
            Vec::<(&str, i32)>::new()
        );
    }

    #[test]
    fn given_original_table_configured_before_the_reused_name_should_report_nothing_displaced() {
        let state = state_of(&[("dbo.orders", table_state("dbo_orders", Some(7)))]);

        let (tables, unclaimed) = reconciled_with_unclaimed(
            state,
            &[
                ("dbo.orders_old", 7, "dbo_orders"),
                ("dbo.orders", 9, "dbo_orders_new"),
            ],
        );

        assert_eq!(
            tables.get("dbo.orders_old"),
            Some(&table_state("dbo_orders", Some(7)))
        );
        assert_eq!(
            displaced(&unclaimed, &configured(&["dbo.orders", "dbo.orders_old"])),
            Vec::<(&str, i32)>::new()
        );
    }

    #[test]
    fn given_tracked_table_should_be_configured_only_under_a_configured_name() {
        let tracked = |name: Option<TableName>| TrackedTable {
            capture_instance: "dbo_orders".to_string(),
            name,
        };
        let renamed = Some(TableName::new("dbo", "orders_old"));

        assert!(is_configured(
            &tracked(renamed.clone()),
            &configured(&["dbo.orders", "dbo.orders_old"])
        ));
        assert!(!is_configured(
            &tracked(renamed),
            &configured(&["dbo.orders"])
        ));
        assert!(!is_configured(&tracked(None), &configured(&["dbo.orders"])));
    }

    #[test]
    fn given_uncaptured_table_whose_saved_table_is_not_configured_should_report_it_replaced() {
        let tracked = TrackedTable {
            capture_instance: "dbo_orders".to_string(),
            name: Some(TableName::new("dbo", "orders_old")),
        };

        let error = not_captured_error(
            "dbo.orders".to_string(),
            true,
            Some((7, tracked)),
            &configured(&["dbo.orders"]),
        );

        assert!(matches!(
            error,
            MssqlError::TableReplaced { saved_for: Some(name), source_object_id: 7, .. }
                if name == "dbo.orders_old"
        ));
    }

    #[test]
    fn given_uncaptured_table_whose_saved_table_is_configured_should_report_it_not_captured() {
        let tracked = TrackedTable {
            capture_instance: "dbo_orders".to_string(),
            name: Some(TableName::new("dbo", "orders_old")),
        };

        let error = not_captured_error(
            "dbo.orders".to_string(),
            true,
            Some((7, tracked)),
            &configured(&["dbo.orders", "dbo.orders_old"]),
        );

        assert!(matches!(
            error,
            MssqlError::TableNotCaptured { table, has_saved_state: false } if table == "dbo.orders"
        ));
    }

    #[test]
    fn given_uncaptured_table_whose_saved_table_is_gone_should_say_to_reset() {
        let error = not_captured_error(
            "dbo.orders".to_string(),
            true,
            None,
            &configured(&["dbo.orders"]),
        );

        assert!(matches!(
            error,
            MssqlError::TableNotCaptured {
                has_saved_state: true,
                ..
            }
        ));
    }

    #[test]
    fn given_uncaptured_table_without_a_tracked_saved_table_should_report_it_not_captured() {
        let error = not_captured_error(
            "dbo.orders".to_string(),
            false,
            None,
            &configured(&["dbo.orders"]),
        );

        assert!(matches!(
            error,
            MssqlError::TableNotCaptured {
                has_saved_state: false,
                ..
            }
        ));
    }

    #[test]
    fn given_state_of_table_no_longer_configured_should_report_nothing_displaced() {
        let unclaimed =
            BTreeMap::from([("dbo.users".to_string(), table_state("dbo_users", Some(7)))]);

        assert_eq!(
            displaced(&unclaimed, &configured(&["dbo.orders"])),
            Vec::<(&str, i32)>::new()
        );
    }

    #[test]
    fn given_money_column_now_decimal_should_report_column_changed() {
        let instance = instance_with("money", 8);

        let error = check_columns(&instance, &[balance_column("decimal", 13)]);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { table, column, was, now })
                if table == "dbo.users"
                    && column == "balance"
                    && was == "money"
                    && now.as_deref() == Some("decimal")
        ));
    }

    #[test]
    fn given_decimal_column_now_money_should_report_column_changed() {
        let instance = instance_with("decimal", 9);

        let error = check_columns(&instance, &[balance_column("money", 8)]);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { was, now, .. })
                if was == "decimal" && now.as_deref() == Some("money")
        ));
    }

    #[test]
    fn given_rejected_query_and_changed_column_should_stop() {
        let changed = check_columns(&instance_with("money", 8), &[balance_column("decimal", 13)]);

        let outcome = after_stop_check(rejected_query(), Ok(changed));

        assert!(matches!(
            outcome,
            Ok(Candidate::Stop(MssqlError::ColumnChanged { .. }))
        ));
    }

    #[test]
    fn given_rejected_query_and_unchanged_columns_should_return_the_rejection() {
        let outcome = after_stop_check(rejected_query(), Ok(None));

        assert!(matches!(
            outcome,
            Err(MssqlError::Server { number: 8115, .. })
        ));
    }

    #[test]
    fn given_rejected_query_and_check_that_breaks_connection_should_return_the_check_error() {
        let broken = MssqlError::Connect("reset".to_string());

        let outcome = after_stop_check(rejected_query(), Err(broken));

        assert!(matches!(&outcome, Err(error) if error.breaks_connection()));
    }

    #[test]
    fn given_rejected_query_and_check_rejected_too_should_return_the_first_rejection() {
        let second = MssqlError::Server {
            number: 229,
            message: "permission denied".to_string(),
        };

        let outcome = after_stop_check(rejected_query(), Err(second));

        assert!(matches!(
            outcome,
            Err(MssqlError::Server { number: 8115, .. })
        ));
    }

    #[test]
    fn given_varchar_column_now_max_should_report_column_changed() {
        let instance = instance_with("varchar", 50);

        let error = check_columns(&instance, &[balance_column("varchar", -1)]);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { was, now, .. })
                if was == "varchar" && now.as_deref() == Some("varchar(max)")
        ));
    }

    #[test]
    fn given_varchar_max_column_now_text_should_report_column_changed() {
        let instance = instance_with("varchar", -1);

        let error = check_columns(&instance, &[balance_column("text", 16)]);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { was, now, .. })
                if was == "varchar(max)" && now.as_deref() == Some("text")
        ));
    }

    #[test]
    fn given_column_now_unsupported_type_should_report_unsupported_type() {
        let instance = instance_with("int", 4);

        let error = check_columns(&instance, &[balance_column("sql_variant", 8016)]);

        assert!(matches!(
            error,
            Some(MssqlError::UnsupportedType { table, columns })
                if table == "dbo.users"
                    && columns == [("balance".to_string(), "sql_variant".to_string())]
        ));
    }

    #[test]
    fn given_column_with_new_precision_or_length_should_read_the_same() {
        let decimal = instance_with("decimal", 9);
        let varchar = instance_with("varchar", 20);

        assert!(check_columns(&decimal, &[balance_column("decimal", 13)]).is_none());
        assert!(check_columns(&varchar, &[balance_column("varchar", 50)]).is_none());
    }

    #[test]
    fn given_int_column_now_bigint_should_read_the_same() {
        let instance = instance_with("int", 4);

        assert!(check_columns(&instance, &[balance_column("bigint", 8)]).is_none());
    }

    fn three_columns(balance_type: &str, note_type: &str) -> Vec<CapturedColumn> {
        vec![
            CapturedColumn::new("id".to_string(), 1, "int".to_string(), 4),
            CapturedColumn::new("balance".to_string(), 2, balance_type.to_string(), 8),
            CapturedColumn::new("note".to_string(), 3, note_type.to_string(), 100),
        ]
    }

    fn instance_of(columns: Vec<CapturedColumn>) -> CaptureInstance {
        let discovered = DiscoveredInstance {
            name: "dbo_users".to_string(),
            source_object_id: 7,
            columns,
        };
        CaptureInstance::new(discovered, TableName::new("dbo", "users")).expect("supported")
    }

    #[test]
    fn given_one_compatible_change_among_unchanged_columns_should_read_the_same() {
        let instance = instance_of(three_columns("int", "nvarchar"));

        assert!(check_columns(&instance, &three_columns("bigint", "nvarchar")).is_none());
    }

    #[test]
    fn given_compatible_change_before_an_incompatible_one_should_report_the_incompatible_column() {
        let instance = instance_of(three_columns("int", "money"));

        let error = check_columns(&instance, &three_columns("bigint", "decimal"));

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { column, was, now, .. })
                if column == "note" && was == "money" && now.as_deref() == Some("decimal")
        ));
    }

    #[test]
    fn given_columns_in_another_order_should_be_matched_by_name() {
        let instance = instance_of(three_columns("int", "nvarchar"));
        let mut reordered = three_columns("bigint", "nvarchar");
        reordered.rotate_left(1);

        assert!(check_columns(&instance, &reordered).is_none());
    }

    #[test]
    fn given_column_found_by_name_with_an_incompatible_change_should_report_it() {
        let instance = instance_of(three_columns("int", "money"));
        let mut reordered = three_columns("int", "decimal");
        reordered.rotate_left(1);

        let error = check_columns(&instance, &reordered);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { column, was, now, .. })
                if column == "note" && was == "money" && now.as_deref() == Some("decimal")
        ));
    }

    #[test]
    fn given_column_found_by_name_with_an_unsupported_type_should_report_unsupported_type() {
        let instance = instance_of(three_columns("int", "nvarchar"));
        let mut reordered = three_columns("sql_variant", "nvarchar");
        reordered.rotate_left(1);

        let error = check_columns(&instance, &reordered);

        assert!(matches!(
            error,
            Some(MssqlError::UnsupportedType { columns, .. })
                if columns == [("balance".to_string(), "sql_variant".to_string())]
        ));
    }

    #[test]
    fn given_shifted_list_should_report_the_missing_column() {
        let instance = instance_of(three_columns("int", "nvarchar"));
        let mut shifted = three_columns("int", "nvarchar");
        let _removed: CapturedColumn = shifted.remove(1);

        let error = check_columns(&instance, &shifted);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { column, now: None, .. }) if column == "balance"
        ));
    }

    #[test]
    fn given_shifted_list_with_a_changed_column_behind_the_gap_should_report_the_first_planned_one()
    {
        let instance = instance_of(three_columns("int", "money"));
        let mut shifted = three_columns("int", "decimal");
        let _removed: CapturedColumn = shifted.remove(0);

        let error = check_columns(&instance, &shifted);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { column, now: None, .. }) if column == "id"
        ));
    }

    #[test]
    fn given_column_no_longer_captured_should_report_column_changed() {
        let instance = instance_with("int", 4);
        let other = CapturedColumn::new("name".to_string(), 2, "int".to_string(), 4);

        let error = check_columns(&instance, &[other]);

        assert!(matches!(
            error,
            Some(MssqlError::ColumnChanged { now: None, .. })
        ));
    }

    #[test]
    fn given_instance_without_current_columns_should_leave_it_to_the_minimum_check() {
        let instance = instance_with("money", 8);

        assert!(check_columns(&instance, &[]).is_none());
    }

    #[test]
    fn given_state_with_object_id_should_round_trip() {
        let mut original = saved_state();
        if let Some(entry) = original.tables.get_mut("dbo.users") {
            entry.source_object_id = Some(7);
        }

        let bytes = rmp_serde::to_vec(&original).expect("serialize");
        let decoded: State = rmp_serde::from_slice(&bytes).expect("deserialize");

        assert_eq!(decoded, original);
    }

    #[test]
    fn given_floor_above_checkpoint_should_start_at_floor() {
        assert_eq!(
            next_needed(Some(position(5, 2, 2)), lsn(8)),
            position(8, 0, 0)
        );
        assert_eq!(next_needed(None, lsn(8)), position(8, 0, 0));
    }

    #[test]
    fn given_no_table_state_should_choose_lowest_minimum() {
        let listed = instances(&[("dbo_users_v2", 6), ("dbo_users", 3)]);

        assert_eq!(choose_instance(&listed, None, None), Choice::Use(1));
    }

    #[test]
    fn given_no_table_state_and_equal_minimums_should_choose_oldest() {
        let listed = instances(&[("dbo_users_v2", 3), ("dbo_users", 3)]);

        assert_eq!(choose_instance(&listed, None, None), Choice::Use(1));
    }

    #[test]
    fn given_no_table_state_and_both_covering_checkpoint_should_choose_oldest() {
        let listed = instances(&[("dbo_users_v2", 4), ("dbo_users", 3)]);

        assert_eq!(choose_instance(&listed, Some(lsn(5)), None), Choice::Use(1));
    }

    #[test]
    fn given_no_table_state_and_only_newest_covering_checkpoint_should_choose_newest() {
        let listed = instances(&[("dbo_users_v2", 4), ("dbo_users", 6)]);

        assert_eq!(choose_instance(&listed, Some(lsn(5)), None), Choice::Use(0));
    }

    #[test]
    fn given_no_table_state_and_checkpoint_below_every_minimum_should_choose_lowest_minimum() {
        let listed = instances(&[("dbo_users_v2", 9), ("dbo_users", 7)]);

        assert_eq!(choose_instance(&listed, Some(lsn(5)), None), Choice::Use(1));
        assert_eq!(
            choose_instance(&listed, Some(Lsn::ZERO), None),
            Choice::Use(1)
        );
    }

    #[test]
    fn given_no_table_state_and_checkpoint_below_newer_should_refuse_unreadable_older() {
        let listed = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), None),
            Choice::EarlierUnreadable {
                unreadable: 1,
                chosen: 0
            }
        );
    }

    #[test]
    fn given_no_table_state_and_unreadable_older_instance_starting_earlier_should_refuse_newer() {
        let listed = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];

        assert_eq!(
            choose_instance(&listed, None, None),
            Choice::EarlierUnreadable {
                unreadable: 1,
                chosen: 0
            }
        );
    }

    #[test]
    fn given_no_table_state_and_unreadable_older_instance_cleaned_up_should_choose_newer() {
        let levelled = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 6),
        ];
        let past = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 7),
        ];

        assert_eq!(choose_instance(&levelled, None, None), Choice::Use(0));
        assert_eq!(choose_instance(&past, None, None), Choice::Use(0));
        assert_eq!(
            choose_instance(&levelled, Some(lsn(5)), None),
            Choice::Use(0)
        );
    }

    // The documented state of an instance whose low endpoint SQL Server has not set yet.
    #[test]
    fn given_no_table_state_and_zero_minimum_instance_without_start_should_ignore_it() {
        let listed = instances(&[("dbo_users_v2", 0), ("dbo_users", 3)]);
        assert_eq!(listed[0].lsns.start_lsn, None);

        assert_eq!(choose_instance(&listed, None, None), Choice::Use(1));
    }

    // An older instance cleaned up by hand can have a minimum above the start of a newer one.
    #[test]
    fn given_no_table_state_and_unreadable_newer_instance_starting_earlier_should_refuse_older() {
        let listed = [
            listed_instance("dbo_users_v2", 0, 5),
            listed_instance("dbo_users", 9, 9),
        ];

        assert_eq!(
            choose_instance(&listed, None, None),
            Choice::EarlierUnreadable {
                unreadable: 0,
                chosen: 1
            }
        );
    }

    #[test]
    fn given_unreadable_instances_around_the_chosen_one_should_name_the_one_starting_earlier() {
        let newer_earlier = [
            listed_instance("dbo_users_v3", 0, 2),
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 7),
        ];
        let older_earlier = [
            listed_instance("dbo_users_v3", 0, 8),
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];
        let neither = [
            listed_instance("dbo_users_v3", 0, 8),
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 6),
        ];

        assert_eq!(
            choose_instance(&newer_earlier, None, None),
            Choice::EarlierUnreadable {
                unreadable: 0,
                chosen: 1
            }
        );
        assert_eq!(
            choose_instance(&older_earlier, None, None),
            Choice::EarlierUnreadable {
                unreadable: 2,
                chosen: 1
            }
        );
        assert_eq!(choose_instance(&neither, None, None), Choice::Use(1));
    }

    // A table with state never reaches the check, so it keeps starting next to an unreadable instance.
    #[test]
    fn given_recorded_newer_instance_and_unreadable_older_should_keep_recorded() {
        let listed = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];

        assert_eq!(
            choose_instance(&listed, Some(lsn(6)), Some("dbo_users_v2")),
            Choice::Use(0)
        );
    }

    #[test]
    fn given_recorded_newer_instance_cleaned_up_and_unreadable_older_should_report_gap() {
        let listed = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users_v2")),
            Choice::Gap {
                min_lsn: lsn(6),
                unreadable: Some(1)
            }
        );
    }

    #[test]
    fn given_no_table_state_and_newer_covering_checkpoint_should_ignore_older_zero_minimum() {
        let listed = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];

        assert_eq!(choose_instance(&listed, Some(lsn(6)), None), Choice::Use(0));
    }

    #[test]
    fn given_no_table_state_and_newer_instance_with_zero_minimum_should_choose_older() {
        let listed = [
            listed_instance("dbo_users_v2", 0, 5),
            listed_instance("dbo_users", 3, 3),
        ];

        assert_eq!(choose_instance(&listed, None, None), Choice::Use(1));
    }

    #[test]
    fn given_no_table_state_and_every_minimum_zero_should_have_no_usable_instance() {
        let listed = instances(&[("dbo_users_v2", 0), ("dbo_users", 0)]);

        assert_eq!(choose_instance(&listed, None, None), Choice::NoUsable);
    }

    #[test]
    fn given_gap_and_unreadable_instance_starting_at_next_needed_should_name_it() {
        let listed = [
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 5),
        ];

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users_v2")),
            Choice::Gap {
                min_lsn: lsn(6),
                unreadable: Some(1)
            }
        );
    }

    #[test]
    fn given_gap_and_unreadable_instances_around_next_needed_should_name_the_one_at_or_below() {
        let listed = [
            listed_instance("dbo_users_v3", 0, 8),
            listed_instance("dbo_users_v2", 6, 6),
            listed_instance("dbo_users", 0, 3),
        ];

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users_v2")),
            Choice::Gap {
                min_lsn: lsn(6),
                unreadable: Some(2)
            }
        );
    }

    #[test]
    fn given_gap_and_unreadable_instance_without_a_start_should_not_name_it() {
        let listed = instances(&[("dbo_users_v2", 0), ("dbo_users", 7)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Gap {
                min_lsn: lsn(7),
                unreadable: None
            }
        );
    }

    #[test]
    fn given_recorded_newer_instance_cleaned_up_and_readable_older_covering_should_switch_to_it() {
        let listed = instances(&[("dbo_users_v2", 7), ("dbo_users", 3)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users_v2")),
            Choice::Use(1)
        );
    }

    #[test]
    fn given_gap_and_unreadable_instance_starting_above_next_needed_should_not_name_it() {
        let listed = [
            listed_instance("dbo_users_v2", 0, 6),
            listed_instance("dbo_users", 7, 7),
        ];

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Gap {
                min_lsn: lsn(7),
                unreadable: None
            }
        );
    }

    #[test]
    fn given_gap_at_startup_should_carry_the_unreadable_instance_and_the_startup_advice() {
        let error = startup_gap(
            "dbo.users".to_string(),
            Some(position(5, 2, 2)),
            lsn(7),
            Some("dbo_users_v2".to_string()),
        );

        assert!(matches!(
            error,
            MssqlError::LsnGap { table, next_needed, min_lsn, found: GapFound::AtStartup { unreadable: Some(name) } }
                if table == "dbo.users" && next_needed == lsn(5) && min_lsn == lsn(7) && name == "dbo_users_v2"
        ));
    }

    #[test]
    fn given_recorded_table_below_every_minimum_should_report_gap() {
        let listed = instances(&[("dbo_users_v2", 9), ("dbo_users", 7)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Gap {
                min_lsn: lsn(7),
                unreadable: None
            }
        );
    }

    #[test]
    fn given_recorded_instance_only_should_keep_it() {
        let listed = instances(&[("dbo_users", 3)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(0)
        );
    }

    #[test]
    fn given_newer_instance_at_or_below_next_needed_should_keep_recorded_instance() {
        let listed = instances(&[("dbo_users_v2", 5), ("dbo_users", 3)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(1)
        );
    }

    #[test]
    fn given_recorded_instance_dropped_and_newer_at_or_below_next_needed_should_switch_to_it() {
        let listed = instances(&[("dbo_users_v2", 5)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(0)
        );
    }

    // The newer instance covers the checkpoint, but the recorded one still holds its rows.
    #[test]
    fn given_recorded_instance_listed_with_zero_minimum_should_not_switch() {
        let listed = instances(&[("dbo_users_v2", 5), ("dbo_users", 0)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Unreadable(1)
        );
    }

    #[test]
    fn given_instance_dropped_after_listing_should_leave_it_out() {
        let discovered = ["dbo_users_v2", "dbo_users"]
            .map(|name| DiscoveredInstance {
                name: name.to_string(),
                source_object_id: 7,
                columns: Vec::new(),
            })
            .into();

        let listed_lsns = ListedLsns {
            min_lsn: lsn(5),
            start_lsn: Some(lsn(4)),
        };
        let (kept, listed) = still_listed(discovered, vec![Some(listed_lsns), None]);

        assert_eq!(kept.len(), 1);
        assert_eq!(listed, [listed_instance("dbo_users_v2", 5, 4)]);
        // With the dropped instance left out, the recorded name is not listed, so this switches.
        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(0)
        );
    }

    #[test]
    fn given_only_recorded_instance_with_zero_minimum_should_be_unreadable() {
        let listed = instances(&[("dbo_users", 0)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Unreadable(0)
        );
    }

    #[test]
    fn given_recorded_instance_cleaned_up_and_newer_at_or_below_next_needed_should_switch_to_it() {
        let listed = instances(&[("dbo_users_v2", 5), ("dbo_users", 7)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(0)
        );
    }

    #[test]
    fn given_newer_instance_above_next_needed_should_keep_recorded_instance() {
        let listed = instances(&[("dbo_users_v2", 9), ("dbo_users", 3)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(1)
        );
    }

    #[test]
    fn given_recorded_minimum_above_next_needed_should_report_gap() {
        let listed = instances(&[("dbo_users", 7)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Gap {
                min_lsn: lsn(7),
                unreadable: None
            }
        );
    }

    #[test]
    fn given_recorded_instance_gone_and_newer_above_should_have_no_usable_instance() {
        let listed = instances(&[("dbo_users_v2", 9)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::NoUsable
        );
    }

    #[test]
    fn given_zero_minimum_should_skip_instance() {
        let listed = instances(&[("dbo_users_v2", 0), ("dbo_users", 3)]);

        assert_eq!(
            choose_instance(&listed, Some(lsn(5)), Some("dbo_users")),
            Choice::Use(1)
        );
    }

    #[test]
    fn given_minimum_right_after_completed_transaction_should_have_no_gap() {
        let completed = Position::end_of(lsn(5));

        assert!(check_minimum(&users_instance(), completed, lsn(6)).is_none());
    }

    #[test]
    fn given_minimum_past_the_lsn_after_completed_transaction_should_report_gap() {
        let completed = Position::end_of(lsn(5));

        let error = check_minimum(&users_instance(), completed, lsn(7));

        assert!(matches!(
            error,
            Some(MssqlError::LsnGap { next_needed, min_lsn, .. })
                if next_needed == lsn(6) && min_lsn == lsn(7)
        ));
    }

    #[test]
    fn given_minimum_right_after_partly_read_transaction_should_report_gap() {
        let error = check_minimum(&users_instance(), position(5, 2, 2), lsn(6));

        assert!(matches!(
            error,
            Some(MssqlError::LsnGap { next_needed, found: GapFound::WhileRunning, .. })
                if next_needed == lsn(5)
        ));
    }

    #[test]
    fn given_recorded_minimum_right_after_completed_transaction_should_keep_the_instance() {
        let listed = instances(&[("dbo_users", 6)]);

        assert_eq!(
            choose_instance_after(&listed, Some(Position::end_of(lsn(5))), Some("dbo_users")),
            Choice::Use(0)
        );
    }

    #[test]
    fn given_gap_after_completed_transaction_should_name_unreadable_instance_at_the_next_lsn() {
        let listed = [
            listed_instance("dbo_users_v2", 7, 7),
            listed_instance("dbo_users", 0, 6),
        ];

        assert_eq!(
            choose_instance_after(
                &listed,
                Some(Position::end_of(lsn(5))),
                Some("dbo_users_v2")
            ),
            Choice::Gap {
                min_lsn: lsn(7),
                unreadable: Some(1)
            }
        );
    }

    #[test]
    fn given_first_read_minimum_should_count_as_past_only_beyond_the_first_needed_lsn() {
        let completed = Position::end_of(lsn(5));

        assert!(!starts_past(completed, lsn(6)));
        assert!(starts_past(completed, lsn(7)));
        assert!(starts_past(position(5, 2, 2), lsn(6)));
        assert!(!starts_past(position(5, 2, 2), lsn(5)));
        assert!(!starts_past(Position::start_of(Lsn::ZERO), lsn(6)));
    }

    #[test]
    fn given_recorded_minimum_past_the_lsn_after_completed_transaction_should_report_gap() {
        let listed = instances(&[("dbo_users", 7)]);

        assert_eq!(
            choose_instance_after(&listed, Some(Position::end_of(lsn(5))), Some("dbo_users")),
            Choice::Gap {
                min_lsn: lsn(7),
                unreadable: None
            }
        );
    }

    #[test]
    fn given_recorded_minimum_right_after_partly_read_transaction_should_report_gap() {
        let listed = instances(&[("dbo_users", 6)]);

        assert_eq!(
            choose_instance_after(&listed, Some(position(5, 2, 2)), Some("dbo_users")),
            Choice::Gap {
                min_lsn: lsn(6),
                unreadable: None
            }
        );
    }

    #[test]
    fn given_startup_gap_after_completed_transaction_should_name_the_next_lsn() {
        let error = startup_gap(
            "dbo.users".to_string(),
            Some(Position::end_of(lsn(5))),
            lsn(8),
            None,
        );

        assert!(matches!(
            error,
            MssqlError::LsnGap { next_needed, .. } if next_needed == lsn(6)
        ));
    }

    #[test]
    fn given_new_table_with_floor_at_minimum_should_have_no_gap() {
        assert!(check_minimum(&users_instance(), position(3, 0, 0), lsn(3)).is_none());
    }

    #[test]
    fn given_idle_watermark_above_minimum_should_have_no_gap() {
        let watermark = Position::end_of(lsn(9));

        assert!(check_minimum(&users_instance(), watermark, lsn(4)).is_none());
    }

    #[test]
    fn given_zero_minimum_should_report_missing_instance() {
        let error = check_minimum(&users_instance(), position(5, 2, 2), Lsn::ZERO);

        assert!(matches!(
            error,
            Some(MssqlError::InstanceMissing {
                source_object_id: 7,
                ..
            })
        ));
    }

    #[test]
    fn given_different_recovery_fork_should_report_database_changed() {
        let error = check_identity(&saved_state(), &identity(2));

        assert!(matches!(
            error,
            Err(MssqlError::DatabaseChanged {
                cause: DatabaseChange::Identity { saved_name, saved_fork, name, fork }
            }) if saved_name == "shop"
                && saved_fork == Uuid::from_u128(1)
                && name == "shop"
                && fork == Uuid::from_u128(2)
        ));
    }

    #[test]
    fn given_checkpoint_above_max_lsn_should_report_database_changed() {
        let error = check_checkpoint(saved_state().checkpoint, lsn(4));

        assert!(matches!(
            error,
            Err(MssqlError::DatabaseChanged {
                cause: DatabaseChange::CheckpointAboveMaximum { checkpoint, max_lsn }
            }) if checkpoint == lsn(5) && max_lsn == lsn(4)
        ));
    }

    #[test]
    fn given_renamed_database_with_same_fork_should_report_database_changed() {
        let renamed = DatabaseIdentity {
            name: "shop_archive".to_string(),
            recovery_fork_guid: Uuid::from_u128(1),
        };

        let error = check_identity(&saved_state(), &renamed);

        assert!(matches!(
            error,
            Err(MssqlError::DatabaseChanged {
                cause: DatabaseChange::Identity { saved_name, saved_fork, name, fork }
            }) if saved_name == "shop" && name == "shop_archive" && saved_fork == fork
        ));
    }

    // No client is connected, so a poll that tried to read changes would fail to connect.
    #[test]
    fn given_open_changes_pending_should_stage_state_without_reading_changes() {
        let config = MssqlSourceConfig {
            poll_interval: Some("1ms".to_string()),
            query_timeout: Some("100ms".to_string()),
            ..test_config()
        };
        let mut source = MssqlSource::new(1, config, None);
        source.validated = Some(validate_config(&source.config).expect("valid"));
        *source.state.blocking_lock() = saved_state();
        source.open_changes_pending.store(true, Ordering::SeqCst);

        let batch = block_on(source.poll()).expect("state only batch");

        assert!(batch.messages.is_empty());
        assert!(batch.state.is_some());
        assert!(matches!(
            *source.candidate.blocking_lock(),
            Some(Candidate::Batch {
                state: Some(_),
                messages: 0,
                behind: true,
                ..
            })
        ));

        block_on(source.on_batch_result(SourceBatchResult::Ack)).expect("ack");

        assert!(!source.open_changes_pending.load(Ordering::SeqCst));
        assert!(source.skip_next_sleep.load(Ordering::SeqCst));
    }

    #[test]
    fn given_nack_of_open_changes_should_stage_them_again_without_reading_changes() {
        let config = MssqlSourceConfig {
            poll_interval: Some("1ms".to_string()),
            query_timeout: Some("100ms".to_string()),
            ..test_config()
        };
        let mut source = MssqlSource::new(1, config, None);
        source.validated = Some(validate_config(&source.config).expect("valid"));
        *source.state.blocking_lock() = saved_state();
        source.open_changes_pending.store(true, Ordering::SeqCst);
        let _first = block_on(source.poll()).expect("state only batch");

        block_on(source.on_batch_result(SourceBatchResult::Nack)).expect("nack");
        let batch = block_on(source.poll()).expect("state only batch");

        assert!(batch.messages.is_empty());
        assert!(batch.state.is_some());
        assert!(source.open_changes_pending.load(Ordering::SeqCst));
    }

    #[test]
    fn given_no_open_changes_pending_should_stage_nothing() {
        let source = MssqlSource::new(1, test_config(), None);
        *source.state.blocking_lock() = saved_state();

        let batch = block_on(source.state_only_batch()).expect("empty batch");

        assert!(batch.state.is_none());
        assert!(matches!(
            *source.candidate.blocking_lock(),
            Some(Candidate::Batch {
                state: None,
                behind: false,
                ..
            })
        ));
    }

    #[test]
    fn given_checkpoint_without_database_identity_should_report_database_changed() {
        let state = State {
            database: None,
            tables: BTreeMap::new(),
            ..saved_state()
        };

        let error = check_identity(&state, &identity(1));

        assert!(matches!(
            error,
            Err(MssqlError::DatabaseChanged {
                cause: DatabaseChange::NoSavedIdentity
            })
        ));
    }

    #[test]
    fn given_tables_without_database_identity_should_report_database_changed() {
        let state = State {
            database: None,
            checkpoint: None,
            ..saved_state()
        };

        let error = check_identity(&state, &identity(1));

        assert!(matches!(
            error,
            Err(MssqlError::DatabaseChanged {
                cause: DatabaseChange::NoSavedIdentity
            })
        ));
    }

    #[test]
    fn given_matching_identity_should_pass() {
        assert!(check_identity(&saved_state(), &identity(1)).is_ok());
        assert!(check_identity(&State::default(), &identity(1)).is_ok());
    }

    #[test]
    fn given_checkpoint_at_or_below_max_lsn_should_pass() {
        assert!(check_checkpoint(saved_state().checkpoint, lsn(5)).is_ok());
        assert!(check_checkpoint(saved_state().checkpoint, lsn(9)).is_ok());
        assert!(check_checkpoint(None, lsn(9)).is_ok());
    }

    #[test]
    fn given_batch_policy_should_have_no_nack_limit() {
        let source = MssqlSource::new(1, test_config(), None);

        assert_eq!(source.batch_policy().max_consecutive_nacks(), None);
    }

    #[test]
    fn given_unchanged_checkpoint_should_stage_nothing() {
        let source = MssqlSource::new(1, test_config(), None);
        let state = saved_state();

        let candidate =
            source.batch_candidate(state.checkpoint, state, 0, false, BatchSize::default());

        assert!(matches!(candidate, Candidate::Batch { state: None, .. }));
    }

    #[test]
    fn given_open_changes_pending_should_stage_unchanged_state() {
        let source = MssqlSource::new(1, test_config(), None);
        source.open_changes_pending.store(true, Ordering::SeqCst);
        let state = saved_state();

        let candidate =
            source.batch_candidate(state.checkpoint, state, 0, false, BatchSize::default());

        assert!(
            matches!(candidate, Candidate::Batch { state: Some(staged), .. } if staged == saved_state())
        );
    }

    #[test]
    fn given_moved_checkpoint_should_stage_new_checkpoint() {
        let source = MssqlSource::new(1, test_config(), None);
        let moved = Some(position(9, 1, 1));
        let mut expected = saved_state();
        assert_ne!(expected.checkpoint, moved);
        expected.checkpoint = moved;

        let candidate = source.batch_candidate(moved, saved_state(), 3, true, BatchSize::default());

        assert!(matches!(
            candidate,
            Candidate::Batch { state: Some(staged), messages: 3, behind: true, .. } if staged == expected
        ));
    }

    #[test]
    fn given_payload_at_iggy_limit_should_be_accepted() {
        let table = TableName::new("dbo", "orders");

        assert!(check_payload_size(&table, position(5, 1, 1), MAX_PAYLOAD_SIZE as usize).is_ok());
    }

    #[test]
    fn given_payload_one_byte_over_iggy_limit_should_hold_progress() {
        let table = TableName::new("dbo", "orders");

        let error = check_payload_size(&table, position(5, 1, 1), MAX_PAYLOAD_SIZE as usize + 1)
            .expect_err("over the limit");

        assert!(matches!(error, MssqlError::PayloadTooLarge { .. }));
        assert_eq!(error.stuck_position(), Some(position(5, 1, 1)));
    }

    #[test]
    fn given_batch_cut_by_byte_budget_should_stage_cut_position_and_stay_behind() {
        let staged = next_checkpoint(
            Some(position(5, 2, 2)),
            Some(position(7, 1, 1)),
            false,
            Some(position(4, 1, 1)),
            lsn(9),
        );

        assert_eq!(staged, (Some(position(5, 2, 2)), true));
    }

    #[test]
    fn given_keys_left_behind_should_stage_last_position_of_batch() {
        let staged = next_checkpoint(None, Some(position(7, 1, 1)), true, None, lsn(9));

        assert_eq!(staged, (Some(position(7, 1, 1)), true));
    }

    #[test]
    fn given_committed_checkpoint_should_describe_it_as_saved() {
        assert_eq!(
            describe_saved_checkpoint(false, Some(position(5, 1, 1))),
            position(5, 1, 1).to_string()
        );
        assert_eq!(describe_saved_checkpoint(false, None), "none");
    }

    #[test]
    fn given_open_changes_pending_should_not_describe_the_checkpoint_as_saved() {
        assert_eq!(
            describe_saved_checkpoint(true, Some(position(5, 1, 1))),
            "not saved yet"
        );
    }

    fn change_row(position: Position, operation: u8) -> encode::ChangeRow {
        encode::ChangeRow {
            position,
            operation,
            update_mask: vec![0x01],
            commit_time: None,
            values: vec![serde_json::json!(1)],
            instance: 0,
        }
    }

    /// An insert, an update and an insert, as events of `dbo.users`.
    fn insert_update_insert(instances: &[CaptureInstance]) -> Vec<EncodedEvent<'_>> {
        let rows = vec![
            change_row(position(5, 1, 1), encode::OPERATION_INSERT),
            change_row(position(5, 2, 2), encode::OPERATION_UPDATE_BEFORE),
            change_row(position(5, 2, 2), encode::OPERATION_UPDATE_AFTER),
            change_row(position(5, 3, 3), encode::OPERATION_INSERT),
        ];
        to_events(rows, instances, "shop", Uuid::nil()).expect("events")
    }

    #[test]
    fn given_events_within_budget_should_count_every_row_behind_them() {
        let instances = [users_instance()];

        let placed = place_events(insert_update_insert(&instances), usize::MAX).expect("placed");

        assert_eq!(placed.messages.len(), 3);
        // The update is one message from two change rows.
        assert_eq!(placed.rows_sent, 4);
        assert_eq!(placed.cut_at, None);
    }

    #[test]
    fn given_batch_cut_by_the_budget_should_count_only_the_rows_it_sends() {
        let instances = [users_instance()];
        let all = place_events(insert_update_insert(&instances), usize::MAX).expect("placed");

        let placed =
            place_events(insert_update_insert(&instances), all.bytes_sent - 1).expect("placed");

        assert_eq!(placed.messages.len(), 2);
        assert_eq!(placed.rows_sent, 3);
        assert_eq!(placed.cut_at, Some(position(5, 2, 2)));
        assert!(placed.bytes_sent < all.bytes_sent);
    }

    #[test]
    fn given_ack_of_batch_that_sent_nothing_should_keep_the_estimate() {
        let source = MssqlSource::new(1, test_config(), None);
        source.bytes_per_row.store(251, Ordering::Relaxed);
        source.acked_row_limit.store(16, Ordering::Relaxed);
        *source.candidate.blocking_lock() = Some(Candidate::Batch {
            state: None,
            messages: 0,
            behind: false,
            size: BatchSize::default(),
        });

        block_on(source.on_batch_result(SourceBatchResult::Ack)).expect("ack");

        assert_eq!(source.bytes_per_row.load(Ordering::Relaxed), 251);
        assert_eq!(source.acked_row_limit.load(Ordering::Relaxed), 16);
    }

    // Through the source itself: the read size of the acknowledged batch, not the rows it read,
    // is what the next read grows from.
    #[test]
    fn given_acked_batch_of_narrow_rows_should_let_the_source_read_twice_its_read_size() {
        let source = MssqlSource::new(1, test_config(), None);
        let validated = validate_config(&test_config()).expect("valid configuration");
        assert_eq!(source.row_limit(&validated), DEFAULT_BATCH_SIZE);
        stage_batch(&source, true);

        block_on(source.on_batch_result(SourceBatchResult::Ack)).expect("ack");

        assert_eq!(source.row_limit(&validated), 32);
    }

    #[test]
    fn given_no_estimate_should_read_a_full_batch() {
        assert_eq!(row_limit(1000, 32 * 1024 * 1024, 0), 1000);
    }

    #[test]
    fn given_rows_smaller_than_the_budget_share_should_read_a_full_batch() {
        assert_eq!(row_limit(1000, 1_000_000, 100), 1000);
    }

    #[test]
    fn given_large_rows_should_read_only_as_many_as_the_budget_holds() {
        assert_eq!(row_limit(1000, 1_000_000, 100_000), 10);
        assert_eq!(row_limit(1000, 1_000_000, 300_001), 3);
    }

    #[test]
    fn given_row_above_the_budget_should_still_read_one() {
        assert_eq!(row_limit(1000, 1, 500), 1);
        assert_eq!(row_limit(1000, 1_000_000, u64::MAX), 1);
    }

    #[test]
    fn given_no_acked_read_should_take_the_rows_that_fit() {
        assert_eq!(grown_from(0, 64), 64);
    }

    #[test]
    fn given_acked_read_should_let_the_next_one_at_most_double() {
        assert_eq!(grown_from(1, 64), 2);
        assert_eq!(grown_from(16, 64), 32);
        assert_eq!(grown_from(64, 64), 64);
        assert_eq!(grown_from(usize::MAX, 64), 64);
    }

    #[test]
    fn given_fewer_fitting_rows_should_shrink_in_one_step() {
        assert_eq!(grown_from(64, 1), 1);
    }

    /// Reads and deliveries of a backlog that alternates narrow and wide rows, each one position.
    /// A batch holds its first row and every further one that still fits `max_batch_bytes`.
    fn alternating_backlog(
        polls: usize,
        limit_of: impl Fn(usize, usize) -> usize,
    ) -> (usize, usize) {
        const BATCH_SIZE: usize = 64;
        const MAX_BATCH_BYTES: usize = 32 * 1024;
        const SIZES: [usize; 2] = [512, 32_512];
        let (mut next_row, mut rows_read, mut rows_sent) = (0, 0, 0);
        let (mut acked_row_limit, mut bytes_per_row) = (0, 0);
        for _ in 0..polls {
            let fitting = row_limit(BATCH_SIZE, MAX_BATCH_BYTES, bytes_per_row);
            let limit = limit_of(acked_row_limit, fitting);
            rows_read += limit;
            let (mut sent, mut bytes) = (0, 0);
            while sent < limit {
                let size = SIZES[(next_row + sent) % SIZES.len()];
                if sent > 0 && bytes + size > MAX_BATCH_BYTES {
                    break;
                }
                bytes += size;
                sent += 1;
            }
            next_row += sent;
            rows_sent += sent;
            bytes_per_row = (bytes as u64).div_ceil(sent as u64);
            acked_row_limit = limit;
        }
        (rows_read, rows_sent)
    }

    #[test]
    fn given_alternating_narrow_and_wide_rows_should_not_read_a_full_batch_for_each_wide_one() {
        const POLLS: usize = 100;

        let (rows_read, rows_sent) = alternating_backlog(POLLS, grown_from);

        assert_eq!(rows_sent, POLLS, "each poll delivers one row");
        // The first two polls read a full batch each. After that the reads go 1, 2, 1, 2.
        assert!(
            rows_read <= 2 * 64 + POLLS * 3 / 2,
            "{rows_read} rows read for {rows_sent} sent"
        );
        // Sized by the bytes alone, every second poll reads a full batch for one delivery.
        let (unbounded_read, _) = alternating_backlog(POLLS, |_, fitting| fitting);
        assert!(unbounded_read >= POLLS / 2 * 65, "{unbounded_read}");
    }

    #[test]
    fn given_sent_rows_should_round_bytes_per_row_up() {
        let size = BatchSize {
            row_limit: 10,
            rows_read: 10,
            rows_sent: 4,
            bytes_sent: 1001,
        };

        assert_eq!(size.bytes_per_row(), 251);
        assert_eq!(BatchSize::default().bytes_per_row(), 0);
    }

    #[test]
    fn given_every_change_sent_should_stage_idle_watermark() {
        let staged = next_checkpoint(None, Some(position(7, 1, 1)), false, None, lsn(9));

        assert_eq!(staged, (Some(Position::end_of(lsn(9))), false));
    }

    #[test]
    fn given_behind_without_a_position_should_keep_current_checkpoint() {
        let staged = next_checkpoint(None, None, true, Some(position(4, 1, 1)), lsn(9));

        assert_eq!(staged, (Some(position(4, 1, 1)), true));
    }

    fn sizes<'a>(table: &'a TableName, payloads: &[usize]) -> Vec<ChangeSize<'a>> {
        payloads
            .iter()
            .map(|&payload_bytes| ChangeSize {
                table,
                payload_bytes,
                header_bytes: 0,
            })
            .collect()
    }

    /// Places one position and gives `None` for an error.
    fn placed(
        budget: &mut ByteBudget,
        position: Position,
        table: &TableName,
        payloads: &[usize],
    ) -> Option<bool> {
        budget.place(position, &sizes(table, payloads)).ok()
    }

    #[test]
    fn given_changes_within_budget_should_admit_all() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(2 * (100 + MESSAGE_OVERHEAD_BYTES));

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100]),
            Some(true)
        );
        assert_eq!(budget.last, Some(position(5, 2, 2)));
    }

    #[test]
    fn given_change_that_crosses_budget_should_cut_before_it() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(2 * (100 + MESSAGE_OVERHEAD_BYTES));

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 3, 3), &table, &[1]),
            Some(false)
        );
        assert_eq!(budget.last, Some(position(5, 2, 2)));
    }

    #[test]
    fn given_message_overhead_should_count_it_against_budget() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(200 + MESSAGE_OVERHEAD_BYTES);

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100]),
            Some(false)
        );
    }

    #[test]
    fn given_header_bytes_should_count_them_against_budget() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(2 * (100 + MESSAGE_OVERHEAD_BYTES));
        let with_header = [ChangeSize {
            table: &table,
            payload_bytes: 100,
            header_bytes: 1,
        }];

        assert_eq!(
            budget.place(position(5, 1, 1), &with_header).ok(),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100]),
            Some(false)
        );
    }

    #[test]
    fn given_oversized_change_behind_others_should_end_the_batch_before_it() {
        let table = TableName::new("dbo", "orders");
        let oversized = MAX_PAYLOAD_SIZE as usize + 1;
        // A budget above the payload limit, so only the size check can stop the change.
        let mut budget = ByteBudget::new(4 * oversized);

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[oversized]),
            Some(false)
        );
        assert_eq!(budget.last, Some(position(5, 1, 1)));
    }

    // The small change shares the oversized one's position, so it cannot be sent ahead of it.
    #[test]
    fn given_oversized_change_sharing_the_first_position_should_be_an_error() {
        let table = TableName::new("dbo", "orders");
        let oversized = MAX_PAYLOAD_SIZE as usize + 1;
        let mut budget = ByteBudget::new(4 * oversized);

        let result = budget.place(position(5, 1, 1), &sizes(&table, &[100, oversized]));

        assert!(matches!(result, Err(MssqlError::PayloadTooLarge { .. })));
        assert_eq!(budget.last, None);
    }

    #[test]
    fn given_oversized_change_first_in_batch_should_be_an_error() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(usize::MAX);

        let result = budget.place(
            position(5, 1, 1),
            &sizes(&table, &[MAX_PAYLOAD_SIZE as usize + 1]),
        );

        assert!(matches!(result, Err(MssqlError::PayloadTooLarge { .. })));
    }

    #[test]
    fn given_first_change_above_budget_should_admit_it_alone() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(10);

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[1000]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[1]),
            Some(false)
        );
    }

    // Moving the size check behind the budget check, or checking only the first change, would
    // send the oversized change.
    #[test]
    fn given_later_position_with_an_oversized_second_change_should_admit_neither() {
        let table = TableName::new("dbo", "orders");
        let oversized = MAX_PAYLOAD_SIZE as usize + 1;
        let mut budget = ByteBudget::new(4 * oversized);

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100, oversized]),
            Some(false)
        );
        assert_eq!(budget.last, Some(position(5, 1, 1)));
        assert_eq!(budget.used, 100 + MESSAGE_OVERHEAD_BYTES);
    }

    // A checkpoint between two changes at one position would skip the second, so they are sent
    // together even when they alone are over the budget.
    #[test]
    fn given_first_position_with_two_changes_above_budget_should_admit_both() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(100 + MESSAGE_OVERHEAD_BYTES);

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100, 100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[1]),
            Some(false)
        );
        assert_eq!(budget.last, Some(position(5, 1, 1)));
    }

    // The delete alone would fit behind the first change. With the insert at its position it does
    // not, so both wait, and the batch stays under the budget.
    #[test]
    fn given_later_position_whose_changes_together_cross_the_budget_should_admit_neither() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(2 * (100 + MESSAGE_OVERHEAD_BYTES));

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100, 100]),
            Some(false)
        );
        assert_eq!(budget.last, Some(position(5, 1, 1)));
        assert_eq!(budget.used, 100 + MESSAGE_OVERHEAD_BYTES);
    }

    #[test]
    fn given_later_position_whose_changes_together_fit_should_admit_both() {
        let table = TableName::new("dbo", "orders");
        let mut budget = ByteBudget::new(3 * (100 + MESSAGE_OVERHEAD_BYTES));

        assert_eq!(
            placed(&mut budget, position(5, 1, 1), &table, &[100]),
            Some(true)
        );
        assert_eq!(
            placed(&mut budget, position(5, 2, 2), &table, &[100, 100]),
            Some(true)
        );
        assert_eq!(budget.used, 3 * (100 + MESSAGE_OVERHEAD_BYTES));
    }

    fn insert_row(commit_time: Option<&str>) -> encode::ChangeRow {
        encode::ChangeRow {
            position: position(5, 1, 1),
            operation: encode::OPERATION_INSERT,
            update_mask: Vec::new(),
            commit_time: commit_time
                .map(|time| chrono::DateTime::parse_from_rfc3339(time).expect("time")),
            values: vec![serde_json::json!(1)],
            instance: 0,
        }
    }

    #[test]
    fn given_commit_time_should_send_it_in_a_header() {
        let instances = [users_instance()];
        let rows = vec![insert_row(Some("2026-10-20T22:42:52.530+00:00"))];
        let events = to_events(rows, &instances, "shop", FORK).expect("events");

        let message = produced_message(&events[0]).expect("message");

        let key = HeaderKey::try_from(HEADER_COMMIT_TIME).expect("key");
        let headers = message.headers.expect("headers");
        let header = headers.get(&key).expect("commit time header");
        let payload: serde_json::Value = serde_json::from_slice(&message.payload).expect("json");
        assert_eq!(header.as_str().ok(), payload["commit_time"].as_str());
        assert_eq!(header.as_str().ok(), Some("2026-10-20T22:42:52.530+00:00"));
        assert_eq!(header_bytes(&events[0]), 56);
    }

    #[test]
    fn given_no_commit_time_should_send_no_header() {
        let instances = [users_instance()];
        let events = to_events(vec![insert_row(None)], &instances, "shop", FORK).expect("events");

        let message = produced_message(&events[0]).expect("message");

        assert!(message.headers.is_none());
        assert_eq!(header_bytes(&events[0]), 0);
    }

    #[test]
    fn given_latest_with_changes_should_start_after_the_newest_lsn() {
        assert_eq!(latest_checkpoint(Some(lsn(9))), Position::end_of(lsn(9)));
    }

    // Leaving the checkpoint empty would apply `latest` again on the next start and skip changes.
    #[test]
    fn given_latest_with_no_changes_should_save_a_checkpoint_below_every_floor() {
        let checkpoint = latest_checkpoint(None);

        assert_eq!(next_needed(Some(checkpoint), lsn(3)), position(3, 0, 0));
    }

    #[test]
    fn given_undecodable_change_should_report_lower_bound_without_age() {
        let error = MssqlError::Undecodable {
            table: "dbo.users".to_string(),
            after: position(5, 1, 1),
            message: "bad value".to_string(),
        };

        let location = stuck_location(&error, position(5, 1, 1), Some(30));

        assert_eq!(
            location,
            format!("on a change at or after start_lsn {}", lsn(5))
        );
    }

    #[test]
    fn given_change_at_known_position_should_report_it_with_its_age() {
        let error = MssqlError::PayloadTooLarge {
            table: "dbo.users".to_string(),
            position: position(5, 1, 1),
            bytes: 2,
            limit: 1,
        };

        assert_eq!(
            stuck_location(&error, position(5, 1, 1), Some(30)),
            format!("at start_lsn {} (committed 30s ago)", lsn(5))
        );
        assert_eq!(
            stuck_location(&error, position(5, 1, 1), None),
            format!("at start_lsn {}", lsn(5))
        );
    }

    // The age query can time out before the change is reported. `poll()` then sees the timeout,
    // which has no stuck position, so the wait has to be set by the report itself. This covers
    // only that half: the path through `log_stuck` and `poll()` needs a live connection.
    #[tokio::test(start_paused = true)]
    async fn given_reported_stuck_change_should_start_the_wait_before_it_is_read_again() {
        let source = MssqlSource::new(1, test_config(), None);
        let stuck_at = position(5, 2, 2);
        let error = MssqlError::PayloadTooLarge {
            table: "dbo.users".to_string(),
            position: stuck_at,
            bytes: 65_000_000,
            limit: MAX_PAYLOAD_SIZE,
        };
        assert!(stuck_retry_due(
            source.stuck.lock().await.retry_at,
            Instant::now()
        ));

        source.report_stuck(stuck_at, None, None, &error).await;

        let retry_at = source.stuck.lock().await.retry_at;
        assert_eq!(retry_at, Some(Instant::now() + STUCK_LOG_INTERVAL));
        assert!(!stuck_retry_due(retry_at, Instant::now()));
        tokio::time::advance(STUCK_LOG_INTERVAL).await;
        assert!(stuck_retry_due(retry_at, Instant::now()));
    }

    #[test]
    fn given_needed_positions_of_several_tables_should_resume_at_the_lowest_lsn() {
        let needed = [
            position(7, 2, 2),
            Position::end_of(lsn(4)),
            position(9, 1, 1),
        ];

        assert_eq!(resume_lsn(&needed), Some(lsn(4)));
    }

    #[test]
    fn given_no_tables_should_have_no_resume_point() {
        assert_eq!(resume_lsn(&[]), None);
    }

    #[test]
    fn given_nothing_read_yet_should_have_no_resume_point() {
        assert_eq!(resume_lsn(&[Position::start_of(Lsn::ZERO)]), None);
    }

    #[test]
    fn given_resume_point_with_an_age_should_count_retention_from_it() {
        let resume = ResumePoint {
            start_lsn: lsn(4),
            age_seconds: Some(7200),
        };

        assert_eq!(
            retention_warning(Some(resume)),
            format!(
                "The source stops with a gap once CDC retention passes start_lsn {}, where reading resumes (committed 7200s ago)",
                lsn(4)
            )
        );
    }

    #[test]
    fn given_resume_point_without_an_age_should_still_name_it() {
        let resume = ResumePoint {
            start_lsn: lsn(4),
            age_seconds: None,
        };

        assert_eq!(
            retention_warning(Some(resume)),
            format!(
                "The source stops with a gap once CDC retention passes start_lsn {}, where reading resumes",
                lsn(4)
            )
        );
    }

    #[test]
    fn given_no_resume_point_should_point_at_the_saved_checkpoint() {
        assert_eq!(
            retention_warning(None),
            "The source stops with a gap once CDC retention passes the saved checkpoint"
        );
    }

    #[test]
    fn given_stuck_change_should_wait_before_reading_it_again() {
        let now = Instant::now();

        assert!(stuck_retry_due(None, now));
        assert!(!stuck_retry_due(Some(now + Duration::from_secs(30)), now));
        assert!(stuck_retry_due(Some(now), now));
    }

    #[test]
    fn given_new_stuck_position_should_log_at_error() {
        let now = Instant::now();

        assert!(should_log_stuck(None, position(5, 1, 1), now));
        assert!(should_log_stuck(
            Some((position(4, 1, 1), now)),
            position(5, 1, 1),
            now
        ));
    }

    #[test]
    fn given_same_stuck_position_should_log_at_error_once_a_minute() {
        let now = Instant::now();
        let logged = Some((position(5, 1, 1), now));

        assert!(!should_log_stuck(
            logged,
            position(5, 1, 1),
            now + Duration::from_secs(30)
        ));
        assert!(should_log_stuck(
            logged,
            position(5, 1, 1),
            now + STUCK_LOG_INTERVAL
        ));
    }

    #[test]
    fn given_ack_should_commit_candidate() {
        let source = MssqlSource::new(1, test_config(), None);
        source.open_changes_pending.store(true, Ordering::SeqCst);
        stage_batch(&source, false);

        block_on(source.on_batch_result(SourceBatchResult::Ack)).expect("ack");

        assert_eq!(*source.state.blocking_lock(), saved_state());
        assert!(!source.open_changes_pending.load(Ordering::SeqCst));
        assert_eq!(source.rows_emitted.load(Ordering::Relaxed), 3);
        // 1001 bytes from 4 rows, rounded up. It sizes the next read.
        assert_eq!(source.bytes_per_row.load(Ordering::Relaxed), 251);
        assert_eq!(source.acked_row_limit.load(Ordering::Relaxed), 16);
    }

    #[test]
    fn given_nack_should_drop_candidate_and_keep_open_changes_pending() {
        let source = MssqlSource::new(1, test_config(), None);
        source.open_changes_pending.store(true, Ordering::SeqCst);
        stage_batch(&source, true);

        block_on(source.on_batch_result(SourceBatchResult::Nack)).expect("nack");

        assert_eq!(*source.state.blocking_lock(), State::default());
        assert!(source.open_changes_pending.load(Ordering::SeqCst));
        assert!(source.candidate.blocking_lock().is_none());
        assert_eq!(source.rows_emitted.load(Ordering::Relaxed), 0);
        assert_eq!(source.bytes_per_row.load(Ordering::Relaxed), 0);
        assert_eq!(source.acked_row_limit.load(Ordering::Relaxed), 0);
        assert!(!source.skip_next_sleep.load(Ordering::SeqCst));
    }

    #[test]
    fn given_ack_of_batch_left_behind_should_skip_next_sleep() {
        let source = MssqlSource::new(1, test_config(), None);
        stage_batch(&source, true);

        block_on(source.on_batch_result(SourceBatchResult::Ack)).expect("ack");

        assert!(source.skip_next_sleep.load(Ordering::SeqCst));
    }

    #[test]
    fn given_ack_of_caught_up_batch_should_sleep_before_next_poll() {
        let source = MssqlSource::new(1, test_config(), None);
        source.skip_next_sleep.store(true, Ordering::SeqCst);
        stage_batch(&source, false);

        block_on(source.on_batch_result(SourceBatchResult::Ack)).expect("ack");

        assert!(!source.skip_next_sleep.load(Ordering::SeqCst));
    }

    #[test]
    fn given_staged_stop_should_fail_batch_result_on_ack_and_nack() {
        for result in [SourceBatchResult::Ack, SourceBatchResult::Nack] {
            let source = MssqlSource::new(1, test_config(), None);
            let _: ProducedMessages = block_on(source.stage_stop(MssqlError::LsnGap {
                table: "dbo.users".to_string(),
                next_needed: lsn(5),
                min_lsn: lsn(6),
                found: GapFound::WhileRunning,
            }));

            assert!(block_on(source.on_batch_result(result)).is_err());
        }
    }

    #[test]
    fn given_staged_stop_should_return_empty_json_batch_without_state() {
        let source = MssqlSource::new(1, test_config(), None);

        let batch = block_on(source.stage_stop(MssqlError::DatabaseChanged {
            cause: DatabaseChange::NoSavedIdentity,
        }));

        assert!(batch.messages.is_empty());
        assert!(batch.state.is_none());
        assert_eq!(batch.schema, Schema::Json);
    }
}
