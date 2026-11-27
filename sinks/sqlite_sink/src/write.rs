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

use super::schema::{TableSchema, read_schema_version};
use super::sqlite_error;
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, TopicMetadata};
use rusqlite::types::ToSqlOutput;
use rusqlite::{Connection, ErrorCode, TransactionBehavior, params_from_iter};
use std::fmt::{self, Display};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::{Mutex, PoisonError};

#[derive(Debug)]
pub(super) struct OpenDatabase {
    writer: Mutex<DatabaseWriter>,
    schema: TableSchema,
}

impl OpenDatabase {
    pub(super) fn new(connection: Connection, schema: TableSchema, schema_version: i64) -> Self {
        Self {
            writer: Mutex::new(DatabaseWriter {
                connection,
                schema_version,
            }),
            schema,
        }
    }

    pub(super) fn write_messages(
        &self,
        batch_size: NonZeroUsize,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> WriteReport {
        let batch_size = batch_size.get();
        let mut messages = messages.into_iter();
        let mut chunk = Chunk::with_capacity(&self.schema, batch_size.min(messages.len()));
        let mut report = WriteReport::default();

        while messages.len() != 0 {
            chunk.clear();
            for message in messages.by_ref().take(batch_size) {
                if let Err(skipped) = chunk.push(message, topic_metadata, messages_metadata) {
                    report.skip(skipped);
                }
            }

            if chunk.is_empty() {
                continue;
            }

            let outcome = self.write_chunk(&chunk);
            if report
                .add_chunk(chunk.len(), messages.len(), outcome)
                .is_break()
            {
                break;
            }
        }

        report
    }

    pub(super) fn close(self) -> rusqlite::Result<()> {
        let writer = self
            .writer
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);

        writer.connection.close().map_err(|(_, error)| error)
    }

    #[cfg(test)]
    pub(super) fn connection_mut(&mut self) -> &mut Connection {
        &mut self
            .writer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .connection
    }

    fn write_chunk(&self, chunk: &Chunk<'_>) -> Result<Vec<SkippedMessage>, ChunkFailure> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| ChunkFailure::Stop(Error::InvalidState))?;

        match writer.write_batch(chunk) {
            // A connection still inside a transaction failed to roll back, so no later chunk
            // can trust it.
            Err(ChunkFailure::Skip(error)) if !writer.connection.is_autocommit() => {
                Err(ChunkFailure::Stop(error))
            }
            result => result,
        }
    }
}

// The write path returns what it could not store instead of logging it, so only `consume`
// needs the sink's identity, and it logs each call's report once.
#[derive(Default)]
pub(super) struct WriteReport {
    written: usize,
    failures: Vec<WriteFailure>,
}

impl WriteReport {
    pub(super) fn written(&self) -> usize {
        self.written
    }

    pub(super) fn failures(&self) -> &[WriteFailure] {
        &self.failures
    }

    pub(super) fn failed(&self) -> usize {
        self.failures
            .iter()
            .map(|failure| failure.scope.messages())
            .sum()
    }

    pub(super) fn into_result(mut self) -> Result<(), Error> {
        self.failures
            .pop()
            .map_or(Ok(()), |failure| Err(failure.error))
    }

    fn skip(&mut self, message: SkippedMessage) {
        self.failures.push(message.into());
    }

    fn add_chunk(
        &mut self,
        rows: usize,
        remaining: usize,
        outcome: Result<Vec<SkippedMessage>, ChunkFailure>,
    ) -> ControlFlow<()> {
        match outcome {
            Ok(skipped) => {
                self.written += rows - skipped.len();
                self.failures
                    .extend(skipped.into_iter().map(WriteFailure::from));
                ControlFlow::Continue(())
            }
            Err(ChunkFailure::Skip(error)) => {
                self.failures.push(WriteFailure {
                    scope: FailureScope::Chunk { messages: rows },
                    error,
                });
                ControlFlow::Continue(())
            }
            Err(ChunkFailure::Stop(error)) => {
                self.failures.push(WriteFailure {
                    scope: FailureScope::Rest {
                        messages: rows + remaining,
                    },
                    error,
                });
                ControlFlow::Break(())
            }
        }
    }
}

pub(super) struct WriteFailure {
    pub(super) scope: FailureScope,
    pub(super) error: Error,
}

impl From<SkippedMessage> for WriteFailure {
    fn from(SkippedMessage { offset, error }: SkippedMessage) -> Self {
        Self {
            scope: FailureScope::Message { offset },
            error,
        }
    }
}

pub(super) enum FailureScope {
    Message { offset: u64 },
    Chunk { messages: usize },
    Rest { messages: usize },
}

impl FailureScope {
    fn messages(&self) -> usize {
        match self {
            Self::Message { .. } => 1,
            Self::Chunk { messages } | Self::Rest { messages } => *messages,
        }
    }
}

impl Display for FailureScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message { offset } => {
                write!(formatter, "Skipped SQLite message at offset {offset}")
            }
            Self::Chunk { messages } => {
                write!(formatter, "Rolled back SQLite batch of {messages} messages")
            }
            Self::Rest { messages } => write!(
                formatter,
                "Stopped SQLite writes, skipping the remaining {messages} messages"
            ),
        }
    }
}

#[derive(Debug)]
struct DatabaseWriter {
    connection: Connection,
    schema_version: i64,
}

impl DatabaseWriter {
    fn write_batch(&mut self, chunk: &Chunk<'_>) -> Result<Vec<SkippedMessage>, ChunkFailure> {
        let schema = chunk.schema;
        // Reserve the write lock before checking the schema so DDL cannot race the insert.
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(write_error("Failed to begin SQLite transaction"))?;

        let schema_version = read_schema_version(&transaction)
            .map_err(write_error("Failed to read SQLite schema version"))?;

        if schema_version != self.schema_version {
            schema
                .validate(&transaction, Error::CannotStoreData)
                .map_err(ChunkFailure::Skip)?;
            self.schema_version = schema_version;
        }

        let mut skipped = Vec::new();
        {
            let mut insert = transaction
                .prepare_cached(schema.insert_sql())
                .map_err(write_error("Failed to prepare SQLite insert"))?;
            debug_assert_eq!(insert.parameter_count(), schema.parameter_count());

            for (&PendingRow { id, offset }, row_values) in chunk.rows() {
                let error = match insert.execute(params_from_iter(row_values)) {
                    Ok(1) => continue,
                    Ok(inserted) => Error::InvalidRecordValue(format!(
                        "SQLite insert affected {inserted} rows for message {id}"
                    )),
                    Err(error) if is_rejected_row(&error) => Error::InvalidRecordValue(format!(
                        "Failed to insert SQLite message {id}: {error}"
                    )),
                    Err(error) => {
                        return Err(write_error(format_args!(
                            "Failed to insert SQLite message {id}"
                        ))(error));
                    }
                };
                // SQLite backs out only the failed statement, unless a conflict clause or a
                // trigger rolled back the whole transaction, and the earlier rows of the chunk
                // with it.
                if transaction.is_autocommit() {
                    return Err(ChunkFailure::Skip(error));
                }

                skipped.push(SkippedMessage { offset, error });
            }
        }
        transaction
            .commit()
            .map_err(write_error("Failed to commit SQLite transaction"))?;
        Ok(skipped)
    }
}

// Row `i` owns `values[i * width..(i + 1) * width]`, where `width` is the schema's parameter count.
struct Chunk<'a> {
    schema: &'a TableSchema,
    rows: Vec<PendingRow>,
    values: Vec<ToSqlOutput<'a>>,
}

impl<'a> Chunk<'a> {
    fn with_capacity(schema: &'a TableSchema, rows: usize) -> Self {
        Self {
            schema,
            rows: Vec::with_capacity(rows),
            values: Vec::with_capacity(rows * schema.parameter_count()),
        }
    }

    fn push(
        &mut self,
        message: ConsumedMessage,
        topic_metadata: &'a TopicMetadata,
        messages_metadata: &MessagesMetadata,
    ) -> Result<(), SkippedMessage> {
        let offset = message.offset;
        let row_start = self.values.len();
        match self
            .schema
            .prepare_row(message, topic_metadata, messages_metadata, &mut self.values)
        {
            Ok(id) => {
                self.rows.push(PendingRow { id, offset });
                Ok(())
            }
            Err(error) => {
                self.values.truncate(row_start);
                Err(SkippedMessage { offset, error })
            }
        }
    }

    fn rows(&self) -> impl Iterator<Item = (&PendingRow, &[ToSqlOutput<'a>])> {
        self.rows
            .iter()
            .zip(self.values.chunks_exact(self.schema.parameter_count()))
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn clear(&mut self) {
        self.rows.clear();
        self.values.clear();
    }
}

struct PendingRow {
    id: u128,
    offset: u64,
}

struct SkippedMessage {
    offset: u64,
    error: Error,
}

enum ChunkFailure {
    Skip(Error),
    Stop(Error),
}

fn write_error(context: impl Display) -> impl FnOnce(rusqlite::Error) -> ChunkFailure {
    let into_error = sqlite_error(Error::CannotStoreData, context);
    move |error| ChunkFailure::Skip(into_error(error))
}

fn is_rejected_row(error: &rusqlite::Error) -> bool {
    matches!(
        error.sqlite_error_code(),
        Some(ErrorCode::ConstraintViolation | ErrorCode::TooBig)
    )
}
