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

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Payload, TopicMetadata};
use serde::Deserialize;
use serde_json::value::RawValue;
use sqlx::{Connection, Executor, PgConnection, Pool, Postgres, SqlSafeStr};

use crate::{
    PostgresSink, PostgresSinkConfig, WriteMode, execute_write, finish_write, quote_identifier,
};

type Fields = BTreeMap<String, Box<RawValue>>;

#[derive(Debug)]
pub(crate) struct RowWriter {
    insert: Arc<str>,
    cdc: Option<CdcWriter>,
}

#[derive(Debug)]
struct CdcWriter {
    repeated_keys: Arc<str>,
    update: Arc<str>,
    delete: Arc<str>,
    reserve: Arc<str>,
    checkpoint: Arc<str>,
}

#[derive(Debug, Deserialize)]
struct Change {
    schema_name: Option<String>,
    table_name: String,
    operation_type: Operation,
    data: Fields,
    old_data: Option<Fields>,
    commit_lsn: Option<String>,
    transaction_event_index: Option<i64>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
enum Operation {
    Select,
    Insert,
    Update,
    Delete,
}

struct CdcRow {
    offset: i64,
    action: Operation,
    data: String,
    old_key: Option<String>,
    position: Option<WalPosition>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WalPosition {
    lsn: u64,
    index: i64,
}

impl WalPosition {
    fn from_parts(lsn: Option<&str>, index: Option<i64>) -> Result<Option<Self>, Error> {
        match (lsn, index) {
            (None, None) => Ok(None),
            (Some(lsn), Some(index)) if index >= 0 => {
                let position = lsn
                    .split_once('/')
                    .and_then(|(high, low)| {
                        Some(
                            (u64::from(u32::from_str_radix(high, 16).ok()?) << 32)
                                | u64::from(u32::from_str_radix(low, 16).ok()?),
                        )
                    })
                    .ok_or_else(|| {
                        Error::InvalidRecordValue(
                            "invalid commit_lsn in PostgreSQL CDC position".into(),
                        )
                    })?;
                Ok(Some(Self {
                    lsn: position,
                    index,
                }))
            }
            _ => Err(Error::InvalidRecordValue(
                "CDC commit_lsn and transaction_event_index must occur together".into(),
            )),
        }
    }

    fn lsn_text(self) -> String {
        format!("{:X}/{:X}", self.lsn >> 32, self.lsn as u32)
    }
}

impl RowWriter {
    pub(crate) fn validate_config(config: &PostgresSinkConfig) -> Result<(), Error> {
        let keys = &config.key_columns;
        let mode = config.write_mode;
        if mode != WriteMode::Insert && keys.is_empty() {
            return Err(Error::InvalidConfigValue(
                "configure key_columns for ignore, upsert or cdc writes to an application table"
                    .into(),
            ));
        }
        if keys.iter().any(|key| !config.columns.contains(key)) {
            return Err(Error::InvalidConfigValue(
                "each key column must appear in columns".into(),
            ));
        }
        if mode == WriteMode::Insert && !keys.is_empty() {
            return Err(Error::InvalidConfigValue(
                "key_columns applies to ignore, upsert and cdc writes".into(),
            ));
        }
        quoted(&config.columns)?;
        quoted(keys)?;
        if mode == WriteMode::Cdc {
            let ledger_name = config
                .checkpoint_table
                .as_deref()
                .ok_or_else(|| Error::InvalidConfigValue("cdc requires checkpoint_table".into()))?;
            if ledger_name == config.target_table {
                return Err(Error::InvalidConfigValue(
                    "checkpoint_table and target_table must be distinct".into(),
                ));
            }
            config.table(ledger_name)?;
        }
        Ok(())
    }

    pub(crate) async fn open(
        config: &PostgresSinkConfig,
        table: &str,
        pool: &Pool<Postgres>,
    ) -> Result<Self, Error> {
        let keys = &config.key_columns;
        let mode = config.write_mode;
        let columns = quoted(&config.columns)?;
        let key_names = quoted(keys)?;
        let (row_definition, key_definition) =
            record_definitions(pool, table, &config.columns, keys).await?;
        let conflict = if keys.is_empty() {
            String::new()
        } else {
            let updates = config
                .columns
                .iter()
                .zip(&columns)
                .filter(|(name, _)| !keys.contains(name))
                .map(|(_, column)| format!("{column} = EXCLUDED.{column}"))
                .collect::<Vec<_>>()
                .join(", ");
            let action = if mode == WriteMode::Ignore || updates.is_empty() {
                "NOTHING".into()
            } else {
                format!("UPDATE SET {updates}")
            };
            format!(" ON CONFLICT ({}) DO {action}", key_names.join(", "))
        };

        let selected = columns
            .iter()
            .map(|name| format!("r.{name}"))
            .collect::<Vec<_>>()
            .join(", ");
        let input_for = |fields: &str| {
            format!(
                "FROM unnest($1::text[]) WITH ORDINALITY AS input(doc, ord) CROSS JOIN LATERAL jsonb_to_record(input.doc::jsonb) AS r({fields})"
            )
        };
        let input = input_for(&row_definition);
        let typed_keys = key_names
            .iter()
            .map(|name| format!("r.{name}"))
            .collect::<Vec<_>>()
            .join(", ");
        let select = if mode == WriteMode::Upsert {
            format!(
                "SELECT DISTINCT ON ({typed_keys}) {selected} {input} ORDER BY {typed_keys}, input.ord DESC"
            )
        } else {
            format!("SELECT {selected} {input} ORDER BY input.ord")
        };
        let insert = format!(
            "INSERT INTO {table} ({}) {select}{conflict}",
            columns.join(", ")
        );
        let cdc = if mode == WriteMode::Cdc {
            let ledger = config.table(
                config
                    .checkpoint_table
                    .as_deref()
                    .ok_or(Error::InvalidConfig)?,
            )?;
            let key_input = input_for(&key_definition);
            let matches_key = key_names
                .iter()
                .map(|key| format!("dest.{key} = prior.{key}"))
                .collect::<Vec<_>>()
                .join(" AND ");
            let update = format!(
                "UPDATE {table} AS dest SET ({}) = (SELECT {} FROM jsonb_populate_record(dest, $1::text::jsonb) AS patched) FROM jsonb_to_record($2::text::jsonb) AS prior({key_definition}) WHERE {matches_key}",
                columns.join(", "),
                columns
                    .iter()
                    .map(|name| format!("patched.{name}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            Some(CdcWriter {
                repeated_keys: format!(
                    "SELECT ord FROM (SELECT input.ord, row_number() OVER (PARTITION BY {typed_keys} ORDER BY input.ord) AS occurrence {key_input}) AS keys WHERE occurrence > 1 ORDER BY ord"
                ).into(),
                update: update.into(),
                delete: format!(
                    "DELETE FROM {table} AS dest USING jsonb_to_record($1::text::jsonb) AS prior({key_definition}) WHERE {matches_key}"
                ).into(),
                reserve: format!(
                    "INSERT INTO {ledger} AS ledger (stream, topic, partition_id, last_offset) VALUES ($1, $2, $3, -1) ON CONFLICT (stream, topic, partition_id) DO UPDATE SET last_offset = ledger.last_offset RETURNING last_offset, last_commit_lsn::text, last_event_index"
                ).into(),
                checkpoint: format!(
                    "UPDATE {ledger} SET last_offset = $4, last_commit_lsn = $5::text::pg_lsn, last_event_index = $6 WHERE stream = $1 AND topic = $2 AND partition_id = $3"
                ).into(),
            })
        } else {
            None
        };
        let writer = Self {
            insert: insert.into(),
            cdc,
        };
        writer.validate(pool).await?;
        Ok(writer)
    }

    async fn validate(&self, pool: &Pool<Postgres>) -> Result<(), Error> {
        let mut statements = vec![self.insert.clone()];
        if let Some(cdc) = &self.cdc {
            statements.extend([
                cdc.repeated_keys.clone(),
                cdc.update.clone(),
                cdc.delete.clone(),
                cdc.reserve.clone(),
                cdc.checkpoint.clone(),
            ]);
        }
        let mut connection = pool
            .acquire()
            .await
            .map_err(|error| Error::InitError(error.to_string()))?;
        for sql in statements {
            connection
                .prepare(sqlx::AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|error| {
                    Error::InitError(format!("Invalid PostgreSQL destination schema: {error}"))
                })?;
        }
        Ok(())
    }

    pub(crate) async fn write(
        &self,
        sink: &PostgresSink,
        pool: &Pool<Postgres>,
        topic: &TopicMetadata,
        metadata: &MessagesMetadata,
        messages: &mut [ConsumedMessage],
    ) -> Result<(), Error> {
        if let Some(cdc) = &self.cdc {
            let changes = self.changes(&sink.config, messages)?;
            return sink
                .write_with_retry(|| async {
                    let mut connection = pool.acquire().await?;
                    let result = cdc
                        .apply(
                            &self.insert,
                            &mut connection,
                            topic,
                            metadata.partition_id,
                            &changes,
                        )
                        .await;
                    finish_write(connection, result)
                })
                .await;
        }
        let mut rows = Vec::with_capacity(messages.len());
        for message in messages {
            let bytes = take_bytes(message)?;
            let mut fields: Fields = serde_json::from_slice(&bytes).map_err(|error| {
                Error::InvalidRecordValue(format!(
                    "expected a JSON object at offset {}: {error}",
                    message.offset
                ))
            })?;
            check_keys(&fields, &sink.config.key_columns)?;
            fields.retain(|name, _| sink.config.columns.contains(name));
            rows.push(json(&fields)?);
        }
        sink.write_with_retry(|| async {
            let query = sqlx::query(sqlx::AssertSqlSafe(self.insert.clone())).bind(&rows);
            execute_write(query, pool).await
        })
        .await
    }

    fn changes(
        &self,
        config: &PostgresSinkConfig,
        messages: &mut [ConsumedMessage],
    ) -> Result<Vec<CdcRow>, Error> {
        let source = config.source_table.as_ref().unwrap_or(&config.target_table);
        let mut changes = Vec::with_capacity(messages.len());
        for message in messages {
            let bytes = take_bytes(message)?;
            let mut change: Change = serde_json::from_slice(&bytes).map_err(|error| {
                Error::InvalidRecordValue(format!(
                    "invalid CDC envelope at offset {}: {error}",
                    message.offset
                ))
            })?;
            if change.table_name != *source
                || config
                    .source_schema
                    .as_ref()
                    .is_some_and(|schema| Some(schema) != change.schema_name.as_ref())
            {
                return Err(Error::InvalidRecordValue(format!(
                    "unexpected CDC source table at offset {}",
                    message.offset
                )));
            }
            let offset = i64::try_from(message.offset)
                .map_err(|_| Error::InvalidRecordValue("CDC offset exceeds BIGINT".into()))?;
            check_keys(&change.data, &config.key_columns)?;
            change.data.retain(|name, _| config.columns.contains(name));
            let old_key = if change.operation_type == Operation::Update {
                let key = change.old_data.as_ref().unwrap_or(&change.data);
                check_keys(key, &config.key_columns)?;
                let key = key
                    .iter()
                    .filter(|(name, _)| config.key_columns.contains(name))
                    .collect::<BTreeMap<_, _>>();
                Some(serde_json::to_string(&key).map_err(|_| Error::InvalidJsonPayload)?)
            } else {
                None
            };
            changes.push(CdcRow {
                offset,
                action: change.operation_type,
                data: json(&change.data)?,
                old_key,
                position: WalPosition::from_parts(
                    change.commit_lsn.as_deref(),
                    change.transaction_event_index,
                )?,
            });
        }
        Ok(changes)
    }
}

impl CdcWriter {
    async fn apply(
        &self,
        insert: &Arc<str>,
        connection: &mut PgConnection,
        topic: &TopicMetadata,
        partition: u32,
        changes: &[CdcRow],
    ) -> Result<(), sqlx::Error> {
        let mut tx = connection.begin().await?;
        let partition = i64::from(partition);
        let (last, lsn, index): (i64, Option<String>, Option<i64>) =
            sqlx::query_as(sqlx::AssertSqlSafe(self.reserve.clone()))
                .bind(&topic.stream)
                .bind(&topic.topic)
                .bind(partition)
                .fetch_one(&mut *tx)
                .await?;
        let mut applied = WalPosition::from_parts(lsn.as_deref(), index)
            .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
        let mut pending = Vec::with_capacity(changes.len());
        for change in changes.iter().filter(|change| change.offset > last) {
            if let Some(position) = change.position {
                if applied.is_some_and(|prior| prior >= position) {
                    continue;
                }
                applied = Some(position);
            } else if applied.is_some() {
                return Err(sqlx::Error::Protocol(
                    "CDC position missing after native PostgreSQL events started".into(),
                ));
            }
            if matches!(change.action, Operation::Insert | Operation::Select) {
                pending.push(change.data.as_str());
                continue;
            }
            self.insert_run(insert, &mut tx, &pending).await?;
            pending.clear();
            if change.action == Operation::Update {
                let result = sqlx::query(sqlx::AssertSqlSafe(self.update.clone()))
                    .bind(&change.data)
                    .bind(&change.old_key)
                    .execute(&mut *tx)
                    .await?;
                if result.rows_affected() != 1 {
                    return Err(sqlx::Error::Protocol(format!(
                        "CDC UPDATE at offset {} requires one matching destination row. Seed the destination before applying changes.",
                        change.offset
                    )));
                }
            } else {
                sqlx::query(sqlx::AssertSqlSafe(self.delete.clone()))
                    .bind(&change.data)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        self.insert_run(insert, &mut tx, &pending).await?;
        if let Some(change) = changes.last().filter(|change| change.offset > last) {
            sqlx::query(sqlx::AssertSqlSafe(self.checkpoint.clone()))
                .bind(&topic.stream)
                .bind(&topic.topic)
                .bind(partition)
                .bind(change.offset)
                .bind(applied.map(WalPosition::lsn_text))
                .bind(applied.map(|position| position.index))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await
    }

    async fn insert_run(
        &self,
        insert: &Arc<str>,
        connection: &mut PgConnection,
        rows: &[&str],
    ) -> Result<(), sqlx::Error> {
        if rows.is_empty() {
            return Ok(());
        }
        // PostgreSQL forbids an upsert from modifying a row twice in one statement.
        // Compare keys after PostgreSQL type conversion, which can equate distinct JSON values.
        let repeated: Vec<i64> = if rows.len() > 1 {
            sqlx::query_scalar(sqlx::AssertSqlSafe(self.repeated_keys.clone()))
                .bind(rows)
                .fetch_all(&mut *connection)
                .await?
        } else {
            Vec::new()
        };
        let mut start = 0;
        for end in repeated
            .into_iter()
            .map(|ordinal| ordinal as usize - 1)
            .chain(std::iter::once(rows.len()))
        {
            sqlx::query(sqlx::AssertSqlSafe(insert.clone()))
                .bind(&rows[start..end])
                .execute(&mut *connection)
                .await?;
            start = end;
        }
        Ok(())
    }
}

async fn record_definitions(
    pool: &Pool<Postgres>,
    table: &str,
    columns: &[String],
    keys: &[String],
) -> Result<(String, String), Error> {
    let definitions: Vec<(String, String)> = sqlx::query_as(
        "SELECT wanted.name, pg_catalog.format('%I %s%s', attr.attname,
                    pg_catalog.format_type(attr.atttypid, attr.atttypmod),
                    CASE WHEN attr.attcollation <> typ.typcollation
                         THEN pg_catalog.format(' COLLATE %I.%I', ns.nspname, coll.collname)
                         ELSE '' END)
         FROM pg_catalog.unnest($2::text[]) WITH ORDINALITY AS wanted(name, position)
         JOIN pg_catalog.pg_attribute attr ON attr.attrelid = pg_catalog.to_regclass($1)
             AND attr.attname = wanted.name AND attr.attnum > 0 AND NOT attr.attisdropped
         JOIN pg_catalog.pg_type typ ON typ.oid = attr.atttypid
         LEFT JOIN pg_catalog.pg_collation coll ON coll.oid = attr.attcollation
         LEFT JOIN pg_catalog.pg_namespace ns ON ns.oid = coll.collnamespace
         ORDER BY wanted.position",
    )
    .bind(table)
    .bind(columns)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        Error::InitError(format!("Failed to read destination column types: {error}"))
    })?;
    if definitions.len() != columns.len() {
        return Err(Error::InitError(format!(
            "One or more projected columns do not exist on {table}"
        )));
    }
    let row_definition = definitions
        .iter()
        .map(|(_, definition)| definition.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let key_definition = definitions
        .iter()
        .filter(|(name, _)| keys.contains(name))
        .map(|(_, definition)| definition.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    Ok((row_definition, key_definition))
}

fn quoted(names: &[String]) -> Result<Vec<String>, Error> {
    let mut seen = HashSet::with_capacity(names.len());
    names
        .iter()
        .map(|name| {
            if !seen.insert(name) {
                return Err(Error::InvalidConfigValue(format!(
                    "duplicate column '{name}'"
                )));
            }
            quote_identifier(name)
        })
        .collect()
}

fn check_keys(fields: &Fields, keys: &[String]) -> Result<(), Error> {
    for key in keys {
        if fields.get(key).is_none_or(|value| value.get() == "null") {
            return Err(Error::InvalidRecordValue(format!(
                "missing or null PostgreSQL key column '{key}'"
            )));
        }
    }
    Ok(())
}

fn take_bytes(message: &mut ConsumedMessage) -> Result<Vec<u8>, Error> {
    std::mem::replace(&mut message.payload, Payload::Raw(Vec::new())).try_into_vec()
}

fn json(fields: &Fields) -> Result<String, Error> {
    serde_json::to_string(fields).map_err(|_| Error::InvalidJsonPayload)
}
