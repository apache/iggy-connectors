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

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use databricks_zerobus_ingest_sdk::schema::{
    SchemaFetchOptions, UcTableSchema, fetch_uc_read_token, fetch_uc_table_schema,
};
use databricks_zerobus_ingest_sdk::{UnaryClient, ZerobusError, ZerobusSdk};
use iggy_connector_sdk::retry::{RetryPolicy, retry_async, retry_async_with_retry_after};
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata};
use secrecy::ExposeSecret;
use tracing::{debug, error, info, warn};

use crate::DatabricksSink;
use crate::encode::{Chunk, Chunks, Rejected, RowContext, required_columns};
use crate::error::IngestFailure;

/// Upper bound for the backoff between attempts of the table lookup in
/// `open()`.
const OPEN_MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
/// Appended to the SDK's `user-agent`, so Databricks can tell this traffic
/// apart.
const APPLICATION_NAME: &str = "apache-iggy-connectors";
/// Unity Catalog answers a table read with 403 when the principal has the
/// grants but none of the workspace entitlements.
const HTTP_FORBIDDEN: u16 = 403;

#[async_trait]
impl Sink for DatabricksSink {
    async fn open(&mut self) -> Result<(), Error> {
        info!(
            "Opening Databricks sink connector ID: {} for table {}",
            self.id, self.config.table
        );
        self.config.validate(self.scheme())?;
        install_crypto_provider();
        let sdk = self.build_sdk()?;
        self.check_table().await?;
        let client = self.build_client(&sdk).await?;
        self.client = Some(client);
        info!(
            "Opened Databricks sink connector ID: {} for table {}",
            self.id, self.config.table
        );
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
        let Some(client) = &self.client else {
            return Err(Error::InitError("Databricks sink is not open".into()));
        };
        let received = messages.len();
        let ctx = RowContext {
            topic: topic_metadata,
            messages: &messages_metadata,
            settings: &self.settings,
            // At least once, the rows in front of a rejected message are
            // written before the call fails, so an operator can skip that one
            // message without losing the others.
            stop_at_rejected: self.at_least_once,
        };
        let mut chunks = Chunks::new(ctx, messages);

        let mut written = 0u64;
        let mut write_error = None;
        for chunk in &mut chunks {
            match self
                .write_chunk(client, chunk, topic_metadata, &messages_metadata)
                .await
            {
                Ok(rows) => written += rows,
                Err(e) => {
                    write_error = Some(e);
                    // At least once, the runtime hands this whole call over
                    // again, so writing the rest now would only add duplicates.
                    // At most once, this is the only chance for the rest.
                    if self.at_least_once {
                        break;
                    }
                }
            }
        }
        let _: u64 = self.counters.written.fetch_add(written, Ordering::Relaxed);

        if self.settings.verbose {
            info!(
                "Databricks sink ID: {} wrote {written} of {received} messages from {}/{} partition {} to {}",
                self.id,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                self.config.table
            );
        } else {
            debug!(
                "Databricks sink ID: {} wrote {written} of {received} messages from {}/{} partition {} to {}",
                self.id,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                self.config.table
            );
        }

        // Zerobus did not take every row in front of the rejected message.
        // Naming that message now could lead an operator to store its offset,
        // which skips those rows too.
        if self.at_least_once
            && let Some(error) = write_error
        {
            return Err(error);
        }
        let rejected_result = self.handle_rejected(
            &chunks.into_rejected(),
            received,
            topic_metadata,
            &messages_metadata,
        );
        write_error.map_or(rejected_result, Err)
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        if !self.settings.include_metadata {
            warn!(
                "Databricks sink ID: {} delivers at least once with include_metadata = false, so no column identifies a row that is written twice",
                self.id
            );
        }
        // `consume` returns only after Zerobus confirmed every row durable,
        // so the default `flush` has nothing left to do.
        self.at_least_once = true;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.client = None;
        info!(
            "Closed Databricks sink connector ID: {}, rows written: {}, messages rejected: {}, rows failed: {}",
            self.id,
            self.counters.written.load(Ordering::Relaxed),
            self.counters.rejected.load(Ordering::Relaxed),
            self.counters.failed.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

impl DatabricksSink {
    fn build_sdk(&self) -> Result<ZerobusSdk, Error> {
        let mut builder = ZerobusSdk::builder()
            .endpoint(self.config.zerobus_endpoint.as_str())
            .unity_catalog_url(self.config.workspace_url.as_str())
            .application_name(APPLICATION_NAME);
        if let Some(tls_config) = &self.plaintext {
            builder = builder.tls_config(Arc::clone(tls_config));
        }
        builder
            .build()
            .map_err(|e| Error::InitError(format!("invalid Zerobus endpoint: {e}")))
    }

    /// Proves the credentials, the workspace URL and the read grants on the
    /// table (`USE CATALOG`, `USE SCHEMA`, `SELECT`) before any message is
    /// consumed, and checks that the table has the columns the configuration
    /// writes. By default, Zerobus would reject every row otherwise. The read
    /// token does not cover `MODIFY`, so a missing `MODIFY` fails the first
    /// write. When Unity Catalog answers the table read with 403, the read
    /// grants and the columns stay unchecked until the first write.
    async fn check_table(&self) -> Result<(), Error> {
        let workspace_url = self.config.workspace_url.as_str();
        let table = self.config.table.as_str();
        let client_id = self.config.client_id.as_str();
        let client_secret = self.config.client_secret.expose_secret();
        let options = SchemaFetchOptions::default().with_timeout(self.settings.timeout);

        let token = retry_async_with_retry_after(
            self.open_retry_policy(),
            &format!("Databricks sink ID: {} token request", self.id),
            ZerobusError::is_retryable,
            token_retry_after,
            || fetch_uc_read_token(workspace_url, table, client_id, client_secret, &options),
        )
        .await
        .map_err(|failure| {
            Error::InitError(format!(
                "cannot get an OAuth token for table {table}: {failure}"
            ))
        })?;

        let schema = retry_async(
            self.open_retry_policy(),
            &format!("Databricks sink ID: {} table lookup", self.id),
            ZerobusError::is_retryable,
            || async {
                match fetch_uc_table_schema(workspace_url, table, &token, &options).await {
                    Ok(schema) => Ok(Some(schema)),
                    Err(ZerobusError::SchemaFetchError {
                        status: Some(HTTP_FORBIDDEN),
                        message,
                        ..
                    }) => {
                        warn!(
                            "Databricks sink ID: {} cannot read the columns of table {table} and starts without checking them: {message}",
                            self.id
                        );
                        Ok(None)
                    }
                    Err(e) => Err(e),
                }
            },
        )
        .await
        .map_err(|failure| Error::InitError(format!("cannot read table {table}: {failure}")))?;

        let Some(schema) = schema else {
            return Ok(());
        };
        let missing = missing_columns(&schema, &required_columns(&self.settings));
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Error::InitError(format!(
                "table {table} has no column {}. Create the column(s) with exactly these lower-case names, or turn off include_metadata or include_headers",
                missing.join(", ")
            )))
        }
    }

    async fn build_client(&self, sdk: &ZerobusSdk) -> Result<UnaryClient, Error> {
        sdk.unary_client_builder()
            .table(self.config.table.as_str())
            .oauth(
                self.config.client_id.as_str(),
                self.config.client_secret.expose_secret(),
            )
            .json()
            .recovery_retries(self.settings.max_retries - 1)
            .recovery_backoff_ms(millis(self.settings.retry_delay))
            .server_lack_of_ack_timeout_ms(millis(self.settings.timeout))
            .max_ingest_payload_bytes(self.settings.max_request_bytes)
            .build()
            .await
            .map_err(|e| Error::InitError(format!("cannot build the Zerobus client: {e}")))
    }

    fn open_retry_policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: self.settings.max_retries,
            base_delay: self.settings.retry_delay,
            max_delay: self.settings.retry_delay.max(OPEN_MAX_RETRY_DELAY),
        }
    }

    /// Fails the call when some of its messages cannot become rows. At least
    /// once, that is the first of them: encoding stopped there, because the
    /// delivery contract forbids dropping a message the configuration does not
    /// tell the sink to skip, and the rows in front of it are written. At most
    /// once, the other messages are written, and only a failed call makes the
    /// runtime count the dropped ones.
    fn handle_rejected(
        &self,
        rejected: &[Rejected],
        received: usize,
        topic: &TopicMetadata,
        messages: &MessagesMetadata,
    ) -> Result<(), Error> {
        let Some(first) = rejected.first() else {
            return Ok(());
        };
        let _: u64 = self
            .counters
            .rejected
            .fetch_add(rejected.len() as u64, Ordering::Relaxed);
        if self.at_least_once {
            error!(
                "Databricks sink ID: {} rejected message stream={} topic={} partition={} offset={}: {}",
                self.id,
                topic.stream,
                topic.topic,
                messages.partition_id,
                first.offset,
                first.reason
            );
            return Err(Error::InvalidRecordValue(format!(
                "message at offset {} cannot be written as a table row: {}",
                first.offset, first.reason
            )));
        }
        for message in rejected {
            warn!(
                "Databricks sink ID: {} skipped message stream={} topic={} partition={} offset={}: {}",
                self.id,
                topic.stream,
                topic.topic,
                messages.partition_id,
                message.offset,
                message.reason
            );
        }
        Err(Error::InvalidRecordValue(format!(
            "{} of {received} messages cannot be written as table rows",
            rejected.len()
        )))
    }

    /// Sends one chunk and returns the number of rows written.
    async fn write_chunk(
        &self,
        client: &UnaryClient,
        chunk: Chunk,
        topic: &TopicMetadata,
        messages: &MessagesMetadata,
    ) -> Result<u64, Error> {
        let Chunk {
            rows,
            first_offset,
            last_offset,
            ..
        } = chunk;
        let count = rows.len() as u64;
        match client.ingest_records(rows).await {
            Ok(_) => Ok(count),
            Err(e) => {
                let _: u64 = self.counters.failed.fetch_add(count, Ordering::Relaxed);
                let error = Error::from(IngestFailure(e));
                let outcome = if error.is_permanent() {
                    "is permanent"
                } else {
                    "is transient"
                };
                error!(
                    "Databricks sink ID: {} failed to write {count} rows (offsets {first_offset}..={last_offset}) of {}/{} partition {}, the failure {outcome}: {error}",
                    self.id, topic.stream, topic.topic, messages.partition_id
                );
                Err(error)
            }
        }
    }
}

/// The SDK builds its gRPC TLS config from rustls' process-wide default
/// provider. With more than one provider compiled in there is no default and
/// the first TLS connection panics, so pick one explicitly. The plugin is its
/// own shared library, so this only affects its own copy of rustls.
fn install_crypto_provider() {
    let _: Option<()> = rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();
}

/// The wait a throttled token endpoint asked for. The SDK reads the header but
/// exposes the delay only on this variant, and not for the table lookup.
const fn token_retry_after(error: &ZerobusError) -> Option<Duration> {
    if let ZerobusError::TokenTemporarilyUnavailable { retry_after, .. } = error {
        *retry_after
    } else {
        None
    }
}

/// Columns of `required` that `schema` does not have under exactly that name.
/// Unity Catalog ignores the case of column names, but Databricks does not
/// document that Zerobus does, and the rows always use the lower-case names.
fn missing_columns(schema: &UcTableSchema, required: &[&'static str]) -> Vec<&'static str> {
    required
        .iter()
        .copied()
        .filter(|column| !schema.columns.iter().any(|present| present.name == *column))
        .collect()
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use databricks_zerobus_ingest_sdk::schema::UcColumn;

    use super::*;

    fn schema(columns: &[&str]) -> UcTableSchema {
        let columns = columns
            .iter()
            .map(|name| UcColumn::new(*name, "STRING"))
            .collect();
        UcTableSchema::new("main", "iggy", "events", columns)
    }

    #[test]
    fn given_table_with_every_column_should_report_none_missing() {
        let table = schema(&["id", "iggy_offset", "iggy_stream"]);
        assert_eq!(
            missing_columns(&table, &["iggy_offset", "iggy_stream"]),
            [] as [&str; 0]
        );
    }

    #[test]
    fn given_table_without_metadata_columns_should_name_the_missing_ones() {
        let table = schema(&["id", "iggy_offset"]);
        assert_eq!(
            missing_columns(&table, &["iggy_stream", "iggy_offset", "iggy_id"]),
            vec!["iggy_stream", "iggy_id"]
        );
    }

    #[test]
    fn given_long_duration_should_saturate_milliseconds() {
        assert_eq!(millis(Duration::from_millis(1500)), 1500);
        assert_eq!(millis(Duration::MAX), u64::MAX);
    }

    #[test]
    fn given_ring_and_aws_lc_linked_when_installing_provider_should_set_a_default() {
        install_crypto_provider();
        install_crypto_provider();

        assert!(rustls::crypto::CryptoProvider::get_default().is_some());
    }
}
