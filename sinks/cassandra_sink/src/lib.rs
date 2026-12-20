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

//! Writes each JSON message as one row of an existing Apache Cassandra or `ScyllaDB` table.

mod config;
mod write;

pub use config::{CassandraSinkConfig, CqlName, Credentials, Hosts, WriteConsistency};

use async_trait::async_trait;
use futures::future::join_all;
use iggy_connector_sdk::retry::{RetryPolicy, retry_async};
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Sink, TopicMetadata, sink_connector,
};
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, RootCertStore};
use scylla::client::execution_profile::{ExecutionProfile, ExecutionProfileHandle};
use scylla::client::session_builder::SessionBuilder;
use scylla::cluster::ClusterState;
use scylla::cluster::metadata::Strategy;
use scylla::policies::load_balancing::DefaultPolicy;
use scylla::policies::retry::FallthroughRetryPolicy;
use secrecy::ExposeSecret;
use std::fmt::Display;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tracing::info;
use write::Writer;

sink_connector!(CassandraSink);

/// Upper bound on the backoff between two attempts.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// Writes each message as one row of an existing Cassandra or `ScyllaDB` table.
#[derive(Debug)]
pub struct CassandraSink {
    id: u32,
    config: CassandraSinkConfig,
    writer: Option<Writer>,
    messages_processed: AtomicU64,
    insertion_errors: AtomicU64,
}

impl CassandraSink {
    /// Creates a sink that connects to the cluster on [`Sink::open`].
    #[must_use]
    pub const fn new(id: u32, config: CassandraSinkConfig) -> Self {
        Self {
            id,
            config,
            writer: None,
            messages_processed: AtomicU64::new(0),
            insertion_errors: AtomicU64::new(0),
        }
    }
}

#[async_trait]
impl Sink for CassandraSink {
    async fn open(&mut self) -> Result<(), Error> {
        if self.writer.is_some() {
            return Err(Error::InvalidState);
        }
        info!(
            "Opening Cassandra sink connector with ID: {}. Hosts: {}, table: {}.{}",
            self.id,
            self.config.hosts.as_slice().join(", "),
            self.config.keyspace.as_str(),
            self.config.table.as_str()
        );
        self.writer = Some(self.connect().await?);
        Ok(())
    }

    async fn consume(
        &self,
        _topic_metadata: &TopicMetadata,
        _messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let writer = self.writer.as_ref().ok_or(Error::InvalidState)?;
        for chunk in messages.chunks(self.config.batch_size.get()) {
            for result in join_all(chunk.iter().map(|message| writer.write(message))).await {
                result?;
            }
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!("Closing Cassandra sink connector with ID: {}", self.id);
        self.writer = None;
        info!(
            "Cassandra sink ID: {} processed {} messages with {} errors",
            self.id,
            self.messages_processed.load(Ordering::Relaxed),
            self.insertion_errors.load(Ordering::Relaxed)
        );
        Ok(())
    }
}

impl CassandraSink {
    /// Connects and prepares the INSERT statement. The runtime calls `open` only once, so a
    /// failed attempt is retried here.
    async fn connect(&self) -> Result<Writer, Error> {
        let builder = self.session_builder()?;
        let policy = self.retry_policy();
        let session = retry_async(
            policy,
            &format!("Cassandra sink ID: {} connect", self.id),
            |_| true,
            || builder.build(),
        )
        .await
        .map_err(|failure| Error::InitError(format!("Cannot connect to the cluster: {failure}")))?;
        let cluster = session.get_cluster_state();
        if let Some(datacenter) = &self.config.local_datacenter {
            check_datacenter(&cluster, datacenter)?;
        }
        check_replicas(&cluster, &self.config)?;
        let statement = format!(
            "INSERT INTO {}.{} JSON ? DEFAULT UNSET USING TIMESTAMP ?",
            self.config.keyspace.as_str(),
            self.config.table.as_str()
        );
        let insert = retry_async(
            policy,
            &format!("Cassandra sink ID: {} prepare", self.id),
            |_| true,
            || session.prepare(statement.as_str()),
        )
        .await
        .map_err(|failure| Error::InitError(format!("Cannot prepare `{statement}`: {failure}")))?;
        Ok(Writer::new(session, insert))
    }

    fn session_builder(&self) -> Result<SessionBuilder, Error> {
        let mut builder = SessionBuilder::new()
            .known_nodes(self.config.hosts.as_slice())
            .default_execution_profile_handle(self.execution_profile());
        if let Some(Credentials { username, password }) = &self.config.credentials {
            builder = builder.user(username, password.expose_secret());
        }
        if let Some(path) = &self.config.tls_ca_file {
            builder = builder.tls_context(Some(tls_config(path)?));
        }
        Ok(builder)
    }

    fn execution_profile(&self) -> ExecutionProfileHandle {
        let mut load_balancing = DefaultPolicy::builder();
        if let Some(datacenter) = &self.config.local_datacenter {
            load_balancing = load_balancing.prefer_datacenter(datacenter.clone());
        }
        ExecutionProfile::builder()
            .consistency(self.config.consistency.into())
            // The sink retries on its own, so a driver retry would multiply the attempts.
            .retry_policy(Arc::new(FallthroughRetryPolicy))
            .load_balancing_policy(load_balancing.build())
            .build()
            .into_handle()
    }

    const fn retry_policy(&self) -> RetryPolicy {
        RetryPolicy {
            max_attempts: self.config.max_retries.get(),
            base_delay: self.config.retry_delay,
            max_delay: MAX_BACKOFF,
        }
    }
}

/// The TLS settings that trust the certificate authorities in `path`.
fn tls_config(path: &Path) -> Result<Arc<ClientConfig>, Error> {
    let mut roots = RootCertStore::empty();
    for certificate in
        CertificateDer::pem_file_iter(path).map_err(|error| ca_file_error(path, error))?
    {
        let certificate = certificate.map_err(|error| ca_file_error(path, error))?;
        roots
            .add(certificate)
            .map_err(|error| ca_file_error(path, error))?;
    }
    if roots.is_empty() {
        return Err(ca_file_error(path, "it holds no PEM certificate"));
    }
    // This package enables both rustls crypto providers, and `ClientConfig::builder` panics
    // when it has to choose one.
    let config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|error| ca_file_error(path, error))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

fn ca_file_error(path: &Path, reason: impl Display) -> Error {
    Error::InitError(format!(
        "Cannot use tls_ca_file '{}': {reason}",
        path.display()
    ))
}

/// The driver only logs a warning for a preferred datacenter without nodes, and then every
/// write fails.
fn check_datacenter(cluster: &ClusterState, datacenter: &str) -> Result<(), Error> {
    let mut names: Vec<&str> = cluster
        .get_nodes_info()
        .iter()
        .filter_map(|node| node.datacenter.as_deref())
        .collect();
    if names.contains(&datacenter) {
        return Ok(());
    }
    names.sort_unstable();
    names.dedup();
    Err(Error::InitError(format!(
        "local_datacenter '{datacenter}' has no nodes. The cluster's datacenters: {}",
        names.join(", ")
    )))
}

/// A write that waits for more replicas than the keyspace has fails as unavailable on every
/// attempt, an error the sink retries. Without replicas in the local datacenter, `ScyllaDB`
/// also confirms `local_quorum` writes without waiting for any replica.
fn check_replicas(cluster: &ClusterState, config: &CassandraSinkConfig) -> Result<(), Error> {
    let keyspace = config.keyspace.as_str();
    let Some(metadata) = cluster.get_keyspace(keyspace) else {
        return Ok(());
    };
    if lacks_replicas(&metadata.strategy, config.consistency) {
        return Err(Error::InitError(format!(
            "keyspace '{keyspace}' has fewer replicas than consistency needs. \
             Lower consistency or add replicas to the keyspace."
        )));
    }
    if let Some(datacenter) = &config.local_datacenter
        && lacks_local_replicas(&metadata.strategy, datacenter, config.consistency)
    {
        return Err(Error::InitError(format!(
            "keyspace '{keyspace}' has no replicas in local_datacenter '{datacenter}'. \
             Writes at local_quorum or local_one need replicas there."
        )));
    }
    Ok(())
}

/// Whether `consistency` waits for more replicas than the keyspace has in all datacenters.
#[expect(
    clippy::match_same_arms,
    reason = "the `_` arm only catches variants added later"
)]
fn lacks_replicas(strategy: &Strategy, consistency: WriteConsistency) -> bool {
    let needed = match consistency {
        WriteConsistency::One => 1,
        WriteConsistency::Two => 2,
        WriteConsistency::Three => 3,
        // A share of the replicas that exist, a hint, or replicas of one datacenter.
        WriteConsistency::Any
        | WriteConsistency::Quorum
        | WriteConsistency::All
        | WriteConsistency::LocalQuorum
        | WriteConsistency::EachQuorum
        | WriteConsistency::LocalOne => return false,
    };
    match strategy {
        Strategy::SimpleStrategy { replication_factor } => *replication_factor < needed,
        Strategy::NetworkTopologyStrategy {
            datacenter_repfactors,
        } => datacenter_repfactors.values().sum::<usize>() < needed,
        // The driver parses no replication factor for these strategies.
        Strategy::LocalStrategy | Strategy::Other { .. } => false,
        _ => false,
    }
}

/// Whether `consistency` counts replicas in `datacenter`, and the keyspace has none there.
#[expect(
    clippy::match_same_arms,
    reason = "the `_` arm only catches variants added later"
)]
fn lacks_local_replicas(
    strategy: &Strategy,
    datacenter: &str,
    consistency: WriteConsistency,
) -> bool {
    match consistency {
        WriteConsistency::LocalQuorum | WriteConsistency::LocalOne => {}
        // Only the local levels need replicas in `local_datacenter`.
        WriteConsistency::Any
        | WriteConsistency::One
        | WriteConsistency::Two
        | WriteConsistency::Three
        | WriteConsistency::Quorum
        | WriteConsistency::All
        | WriteConsistency::EachQuorum => return false,
    }
    match strategy {
        Strategy::NetworkTopologyStrategy {
            datacenter_repfactors,
        } => datacenter_repfactors
            .get(datacenter)
            .is_none_or(|&replicas| replicas == 0),
        // These strategies set no replicas per datacenter.
        Strategy::SimpleStrategy { .. } | Strategy::LocalStrategy | Strategy::Other { .. } => false,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::time::Instant;

    #[test]
    fn given_missing_tls_ca_file_when_opening_should_fail_with_init_error() {
        let mut sink = unreachable_sink("tls_ca_file", json!("/nonexistent.pem"));

        let result = block_on(sink.open());

        assert!(
            matches!(&result, Err(Error::InitError(message)) if message.contains("tls_ca_file")),
            "{result:?}"
        );
    }

    #[test]
    fn given_unreachable_cluster_when_opening_should_retry_before_failing() {
        let retry_delay = Duration::from_millis(100);
        let mut sink = unreachable_sink("retry_delay", json!("100ms"));
        let started = Instant::now();

        let result = block_on(sink.open());

        assert!(matches!(result, Err(Error::InitError(_))), "{result:?}");
        assert!(
            started.elapsed() >= retry_delay,
            "open should wait between attempts"
        );
    }

    #[test]
    fn given_local_level_and_no_local_replicas_when_checking_should_lack_replicas() {
        let cases = [
            (
                network_topology(&[("dc1", 3)]),
                WriteConsistency::LocalQuorum,
            ),
            (
                network_topology(&[("dc1", 3), ("dc2", 0)]),
                WriteConsistency::LocalOne,
            ),
        ];

        for (strategy, consistency) in cases {
            let lacks = lacks_local_replicas(&strategy, "dc2", consistency);

            assert!(lacks, "{strategy:?} at {consistency:?}");
        }
    }

    #[test]
    fn given_local_replicas_or_no_local_level_when_checking_should_not_lack_replicas() {
        let cases = [
            (
                network_topology(&[("dc2", 3)]),
                WriteConsistency::LocalQuorum,
            ),
            (network_topology(&[("dc1", 3)]), WriteConsistency::Quorum),
            (
                Strategy::SimpleStrategy {
                    replication_factor: 3,
                },
                WriteConsistency::LocalOne,
            ),
        ];

        for (strategy, consistency) in cases {
            let lacks = lacks_local_replicas(&strategy, "dc2", consistency);

            assert!(!lacks, "{strategy:?} at {consistency:?}");
        }
    }

    #[test]
    fn given_level_above_replication_factor_when_checking_should_lack_replicas() {
        let cases = [
            (
                Strategy::SimpleStrategy {
                    replication_factor: 1,
                },
                WriteConsistency::Two,
            ),
            (
                network_topology(&[("dc1", 1), ("dc2", 1)]),
                WriteConsistency::Three,
            ),
        ];

        for (strategy, consistency) in cases {
            let lacks = lacks_replicas(&strategy, consistency);

            assert!(lacks, "{strategy:?} at {consistency:?}");
        }
    }

    #[test]
    fn given_enough_replicas_for_level_when_checking_should_not_lack_replicas() {
        let cases = [
            (
                Strategy::SimpleStrategy {
                    replication_factor: 3,
                },
                WriteConsistency::Three,
            ),
            (
                network_topology(&[("dc1", 2), ("dc2", 1)]),
                WriteConsistency::Three,
            ),
            (
                Strategy::SimpleStrategy {
                    replication_factor: 1,
                },
                WriteConsistency::Quorum,
            ),
        ];

        for (strategy, consistency) in cases {
            let lacks = lacks_replicas(&strategy, consistency);

            assert!(!lacks, "{strategy:?} at {consistency:?}");
        }
    }

    fn network_topology(replicas: &[(&str, usize)]) -> Strategy {
        Strategy::NetworkTopologyStrategy {
            datacenter_repfactors: replicas
                .iter()
                .map(|&(datacenter, count)| (datacenter.to_owned(), count))
                .collect(),
        }
    }

    /// A sink with one extra option, for a cluster that refuses every connection.
    fn unreachable_sink(key: &str, value: Value) -> CassandraSink {
        let mut config = json!({"hosts": ["127.0.0.1:1"], "keyspace": "iggy", "table": "readings"});
        config[key] = value;
        CassandraSink::new(
            1,
            serde_json::from_value(config).expect("valid test config"),
        )
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        tokio::runtime::Runtime::new()
            .expect("a Tokio runtime")
            .block_on(future)
    }
}
