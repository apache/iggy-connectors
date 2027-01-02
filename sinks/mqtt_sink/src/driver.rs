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

use iggy_connector_sdk::retry::retry_backoff;
use rumqttc_v4::tokio_rustls::rustls;
use rumqttc_v4::tokio_rustls::rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer},
};
use rumqttc_v4::{
    AsyncClient as Mqtt311Client, Broker as Mqtt311Broker,
    ConnectionError as Mqtt311ConnectionError, Event as Mqtt311Event,
    EventLoop as Mqtt311EventLoop, Incoming as Mqtt311Incoming, MqttOptions as Mqtt311Options,
    NetworkOptions as Mqtt311NetworkOptions, Outgoing as Mqtt311Outgoing,
    PublishNotice as Mqtt311PublishNotice, PublishOptions as Mqtt311PublishOptions,
    TlsConfiguration as Mqtt311TlsConfiguration, Transport as Mqtt311Transport,
};
use rumqttc_v5::{
    AsyncClient as Mqtt5Client, Broker as Mqtt5Broker, ConnectionError as Mqtt5ConnectionError,
    Event as Mqtt5Event, EventLoop as Mqtt5EventLoop, Incoming as Mqtt5Incoming,
    MqttOptions as Mqtt5Options, NetworkOptions as Mqtt5NetworkOptions, Outgoing as Mqtt5Outgoing,
    PublishNotice as Mqtt5PublishNotice, PublishNoticeError as Mqtt5PublishNoticeError,
    PublishOptions as Mqtt5PublishOptions, PublishResult as Mqtt5PublishResult,
    StateError as Mqtt5StateError,
    mqttbytes::v5::{
        ConnectReturnCode as Mqtt5ConnectReturnCode, DisconnectReasonCode, PubAckReason,
        PubCompReason, PubRecReason, PublishProperties,
    },
};
use rustls_native_certs::load_native_certs;
use rustls_pemfile::{certs, private_key};
use secrecy::ExposeSecret;
use std::{
    collections::{HashMap, VecDeque},
    fs,
    io::{BufReader, Cursor},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep_until, timeout, timeout_at},
};
use tracing::warn;

use crate::{
    DEFAULT_RETRY_DELAY, MqttProtocol, MqttSinkConfig, MqttTlsConfig,
    routing::{ExpiryStatus, PreparedPublication},
};

mod rumqttc {
    pub use rumqttc_v4::*;
    pub use rumqttc_v5 as v5;
}

pub struct MqttDriver {
    client: MqttClient,
    events: mpsc::Receiver<DriverEvent>,
    commands: mpsc::Sender<DriverCommand>,
    task: Option<JoinHandle<()>>,
}

pub struct PublishWindowError {
    pub(crate) error: iggy_connector_sdk::Error,
    pub(crate) retryable: bool,
    pub(crate) requires_clean: bool,
    pub(crate) requires_requeue: bool,
}

pub enum PublishWindowProgress {
    Complete,
    CompleteAfterDisconnect,
    Expired(usize),
    Reconnected {
        session_present: bool,
        max_packet_size: usize,
        replay_limit: Option<ReplayLimit>,
    },
}

#[derive(Clone, Copy)]
pub struct ReplayLimit {
    max_packet_id: u16,
    reserved_packet_ids: usize,
}

enum DriverEvent {
    ConnectionError(iggy_connector_sdk::Error),
    Reconnected {
        session_present: bool,
        max_packet_size: usize,
        replay_limit: Option<ReplayLimit>,
    },
    ExpiredPublication,
    Mqtt5PublishNotice {
        index: usize,
        notice: Mqtt5PublishNotice,
    },
    OutgoingPublish(u16),
    PubAck(u16),
    PubComp(u16),
    Mqtt5PubAck {
        packet_id: u16,
        reason: PubAckReason,
    },
    Mqtt5PubRec {
        packet_id: u16,
        reason: PubRecReason,
    },
    Mqtt5PubComp {
        packet_id: u16,
        reason: PubCompReason,
    },
    Other,
}

enum WindowEventWait {
    Until(Instant),
    AfterCleanup { pending_event: Option<DriverEvent> },
}

#[derive(Debug)]
enum PublishWindowFailure {
    BrokerRejected(String),
    TransientBrokerRejected(String),
    Protocol(String),
}

impl PublishWindowFailure {
    fn error(self) -> iggy_connector_sdk::Error {
        match self {
            Self::BrokerRejected(message) => iggy_connector_sdk::Error::CannotStoreData(message),
            Self::TransientBrokerRejected(message) => {
                iggy_connector_sdk::Error::Connection(message)
            }
            Self::Protocol(message) => iggy_connector_sdk::Error::Connection(message),
        }
    }

    const fn retryable(&self) -> bool {
        matches!(self, Self::TransientBrokerRejected(_))
    }
}

impl From<PublishWindowFailure> for PublishWindowError {
    fn from(error: PublishWindowFailure) -> Self {
        let retryable = error.retryable();
        Self {
            error: error.error(),
            retryable,
            requires_clean: false,
            requires_requeue: retryable,
        }
    }
}

type Mqtt5PublishCompletion =
    Pin<Box<dyn Future<Output = Result<Mqtt5PublishResult, Mqtt5PublishNoticeError>> + Send>>;

pub struct PublishWindowState {
    qos: rumqttc::QoS,
    flush_notices: Vec<Mqtt311PublishNotice>,
    mqtt5_completions: Vec<(usize, Mqtt5PublishCompletion)>,
    submitted_indexes: VecDeque<usize>,
    packet_to_index: HashMap<u16, usize>,
    awaiting_pubcomp: Vec<bool>,
    confirmed: Vec<bool>,
    rejected: Vec<Option<String>>,
    completed_count: usize,
}

impl PublishWindowState {
    pub(crate) fn new(length: usize, qos: rumqttc::QoS) -> Self {
        Self {
            qos,
            flush_notices: Vec::new(),
            mqtt5_completions: Vec::new(),
            submitted_indexes: VecDeque::with_capacity(length),
            packet_to_index: HashMap::with_capacity(length),
            awaiting_pubcomp: if qos == rumqttc::QoS::ExactlyOnce {
                vec![false; length]
            } else {
                Vec::new()
            },
            confirmed: vec![false; length],
            rejected: vec![None; length],
            completed_count: 0,
        }
    }

    const fn is_complete(&self) -> bool {
        self.completed_count == self.confirmed.len()
    }

    pub(crate) fn needs_publish(&self, index: usize) -> bool {
        !self.confirmed[index]
            && self.rejected[index].is_none()
            && !self.awaiting_pubcomp.get(index).copied().unwrap_or(false)
    }

    pub(crate) fn packet_ids_fit(&self, limit: ReplayLimit) -> bool {
        // A failed socket write can reserve a packet ID without emitting Outgoing::Publish.
        self.packet_to_index.len() >= limit.reserved_packet_ids
            && self
                .packet_to_index
                .keys()
                .all(|&id| id <= limit.max_packet_id)
    }

    fn submitted(&mut self, index: usize) {
        self.submitted_indexes.push_back(index);
    }

    fn track_mqtt5_publish(&mut self, index: usize, notice: Mqtt5PublishNotice) {
        self.mqtt5_completions
            .push((index, Box::pin(notice.wait_async())));
    }

    fn apply_ready_mqtt5_completions(&mut self) -> Result<(), PublishWindowFailure> {
        // A keepalive scan can commit an ACK before DISCONNECT clears the event queue.
        let mut completions = std::mem::take(&mut self.mqtt5_completions);
        let mut result = Ok(());
        let mut context = Context::from_waker(Waker::noop());
        completions.retain_mut(|(index, pending_completion)| {
            let poll = tokio::task::unconstrained(pending_completion.as_mut());
            match std::pin::pin!(poll).poll(&mut context) {
                Poll::Ready(Ok(completion)) => {
                    if let Err(error) = self.apply_mqtt5_completion(*index, completion)
                        && result.is_ok()
                    {
                        result = Err(error);
                    }
                    false
                }
                Poll::Ready(Err(_)) => false,
                Poll::Pending => true,
            }
        });
        self.mqtt5_completions = completions;
        result
    }

    fn apply_mqtt5_completion(
        &mut self,
        index: usize,
        completion: Mqtt5PublishResult,
    ) -> Result<(), PublishWindowFailure> {
        let (packet_id, event) = match completion {
            Mqtt5PublishResult::Qos1(ack) => (
                ack.pkid,
                DriverEvent::Mqtt5PubAck {
                    packet_id: ack.pkid,
                    reason: ack.reason,
                },
            ),
            Mqtt5PublishResult::Qos2Completed(comp) => (
                comp.pkid,
                DriverEvent::Mqtt5PubComp {
                    packet_id: comp.pkid,
                    reason: comp.reason,
                },
            ),
            Mqtt5PublishResult::Qos2PubRecRejected(rec) => (
                rec.pkid,
                DriverEvent::Mqtt5PubRec {
                    packet_id: rec.pkid,
                    reason: rec.reason,
                },
            ),
            Mqtt5PublishResult::Qos0Flushed => return Ok(()),
        };
        if self.packet_to_index.get(&packet_id) == Some(&index) {
            self.apply(&event)?;
        }
        Ok(())
    }

    fn confirm(&mut self, index: usize) {
        if !self.confirmed[index] && self.rejected[index].is_none() {
            self.confirmed[index] = true;
            self.completed_count += 1;
        }
    }

    fn reject(&mut self, index: usize, message: String) {
        if !self.confirmed[index] && self.rejected[index].is_none() {
            self.rejected[index] = Some(message);
            self.completed_count += 1;
        }
    }

    fn apply(&mut self, event: &DriverEvent) -> Result<(), PublishWindowFailure> {
        match *event {
            DriverEvent::OutgoingPublish(packet_id) => {
                if self.packet_to_index.contains_key(&packet_id) {
                    return Ok(());
                }
                let Some(index) = self.submitted_indexes.pop_front() else {
                    return Err(PublishWindowFailure::Protocol(
                        "received an unexpected MQTT publish packet".to_string(),
                    ));
                };
                if self.qos == rumqttc::QoS::AtMostOnce {
                    self.confirm(index);
                } else {
                    let _: Option<usize> = self.packet_to_index.insert(packet_id, index);
                }
            }
            DriverEvent::PubAck(packet_id) if self.qos == rumqttc::QoS::AtLeastOnce => {
                if let Some(index) = self.packet_to_index.remove(&packet_id) {
                    self.confirm(index);
                }
            }
            DriverEvent::PubComp(packet_id) if self.qos == rumqttc::QoS::ExactlyOnce => {
                if let Some(index) = self.packet_to_index.remove(&packet_id) {
                    self.confirm(index);
                }
            }
            DriverEvent::Mqtt5PubAck { packet_id, reason }
                if self.qos == rumqttc::QoS::AtLeastOnce =>
            {
                if let Some(index) = self.packet_to_index.remove(&packet_id) {
                    if matches!(
                        reason,
                        PubAckReason::Success | PubAckReason::NoMatchingSubscribers
                    ) {
                        self.confirm(index);
                    } else {
                        match mqtt5_puback_rejection(packet_id, reason) {
                            PublishWindowFailure::BrokerRejected(message) => {
                                self.reject(index, message);
                            }
                            error @ (PublishWindowFailure::TransientBrokerRejected(_)
                            | PublishWindowFailure::Protocol(_)) => return Err(error),
                        }
                    }
                }
            }
            DriverEvent::Mqtt5PubRec { packet_id, reason }
                if self.qos == rumqttc::QoS::ExactlyOnce =>
            {
                if matches!(
                    reason,
                    PubRecReason::Success | PubRecReason::NoMatchingSubscribers
                ) {
                    if let Some(&index) = self.packet_to_index.get(&packet_id) {
                        self.awaiting_pubcomp[index] = true;
                    }
                } else if let Some(index) = self.packet_to_index.remove(&packet_id) {
                    match mqtt5_pubrec_rejection(packet_id, reason) {
                        PublishWindowFailure::BrokerRejected(message) => {
                            self.reject(index, message);
                        }
                        error @ (PublishWindowFailure::TransientBrokerRejected(_)
                        | PublishWindowFailure::Protocol(_)) => return Err(error),
                    }
                }
            }
            DriverEvent::Mqtt5PubComp { packet_id, reason }
                if self.qos == rumqttc::QoS::ExactlyOnce =>
            {
                if let Some(index) = self.packet_to_index.remove(&packet_id) {
                    match reason {
                        PubCompReason::Success => self.confirm(index),
                        PubCompReason::PacketIdentifierNotFound => {
                            return Err(PublishWindowFailure::TransientBrokerRejected(format!(
                                "MQTT 5 PUBCOMP rejected packet ID {packet_id}: {reason:?}"
                            )));
                        }
                    }
                }
            }
            DriverEvent::ConnectionError(_)
            | DriverEvent::Reconnected { .. }
            | DriverEvent::ExpiredPublication
            | DriverEvent::Mqtt5PublishNotice { .. }
            | DriverEvent::PubAck(_)
            | DriverEvent::PubComp(_)
            | DriverEvent::Mqtt5PubAck { .. }
            | DriverEvent::Mqtt5PubRec { .. }
            | DriverEvent::Mqtt5PubComp { .. }
            | DriverEvent::Other => {}
        }
        Ok(())
    }

    pub(crate) fn confirmed_indexes(&self) -> impl Iterator<Item = usize> + '_ {
        self.confirmed
            .iter()
            .enumerate()
            .filter_map(|(index, confirmed)| confirmed.then_some(index))
    }

    pub(crate) fn rejected_publications(&self) -> impl Iterator<Item = (usize, &str)> {
        self.rejected
            .iter()
            .enumerate()
            .filter_map(|(index, rejection)| rejection.as_deref().map(|message| (index, message)))
    }
}

enum MqttConnection {
    Mqtt311 {
        client: Mqtt311Client,
        event_loop: Box<Mqtt311EventLoop>,
    },
    Mqtt5 {
        client: Mqtt5Client,
        event_loop: Box<Mqtt5EventLoop>,
    },
}

pub type TlsClientConfig = Arc<ClientConfig>;

pub struct MqttDriverConnectOptions<'a> {
    pub(crate) id: u32,
    pub(crate) config: &'a MqttSinkConfig,
    pub(crate) host: &'a str,
    pub(crate) port: u16,
    pub(crate) tls_config: Option<TlsClientConfig>,
    pub(crate) client_id: String,
    pub(crate) keep_alive: u16,
    pub(crate) publish_timeout: Duration,
    pub(crate) request_capacity: usize,
    pub(crate) max_in_flight: u16,
    pub(crate) max_packet_size: usize,
    pub(crate) retry_delay: Duration,
    pub(crate) max_retry_delay: Duration,
}

#[derive(Clone)]
enum MqttClient {
    Mqtt311(Mqtt311Client),
    Mqtt5(Mqtt5Client),
}

enum DriverCommand {
    Clean {
        pending_event_sender: Option<oneshot::Sender<Option<DriverEvent>>>,
    },
    ResumeReplay,
    Retry {
        delay: Duration,
        result_sender: oneshot::Sender<()>,
    },
    BeginBatch {
        result_sender: oneshot::Sender<Result<usize, iggy_connector_sdk::Error>>,
    },
    PublishWindow(PendingPublishWindow),
    EndBatch {
        result_sender: oneshot::Sender<()>,
    },
    Shutdown {
        disconnect_timeout: Duration,
        result_sender: oneshot::Sender<Result<(), iggy_connector_sdk::Error>>,
    },
}

struct PendingPublishWindow {
    publications: Arc<[PreparedPublication]>,
    indices: VecDeque<(usize, usize)>,
}

impl PendingPublishWindow {
    async fn enqueue_when_ready(
        &mut self,
        client: &Mqtt5Client,
        event_loop: &Mqtt5EventLoop,
        qos: u8,
        retain: bool,
        event_sender: &mpsc::Sender<DriverEvent>,
    ) -> Result<Option<DriverEvent>, iggy_connector_sdk::Error> {
        if self.indices.is_empty() || !event_loop.state.events.is_empty() {
            return Ok(None);
        }

        let diagnostics = event_loop.diagnostics();
        // Admit only a request that can be written without waiting for an ACK.
        if !diagnostics.connected
            || diagnostics.queues.pending_len != 0
            || diagnostics.queues.requests_rx_len != 0
            || (qos != 0
                && (diagnostics.outbound.publish_window_full
                    || diagnostics.outbound.collision
                    || diagnostics.outbound.packet_identifiers_in_use
                        >= usize::from(diagnostics.outbound.max_inflight)))
        {
            return Ok(None);
        }

        // Wait for notice capacity before calculating expiry so the notice cannot stall polling.
        let notice_permit = if qos == 0 {
            None
        } else {
            Some(event_sender.reserve().await.map_err(|_| {
                iggy_connector_sdk::Error::Connection("MQTT event channel closed".to_string())
            })?)
        };
        let Some((index, publication_index)) = self.indices.pop_front() else {
            return Ok(None);
        };
        let publication = &self.publications[publication_index];
        let remaining_expiry = match publication.remaining_expiry() {
            ExpiryStatus::NoExpiry => None,
            ExpiryStatus::ExpiresIn(seconds) => Some(seconds),
            ExpiryStatus::Expired => return Ok(Some(DriverEvent::ExpiredPublication)),
        };
        let qos = rumqttc_v5::mqttbytes::qos(qos)
            .map_err(|error| iggy_connector_sdk::Error::InvalidConfigValue(error.to_string()))?;
        let mut options = Mqtt5PublishOptions::new(qos).retain(retain);
        if let Some(mut properties) = publication.properties.clone() {
            properties.message_expiry_interval = remaining_expiry;
            options = options.properties(properties);
        }
        let topic = publication.topic.as_str();
        let payload = publication.payload.clone();
        match notice_permit {
            Some(permit) => client
                .try_publish_tracked(topic, payload, options)
                .map(|notice| permit.send(DriverEvent::Mqtt5PublishNotice { index, notice })),
            None => client.try_publish(topic, payload, options),
        }
        .map(|()| None)
        .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string()))
    }
}

struct MqttEventLoopTask {
    connection: MqttConnection,
    id: u32,
    qos: u8,
    retain: bool,
    configured_max_packet_size: usize,
    max_packet_size: usize,
    event_sender: mpsc::Sender<DriverEvent>,
    commands: mpsc::Receiver<DriverCommand>,
    retry_delay: Duration,
    max_retry_delay: Duration,
}

impl std::fmt::Debug for MqttConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MqttConnection")
            .field("protocol", &self.protocol())
            .finish_non_exhaustive()
    }
}

impl MqttConnection {
    const fn protocol(&self) -> MqttProtocol {
        match self {
            Self::Mqtt311 { .. } => MqttProtocol::Mqtt311,
            Self::Mqtt5 { .. } => MqttProtocol::Mqtt5,
        }
    }

    fn client(&self) -> MqttClient {
        match self {
            Self::Mqtt311 { client, .. } => MqttClient::Mqtt311(client.clone()),
            Self::Mqtt5 { client, .. } => MqttClient::Mqtt5(client.clone()),
        }
    }

    fn clean_if_connected(&mut self) {
        // Poll errors can already have queued PUBREL for replay. Cleaning again
        // would erase the packet ID markers for those queued releases.
        match self {
            Self::Mqtt311 { event_loop, .. } if event_loop.diagnostics().connected => {
                event_loop.clean();
            }
            Self::Mqtt5 { event_loop, .. } if event_loop.diagnostics().connected => {
                event_loop.clean();
            }
            Self::Mqtt311 { .. } | Self::Mqtt5 { .. } => {}
        }
    }

    async fn disconnect(
        &mut self,
        disconnect_timeout: Duration,
    ) -> Result<(), iggy_connector_sdk::Error> {
        let connected = match self {
            Self::Mqtt311 { event_loop, .. } => event_loop.diagnostics().connected,
            Self::Mqtt5 { event_loop, .. } => event_loop.diagnostics().connected,
        };
        if !connected {
            // Polling a disconnected event loop would start a new connection.
            return Ok(());
        }

        match self {
            Self::Mqtt311 { client, .. } => client
                .disconnect()
                .await
                .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string()))?,
            Self::Mqtt5 { client, .. } => client
                .disconnect()
                .await
                .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string()))?,
        }

        let protocol = match self {
            Self::Mqtt311 { .. } => "MQTT 3.1.1",
            Self::Mqtt5 { .. } => "MQTT 5",
        };
        timeout(disconnect_timeout, async {
            loop {
                let sent = match self {
                    Self::Mqtt311 { event_loop, .. } => event_loop
                        .poll()
                        .await
                        .map(|event| {
                            matches!(event, Mqtt311Event::Outgoing(Mqtt311Outgoing::Disconnect))
                        })
                        .map_err(|error| {
                            iggy_connector_sdk::Error::Connection(error.to_string())
                        })?,
                    Self::Mqtt5 { event_loop, .. } => event_loop
                        .poll()
                        .await
                        .map(|event| {
                            matches!(event, Mqtt5Event::Outgoing(Mqtt5Outgoing::Disconnect))
                        })
                        .map_err(|error| {
                            iggy_connector_sdk::Error::Connection(error.to_string())
                        })?,
                };
                if sent {
                    return Ok(());
                }
            }
        })
        .await
        .map_err(|_| {
            iggy_connector_sdk::Error::Connection(format!(
                "timed out waiting for {protocol} DISCONNECT to flush"
            ))
        })?
    }
}

impl std::fmt::Debug for MqttDriver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MqttDriver")
            .field("protocol", &self.client.protocol())
            .finish_non_exhaustive()
    }
}

impl MqttClient {
    const fn protocol(&self) -> MqttProtocol {
        match self {
            Self::Mqtt311(_) => MqttProtocol::Mqtt311,
            Self::Mqtt5(_) => MqttProtocol::Mqtt5,
        }
    }
}

impl Drop for MqttDriver {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl MqttDriver {
    #[expect(
        clippy::too_many_lines,
        reason = "Keep protocol setup and the initial handshake together"
    )]
    pub(crate) async fn connect(
        connect_options: MqttDriverConnectOptions<'_>,
    ) -> Result<Self, iggy_connector_sdk::Error> {
        let MqttDriverConnectOptions {
            id,
            config,
            host,
            port,
            tls_config,
            client_id,
            keep_alive,
            publish_timeout,
            request_capacity,
            max_in_flight,
            max_packet_size,
            retry_delay,
            max_retry_delay,
        } = connect_options;
        let configured_max_packet_size = max_packet_size;

        // rumqttc uses the broker host for both TLS verification and TCP dialing.
        let ipv6_tls_host = tls_config
            .as_ref()
            .and_then(|_| host.strip_prefix('[')?.strip_suffix(']'));
        let ipv6_socket_connector = ipv6_tls_host.map(|_| {
            let socket_address = format!("{host}:{port}");
            move |_, network_options| {
                rumqttc_v4::default_socket_connect(socket_address.clone(), network_options)
            }
        });
        let host = ipv6_tls_host.unwrap_or(host);

        // Each publish is queued separately, so avoid Nagle delaying the rest of a window.
        let (connection, broker_max_packet_size) = match config.protocol {
            MqttProtocol::Mqtt311 => {
                let mut options = Mqtt311Options::new(client_id, Mqtt311Broker::tcp(host, port));
                let incoming_packet_limit = options.max_packet_size();
                let mut network_options = Mqtt311NetworkOptions::new();
                network_options.set_tcp_nodelay(true);
                let connection_timeout_secs = publish_timeout
                    .as_secs()
                    .saturating_add(u64::from(publish_timeout.subsec_nanos() != 0));
                let _: &mut _ = network_options.set_connection_timeout(connection_timeout_secs);
                // The codec's outgoing limit also covers CONNECT. The sink checks PUBLISH sizes separately.
                let _: &mut _ = options
                    .set_keep_alive(keep_alive)
                    .set_request_channel_capacity(request_capacity)
                    .set_inflight(max_in_flight)
                    .set_max_packet_size(incoming_packet_limit, usize::MAX)
                    .set_clean_session(true);
                if let (Some(username), Some(password)) =
                    (config.username.as_deref(), config.password.as_ref())
                {
                    let _: &mut _ =
                        options.set_credentials(username, password.expose_secret().to_string());
                }
                if let Some(transport) = tls_config.as_ref().map(tls_transport_v4) {
                    let _: &mut _ = options.set_transport(transport);
                }
                if let Some(connector) = ipv6_socket_connector {
                    let _: &mut _ = options.set_socket_connector(connector);
                }
                let (client, mut event_loop) = Mqtt311Client::builder(options.clone())
                    .try_build()
                    .map_err(|error| {
                        iggy_connector_sdk::Error::InvalidConfigValue(error.to_string())
                    })?;
                let _: &mut _ = event_loop.set_network_options(network_options.clone());
                wait_for_connack_mqtt311(&mut event_loop, id, publish_timeout).await?;
                let mut connection = MqttConnection::Mqtt311 {
                    client,
                    event_loop: Box::new(event_loop),
                };
                if !config.clean_start {
                    connection.disconnect(publish_timeout).await?;
                    drop(connection);
                    let _: &mut _ = options.set_clean_session(false);
                    let (session_client, mut session_event_loop) = Mqtt311Client::builder(options)
                        .try_build()
                        .map_err(|error| {
                            iggy_connector_sdk::Error::InvalidConfigValue(error.to_string())
                        })?;
                    let _: &mut _ = session_event_loop.set_network_options(network_options);
                    wait_for_connack_mqtt311(&mut session_event_loop, id, publish_timeout).await?;
                    connection = MqttConnection::Mqtt311 {
                        client: session_client,
                        event_loop: Box::new(session_event_loop),
                    };
                }
                (connection, None)
            }
            MqttProtocol::Mqtt5 => {
                let mut options = Mqtt5Options::new(client_id, Mqtt5Broker::tcp(host, port));
                let mut network_options = Mqtt5NetworkOptions::new();
                network_options.set_tcp_nodelay(true);
                let _: &mut _ = options.set_network_options(network_options);
                let _: &mut _ = options
                    .set_connect_timeout(publish_timeout)
                    .set_keep_alive(keep_alive)
                    .set_request_channel_capacity(request_capacity)
                    // A DISCONNECT in the same read batch can discard a queued PUBACK.
                    .set_read_batch_size(1)
                    .set_outgoing_inflight_upper_limit(max_in_flight)
                    .set_clean_start(true)
                    .set_session_expiry_interval(config.session_expiry_interval);
                if let (Some(username), Some(password)) =
                    (config.username.as_deref(), config.password.as_ref())
                {
                    let _: &mut _ =
                        options.set_credentials(username, password.expose_secret().to_string());
                }
                if let Some(transport) = tls_config.as_ref().map(tls_transport_v5) {
                    let _: &mut _ = options.set_transport(transport);
                }
                if let Some(connector) = ipv6_socket_connector {
                    let _: &mut _ = options.set_socket_connector(connector);
                }
                let (client, mut event_loop) =
                    Mqtt5Client::builder(options).try_build().map_err(|error| {
                        iggy_connector_sdk::Error::InvalidConfigValue(error.to_string())
                    })?;
                let broker_max_packet_size = wait_for_connack(
                    ConnAckEventLoop::Mqtt5 {
                        event_loop: &mut event_loop,
                        qos: config.qos,
                        retain: config.retain,
                    },
                    id,
                    publish_timeout,
                )
                .await?;
                let _: &mut _ = event_loop.options.set_clean_start(config.clean_start);
                (
                    MqttConnection::Mqtt5 {
                        client,
                        event_loop: Box::new(event_loop),
                    },
                    broker_max_packet_size,
                )
            }
        };

        let max_packet_size = match config.protocol {
            MqttProtocol::Mqtt311 => max_packet_size,
            MqttProtocol::Mqtt5 => broker_max_packet_size
                .map_or(max_packet_size, |size| max_packet_size.min(size as usize)),
        };
        let client = connection.client();
        let (event_sender, events) = mpsc::channel(request_capacity);
        let (commands, command_receiver) = mpsc::channel(2);
        let task = tokio::spawn(
            MqttEventLoopTask {
                connection,
                id,
                qos: config.qos,
                retain: config.retain,
                configured_max_packet_size,
                max_packet_size,
                event_sender,
                commands: command_receiver,
                retry_delay,
                max_retry_delay,
            }
            .run(),
        );
        Ok(Self {
            client,
            events,
            commands,
            task: Some(task),
        })
    }

    pub(crate) async fn enqueue_window(
        &self,
        publications: &Arc<[PreparedPublication]>,
        indices: &[usize],
        qos: rumqttc::QoS,
        retain: bool,
        state: &mut PublishWindowState,
    ) -> Result<(), iggy_connector_sdk::Error> {
        if let MqttClient::Mqtt311(client) = &self.client
            && qos == rumqttc::QoS::AtMostOnce
        {
            state.flush_notices.reserve_exact(indices.len());
            for &index in indices {
                let publication = &publications[index];
                let notice = client
                    .publish_tracked(
                        publication.topic.as_str(),
                        publication.payload.clone(),
                        Mqtt311PublishOptions::new(qos).retain(retain),
                    )
                    .await
                    .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string()))?;
                state.flush_notices.push(notice);
            }
            return Ok(());
        }

        if indices
            .iter()
            .any(|&index| publications[index].expiry_deadline.is_some())
        {
            // Keep the whole window in order while the event loop waits for send capacity.
            let window = PendingPublishWindow {
                publications: Arc::clone(publications),
                indices: indices.iter().copied().enumerate().collect(),
            };
            self.commands
                .send(DriverCommand::PublishWindow(window))
                .await
                .map_err(|_| {
                    iggy_connector_sdk::Error::Connection(
                        "MQTT event loop stopped before it could publish the window".to_string(),
                    )
                })?;
            state.submitted_indexes.extend(0..indices.len());
            return Ok(());
        }

        for (index, &publication_index) in indices.iter().enumerate() {
            if let Some(notice) = self
                .enqueue_publication(&publications[publication_index], qos, retain)
                .await?
            {
                state.track_mqtt5_publish(index, notice);
            }
            // AsyncClient queues requests in order but does not return packet
            // identifiers. The matching Outgoing::Publish event uses this order.
            state.submitted(index);
        }
        Ok(())
    }

    pub(crate) async fn drive_window(
        &mut self,
        state: &mut PublishWindowState,
        deadline: Instant,
    ) -> Result<PublishWindowProgress, PublishWindowError> {
        if !state.flush_notices.is_empty() {
            return self.drive_flush_notices(state, deadline).await;
        }
        self.drive_window_events(state, WindowEventWait::Until(deadline))
            .await
    }

    pub(crate) fn is_mqtt5_qos2_window(&self, state: &PublishWindowState) -> bool {
        matches!(self.client, MqttClient::Mqtt5(_)) && state.qos == rumqttc::QoS::ExactlyOnce
    }

    pub(crate) async fn clean_timed_out_window(
        &mut self,
        state: &mut PublishWindowState,
    ) -> Result<PublishWindowProgress, PublishWindowError> {
        let (sender, receiver) = oneshot::channel();
        if self
            .commands
            .send(DriverCommand::Clean {
                pending_event_sender: Some(sender),
            })
            .await
            .is_ok()
            && let Ok(pending_event) = receiver.await
        {
            return self
                .drive_window_events(state, WindowEventWait::AfterCleanup { pending_event })
                .await;
        }
        state.apply_ready_mqtt5_completions()?;
        if state.is_complete() {
            return Ok(PublishWindowProgress::Complete);
        }
        Err(PublishWindowError {
            error: iggy_connector_sdk::Error::Connection(
                "MQTT event loop stopped before it could reconnect".to_string(),
            ),
            retryable: false,
            requires_clean: false,
            requires_requeue: false,
        })
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep deadline and cleanup events in the same window state machine"
    )]
    async fn drive_window_events(
        &mut self,
        state: &mut PublishWindowState,
        wait: WindowEventWait,
    ) -> Result<PublishWindowProgress, PublishWindowError> {
        let (deadline, pending_event, cleaned) = match wait {
            WindowEventWait::Until(deadline) => (deadline, None, false),
            WindowEventWait::AfterCleanup { pending_event } => {
                (Instant::now(), pending_event, true)
            }
        };
        let mut pending_event = pending_event;
        let mut ready_events = cleaned.then(|| self.events.len());

        // rumqttc discards MQTT 5 QoS 0 completions on disconnect and does not replay the packets.
        let requires_requeue = state.qos == rumqttc::QoS::AtMostOnce;
        let reconcile_timeout = self.is_mqtt5_qos2_window(state);
        let deadline_timer = sleep_until(deadline.into());
        tokio::pin!(deadline_timer);

        while !state.is_complete() {
            let event = if let Some(remaining) = &mut ready_events {
                if *remaining > 0 {
                    *remaining -= 1;
                    self.events.try_recv().ok()
                } else {
                    pending_event.take()
                }
            } else {
                tokio::select! {
                    biased;
                    () = &mut deadline_timer => {
                        if reconcile_timeout {
                            // Bound the drain in case the broker keeps sending events.
                            ready_events = Some(self.events.len());
                            continue;
                        }
                        None
                    }
                    event = self.events.recv() => {
                        if event.is_none() {
                            return Err(PublishWindowError {
                                error: iggy_connector_sdk::Error::Connection(
                                    "MQTT event loop stopped unexpectedly".to_string(),
                                ),
                                retryable: true,
                                requires_clean: false,
                                requires_requeue,
                            });
                        }
                        event
                    }
                }
            };

            let Some(event) = event else {
                if reconcile_timeout {
                    state.apply_ready_mqtt5_completions()?;
                    if state.is_complete() {
                        return Ok(PublishWindowProgress::Complete);
                    }
                }
                return Err(PublishWindowError {
                    error: iggy_connector_sdk::Error::Connection(
                        "timed out waiting for MQTT publication acknowledgements".to_string(),
                    ),
                    retryable: true,
                    requires_clean: !cleaned && !requires_requeue,
                    requires_requeue,
                });
            };

            let event = match event {
                DriverEvent::ConnectionError(error) => {
                    state.apply_ready_mqtt5_completions()?;
                    let retryable = matches!(error, iggy_connector_sdk::Error::Connection(_));
                    if retryable && state.is_complete() {
                        return Ok(PublishWindowProgress::CompleteAfterDisconnect);
                    }
                    return Err(PublishWindowError {
                        retryable,
                        error,
                        requires_clean: false,
                        requires_requeue,
                    });
                }
                DriverEvent::Reconnected {
                    session_present,
                    max_packet_size,
                    replay_limit,
                } => {
                    if cleaned {
                        continue;
                    }
                    return Ok(PublishWindowProgress::Reconnected {
                        session_present,
                        max_packet_size,
                        replay_limit,
                    });
                }
                DriverEvent::ExpiredPublication => {
                    let Some(index) = state.submitted_indexes.pop_front() else {
                        return Err(PublishWindowError {
                            error: iggy_connector_sdk::Error::Connection(
                                "received an unexpected MQTT publication expiry".to_string(),
                            ),
                            retryable: false,
                            requires_clean: false,
                            requires_requeue: false,
                        });
                    };
                    state.confirm(index);
                    return Ok(PublishWindowProgress::Expired(index));
                }
                DriverEvent::Mqtt5PublishNotice { index, notice } => {
                    state.track_mqtt5_publish(index, notice);
                    continue;
                }
                event @ (DriverEvent::OutgoingPublish(_)
                | DriverEvent::PubAck(_)
                | DriverEvent::PubComp(_)
                | DriverEvent::Mqtt5PubAck { .. }
                | DriverEvent::Mqtt5PubRec { .. }
                | DriverEvent::Mqtt5PubComp { .. }
                | DriverEvent::Other) => event,
            };

            state.apply(&event)?;
        }

        Ok(PublishWindowProgress::Complete)
    }

    async fn drive_flush_notices(
        &mut self,
        state: &mut PublishWindowState,
        deadline: Instant,
    ) -> Result<PublishWindowProgress, PublishWindowError> {
        let flushes = async {
            for (index, notice) in std::mem::take(&mut state.flush_notices)
                .into_iter()
                .enumerate()
            {
                notice
                    .wait_completion_async()
                    .await
                    .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string()))?;
                state.confirm(index);
            }
            Ok(PublishWindowProgress::Complete)
        };
        let connection_error = async {
            while let Some(event) = self.events.recv().await {
                if let DriverEvent::ConnectionError(error) = event {
                    return error;
                }
            }
            iggy_connector_sdk::Error::Connection(
                "MQTT event loop stopped unexpectedly".to_string(),
            )
        };
        let error = tokio::select! {
            biased;
            () = sleep_until(deadline.into()) => iggy_connector_sdk::Error::Connection(
                "timed out waiting for MQTT 3.1.1 publication flushes".to_string(),
            ),
            result = flushes => match result {
                Ok(progress) => return Ok(progress),
                Err(error) => error,
            },
            error = connection_error => error,
        };
        Err(PublishWindowError {
            retryable: matches!(error, iggy_connector_sdk::Error::Connection(_)),
            error,
            requires_clean: false,
            // QoS 0 packets that fail to flush are not replayed by rumqttc.
            requires_requeue: true,
        })
    }

    pub(crate) async fn clean(&self) -> Result<(), iggy_connector_sdk::Error> {
        self.commands
            .send(DriverCommand::Clean {
                pending_event_sender: None,
            })
            .await
            .map_err(|_| {
                iggy_connector_sdk::Error::Connection(
                    "MQTT event loop stopped before it could reconnect".to_string(),
                )
            })
    }

    pub(crate) async fn resume_replay(&self) -> Result<(), iggy_connector_sdk::Error> {
        self.commands
            .send(DriverCommand::ResumeReplay)
            .await
            .map_err(|_| {
                iggy_connector_sdk::Error::Connection(
                    "MQTT event loop stopped before it could replay publications".to_string(),
                )
            })
    }

    pub(crate) async fn retry(&self, delay: Duration) -> Result<(), iggy_connector_sdk::Error> {
        let (result_sender, result_receiver) = oneshot::channel();
        self.commands
            .send(DriverCommand::Retry {
                delay,
                result_sender,
            })
            .await
            .map_err(|_| {
                iggy_connector_sdk::Error::Connection(
                    "MQTT event loop stopped before retry".to_string(),
                )
            })?;
        result_receiver.await.map_err(|_| {
            iggy_connector_sdk::Error::Connection(
                "MQTT event loop stopped before retry".to_string(),
            )
        })
    }

    pub(crate) async fn begin_batch(&mut self) -> Result<usize, iggy_connector_sdk::Error> {
        discard_queued_events(&mut self.events);
        let (result_sender, result_receiver) = oneshot::channel();
        self.commands
            .send(DriverCommand::BeginBatch { result_sender })
            .await
            .map_err(|_| {
                iggy_connector_sdk::Error::Connection(
                    "MQTT event loop stopped before it could start the batch".to_string(),
                )
            })?;
        result_receiver.await.map_err(|_| {
            iggy_connector_sdk::Error::Connection(
                "MQTT event loop stopped before it could start the batch".to_string(),
            )
        })?
    }

    pub(crate) async fn end_batch(&self) -> Result<(), iggy_connector_sdk::Error> {
        let (result_sender, result_receiver) = oneshot::channel();
        self.commands
            .send(DriverCommand::EndBatch { result_sender })
            .await
            .map_err(|_| {
                iggy_connector_sdk::Error::Connection(
                    "MQTT event loop stopped before the batch ended".to_string(),
                )
            })?;
        result_receiver.await.map_err(|_| {
            iggy_connector_sdk::Error::Connection(
                "MQTT event loop stopped before the batch ended".to_string(),
            )
        })
    }

    async fn enqueue_publication(
        &self,
        publication: &PreparedPublication,
        qos: rumqttc::QoS,
        retain: bool,
    ) -> Result<Option<Mqtt5PublishNotice>, iggy_connector_sdk::Error> {
        match &self.client {
            MqttClient::Mqtt311(client) => client
                .publish(
                    publication.topic.as_str(),
                    publication.payload.clone(),
                    Mqtt311PublishOptions::new(qos).retain(retain),
                )
                .await
                .map(|()| None)
                .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string())),
            MqttClient::Mqtt5(client) => {
                let mut options = Mqtt5PublishOptions::new(mqtt5_qos(qos)).retain(retain);
                if let Some(properties) = publication.properties.clone() {
                    options = options.properties(properties);
                }
                let topic = publication.topic.as_str();
                let payload = publication.payload.clone();
                if qos == rumqttc::QoS::AtMostOnce {
                    client.publish(topic, payload, options).await.map(|()| None)
                } else {
                    client
                        .publish_tracked(topic, payload, options)
                        .await
                        .map(Some)
                }
                .map_err(|error| iggy_connector_sdk::Error::Connection(error.to_string()))
            }
        }
    }

    pub(crate) async fn disconnect(
        &mut self,
        disconnect_timeout: Duration,
    ) -> Result<(), iggy_connector_sdk::Error> {
        let deadline = tokio::time::Instant::now()
            .checked_add(disconnect_timeout)
            .ok_or_else(|| {
                iggy_connector_sdk::Error::InvalidConfigValue(
                    "shutdown_timeout is too large".to_string(),
                )
            })?;
        let (result_sender, result_receiver) = oneshot::channel();
        let result = match timeout_at(
            deadline,
            self.commands.send(DriverCommand::Shutdown {
                disconnect_timeout,
                result_sender,
            }),
        )
        .await
        {
            Ok(Ok(())) => match timeout_at(deadline, result_receiver).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(iggy_connector_sdk::Error::Connection(
                    "MQTT event loop stopped before disconnect completed".to_string(),
                )),
                Err(_) => Err(iggy_connector_sdk::Error::Connection(
                    "timed out shutting down MQTT event loop".to_string(),
                )),
            },
            Ok(Err(_)) => Err(iggy_connector_sdk::Error::Connection(
                "MQTT event loop stopped before disconnect started".to_string(),
            )),
            Err(_) => Err(iggy_connector_sdk::Error::Connection(
                "timed out shutting down MQTT event loop".to_string(),
            )),
        };

        if let Some(mut task) = self.task.take() {
            match timeout_at(deadline, &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    if result.is_ok() {
                        return Err(iggy_connector_sdk::Error::Connection(format!(
                            "MQTT event loop task failed during shutdown: {error}"
                        )));
                    }
                }
                Err(_) => {
                    task.abort();
                    drop(task.await);
                }
            }
        }
        result
    }
}

impl MqttEventLoopTask {
    #[expect(
        clippy::too_many_lines,
        reason = "Keep event loop branches next to their shared state"
    )]
    async fn run(mut self) {
        let mut pending_event = None;
        let mut publish_window: Option<PendingPublishWindow> = None;
        let mut batch_active = false;
        let mut connected = true;
        let mut batch_start_result = None;
        let mut paused = false;
        let mut idle_connection_error_logged = false;
        let mut idle_connection_retries = 0_u32;
        let mut permanent_connection_error = None;
        let mut retry_at = None;
        let mut retry_result: Option<oneshot::Sender<()>> = None;
        loop {
            let previous_packet_limit = self.max_packet_size;
            tokio::select! {
                biased;
                command = self.commands.recv() => match command {
                    Some(DriverCommand::Clean { pending_event_sender }) => {
                        self.connection.clean_if_connected();
                        connected = false;
                        paused = true;
                        if let Some(sender) = pending_event_sender {
                            drop(sender.send(pending_event.take()));
                        }
                    }
                    Some(DriverCommand::ResumeReplay) => paused = false,
                    Some(DriverCommand::Retry { delay, result_sender }) => {
                        paused = true;
                        retry_at = Some(retry_deadline(delay));
                        retry_result = Some(result_sender);
                    }
                    Some(DriverCommand::BeginBatch { result_sender }) => {
                        if let Some(error) = permanent_connection_error.take() {
                            drop(result_sender.send(Err(error)));
                            return;
                        }
                        pending_event = None;
                        batch_active = true;
                        if retry_result.is_none() && retry_at.take().is_some() {
                            paused = false;
                        }
                        if connected {
                            drop(result_sender.send(Ok(self.max_packet_size)));
                        } else {
                            batch_start_result = Some(result_sender);
                        }
                    }
                    Some(DriverCommand::PublishWindow(window)) => publish_window = Some(window),
                    Some(DriverCommand::EndBatch { result_sender }) => {
                        batch_active = false;
                        pending_event = None;
                        publish_window = None;
                        if paused && retry_at.is_none() && permanent_connection_error.is_none() {
                            retry_at = Some(idle_retry_deadline(self.retry_delay));
                        }
                        let _: Option<()> = result_sender.send(()).ok();
                    }
                    Some(DriverCommand::Shutdown {
                        disconnect_timeout,
                        result_sender,
                    }) => {
                        drop(result_sender.send(self.connection.disconnect(disconnect_timeout).await));
                        return;
                    }
                    None => return,
                },
                () = async {
                    if let Some(deadline) = retry_at {
                        tokio::time::sleep_until(deadline).await;
                    }
                }, if retry_at.is_some() => {
                    retry_at = None;
                    paused = false;
                    if let Some(result_sender) = retry_result.take() {
                        let _: Option<()> = result_sender.send(()).ok();
                    }
                },
                permit = self.event_sender.reserve(), if pending_event.is_some() => match permit {
                    Ok(permit) => {
                        if let Some(event) = pending_event.take() {
                            permit.send(event);
                        }
                    }
                    Err(_) => return,
                },
                result = async {
                    if let MqttConnection::Mqtt5 { client, event_loop } = &self.connection
                        && let Some(window) = publish_window.as_mut()
                        && let Some(event) = window.enqueue_when_ready(
                            client, event_loop, self.qos, self.retain, &self.event_sender,
                        ).await?
                    {
                        return Ok(event);
                    }
                    poll_connection_event(
                        &mut self.connection,
                        self.id,
                        self.qos,
                        self.retain,
                        self.configured_max_packet_size,
                        &mut self.max_packet_size,
                    ).await
                }, if pending_event.is_none() && !paused && permanent_connection_error.is_none() => match result {
                    Ok(DriverEvent::Other) => {}
                    Ok(event @ DriverEvent::Reconnected {
                        max_packet_size,
                        replay_limit,
                        ..
                    }) => {
                        connected = true;
                        idle_connection_error_logged = false;
                        idle_connection_retries = 0;
                        if let Some(result_sender) = batch_start_result.take() {
                            // No window is in flight yet, so there is no session to recover.
                            drop(result_sender.send(Ok(self.max_packet_size)));
                        } else if batch_active {
                            // Let the sink check queued packets before the next poll can replay them.
                            paused = max_packet_size < previous_packet_limit || replay_limit.is_some();
                            pending_event = Some(event);
                        }
                    }
                    Ok(_) if !batch_active => {}
                    Ok(event) => {
                        pending_event = Some(event);
                    }
                    Err(error) => {
                        self.connection.clean_if_connected();
                        connected = false;
                        paused = true;
                        if let Some(result_sender) = batch_start_result.take() {
                            drop(result_sender.send(Err(error)));
                            return;
                        } else if !matches!(error, iggy_connector_sdk::Error::Connection(_)) {
                            if batch_active {
                                // The last acknowledgement can complete the batch before it reads this event.
                                pending_event = Some(DriverEvent::ConnectionError(error.clone()));
                            } else {
                                warn!(
                                    "MQTT sink connector ID {} stopped reconnecting while idle: {error}",
                                    self.id
                                );
                            }
                            permanent_connection_error = Some(error);
                        } else if batch_active {
                            pending_event = Some(DriverEvent::ConnectionError(error));
                        } else {
                            if !idle_connection_error_logged {
                                warn!(
                                    "MQTT sink connector ID {} failed to reconnect while idle: {}",
                                    self.id, error
                                );
                                idle_connection_error_logged = true;
                            }
                            idle_connection_retries = idle_connection_retries.saturating_add(1);
                            let delay = retry_backoff(
                                self.retry_delay,
                                idle_connection_retries,
                                self.max_retry_delay,
                            );
                            retry_at = Some(idle_retry_deadline(delay));
                        }
                    }
                },
            }
        }
    }
}

fn idle_retry_deadline(delay: Duration) -> tokio::time::Instant {
    // Idle reconnects have no retry limit.
    retry_deadline(if delay.is_zero() {
        DEFAULT_RETRY_DELAY
    } else {
        delay
    })
}

fn retry_deadline(delay: Duration) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(delay)
        .or_else(|| now.checked_add(DEFAULT_RETRY_DELAY))
        .unwrap_or(now)
}

fn discard_queued_events(events: &mut mpsc::Receiver<DriverEvent>) {
    while events.try_recv().is_ok() {}
}

async fn poll_connection_event(
    connection: &mut MqttConnection,
    id: u32,
    qos: u8,
    retain: bool,
    configured_max_packet_size: usize,
    max_packet_size: &mut usize,
) -> Result<DriverEvent, iggy_connector_sdk::Error> {
    match connection {
        MqttConnection::Mqtt311 { event_loop, .. } => {
            poll_mqtt311_event(event_loop, id, *max_packet_size).await
        }
        MqttConnection::Mqtt5 { event_loop, .. } => {
            match event_loop
                .poll()
                .await
                .map_err(|error| mqtt5_connection_error(error, id))?
            {
                Mqtt5Event::Outgoing(Mqtt5Outgoing::Publish(packet_id)) => {
                    Ok(DriverEvent::OutgoingPublish(packet_id))
                }
                Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(connack)) => {
                    validate_mqtt5_connack_capabilities(
                        connack.properties.as_ref(),
                        qos,
                        retain,
                        id,
                    )?;
                    *max_packet_size = connack
                        .properties
                        .as_ref()
                        .and_then(|properties| properties.max_packet_size)
                        .map_or(configured_max_packet_size, |size| {
                            configured_max_packet_size.min(size as usize)
                        });
                    Ok(DriverEvent::Reconnected {
                        session_present: connack.session_present,
                        max_packet_size: *max_packet_size,
                        replay_limit: mqtt5_replay_limit(event_loop, connack.session_present, qos),
                    })
                }
                Mqtt5Event::Incoming(Mqtt5Incoming::PubAck(ack)) => Ok(DriverEvent::Mqtt5PubAck {
                    packet_id: ack.pkid,
                    reason: ack.reason,
                }),
                Mqtt5Event::Incoming(Mqtt5Incoming::PubRec(rec)) => Ok(DriverEvent::Mqtt5PubRec {
                    packet_id: rec.pkid,
                    reason: rec.reason,
                }),
                Mqtt5Event::Incoming(Mqtt5Incoming::PubComp(comp)) => {
                    Ok(DriverEvent::Mqtt5PubComp {
                        packet_id: comp.pkid,
                        reason: comp.reason,
                    })
                }
                Mqtt5Event::Auth(_) | Mqtt5Event::Incoming(_) | Mqtt5Event::Outgoing(_) => {
                    Ok(DriverEvent::Other)
                }
            }
        }
    }
}

fn mqtt5_replay_limit(
    event_loop: &Mqtt5EventLoop,
    session_present: bool,
    qos: u8,
) -> Option<ReplayLimit> {
    if !session_present || qos == 0 {
        return None;
    }

    // rumqttc uses its effective in-flight limit as a replay packet ID bound.
    let outbound = event_loop.state.outbound_diagnostics();
    let upper_limit = event_loop
        .options
        .get_outgoing_inflight_upper_limit()
        .unwrap_or(u16::MAX);
    (outbound.max_inflight < upper_limit).then_some(ReplayLimit {
        max_packet_id: outbound.max_inflight,
        reserved_packet_ids: outbound.packet_identifiers_in_use,
    })
}

async fn poll_mqtt311_event(
    event_loop: &mut Mqtt311EventLoop,
    id: u32,
    max_packet_size: usize,
) -> Result<DriverEvent, iggy_connector_sdk::Error> {
    let event = event_loop
        .poll()
        .await
        .map_err(|error| mqtt311_connection_error(error, id))?;
    Ok(match event {
        // The client can retain Publish(0) events from failed flushes across reconnects.
        Mqtt311Event::Outgoing(Mqtt311Outgoing::Publish(packet_id)) if packet_id != 0 => {
            DriverEvent::OutgoingPublish(packet_id)
        }
        Mqtt311Event::Incoming(Mqtt311Incoming::ConnAck(connack)) => DriverEvent::Reconnected {
            session_present: connack.session_present,
            max_packet_size,
            replay_limit: None,
        },
        Mqtt311Event::Incoming(Mqtt311Incoming::PubAck(ack)) => DriverEvent::PubAck(ack.pkid),
        Mqtt311Event::Incoming(Mqtt311Incoming::PubComp(comp)) => DriverEvent::PubComp(comp.pkid),
        Mqtt311Event::Incoming(_) | Mqtt311Event::Outgoing(_) => DriverEvent::Other,
    })
}

pub fn publication_packet_size(
    publication: &PreparedPublication,
    protocol: MqttProtocol,
    qos: u8,
) -> usize {
    let mut remaining_len = 2 + publication.topic.as_str().len() + publication.payload.len();
    if qos > 0 {
        remaining_len += 2;
    }
    if matches!(protocol, MqttProtocol::Mqtt5) {
        let properties_len = publication
            .properties
            .as_ref()
            .map_or(0, mqtt5_properties_size);
        remaining_len += variable_integer_size(properties_len) + properties_len;
    }
    1 + variable_integer_size(remaining_len) + remaining_len
}

pub fn mqtt5_properties_size(properties: &PublishProperties) -> usize {
    let mut len = 0;
    if properties.payload_format_indicator.is_some() {
        len += 2;
    }
    if properties.message_expiry_interval.is_some() {
        len += 5;
    }
    if properties.topic_alias.is_some() {
        len += 3;
    }
    if let Some(topic) = &properties.response_topic {
        len += 3 + topic.len();
    }
    if let Some(data) = &properties.correlation_data {
        len += 3 + data.len();
    }
    for (key, value) in &properties.user_properties {
        len += 5 + key.len() + value.len();
    }
    for identifier in &properties.subscription_identifiers {
        len += 1 + variable_integer_size(*identifier);
    }
    if let Some(content_type) = &properties.content_type {
        len += 3 + content_type.len();
    }
    len
}

const fn variable_integer_size(value: usize) -> usize {
    match value {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    }
}

pub fn validate_tls_config(
    use_tls: bool,
    tls: Option<&MqttTlsConfig>,
) -> Result<(), iggy_connector_sdk::Error> {
    let Some(tls) = tls else {
        return Ok(());
    };
    if !use_tls {
        return Err(iggy_connector_sdk::Error::InvalidConfigValue(
            "tls requires an mqtts:// or ssl:// broker_url".to_string(),
        ));
    }
    if tls.client_cert_file.is_some() != tls.client_key_file.is_some() {
        return Err(iggy_connector_sdk::Error::InvalidConfigValue(
            "tls client_cert_file and client_key_file must be configured together".to_string(),
        ));
    }
    Ok(())
}

pub fn build_tls_config(
    use_tls: bool,
    tls: Option<&MqttTlsConfig>,
) -> Result<Option<TlsClientConfig>, iggy_connector_sdk::Error> {
    if !use_tls {
        return Ok(None);
    }
    let ca = tls
        .and_then(|tls| tls.ca_file.as_deref())
        .map(|path| read_certificate_file(path, "tls.ca_file"))
        .transpose()?;
    let client_auth = match tls.map(|tls| (&tls.client_cert_file, &tls.client_key_file)) {
        Some((Some(certificate_path), Some(key_path))) => Some((
            read_certificate_file(certificate_path, "tls.client_cert_file")?,
            read_private_key_file(key_path, "tls.client_key_file")?,
        )),
        None | Some((None, None)) => None,
        _ => unreachable!("TLS configuration was validated before loading files"),
    };

    Ok(Some(Arc::new(assemble_tls_client_config(ca, client_auth)?)))
}

fn tls_transport_v4(config: &TlsClientConfig) -> Mqtt311Transport {
    Mqtt311Transport::tls_with_config(Mqtt311TlsConfiguration::Rustls(Arc::clone(config)))
}

fn tls_transport_v5(config: &TlsClientConfig) -> rumqttc_v5::Transport {
    rumqttc_v5::Transport::tls_with_config(rumqttc_v5::TlsConfiguration::Rustls(Arc::clone(config)))
}

fn read_file(path: &str, field: &str) -> Result<Vec<u8>, iggy_connector_sdk::Error> {
    fs::read(path).map_err(|error| {
        iggy_connector_sdk::Error::InvalidConfigValue(format!("{field} could not be read: {error}"))
    })
}

fn read_certificate_file(
    path: &str,
    field: &str,
) -> Result<Vec<CertificateDer<'static>>, iggy_connector_sdk::Error> {
    let contents = read_file(path, field)?;
    let mut reader = BufReader::new(Cursor::new(&contents));
    let certificates = certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            iggy_connector_sdk::Error::InvalidConfigValue(format!("{field} is invalid: {error}"))
        })?;
    if certificates.is_empty() {
        return Err(iggy_connector_sdk::Error::InvalidConfigValue(format!(
            "{field} does not contain a PEM certificate"
        )));
    }
    Ok(certificates)
}

fn read_private_key_file(
    path: &str,
    field: &str,
) -> Result<PrivateKeyDer<'static>, iggy_connector_sdk::Error> {
    let contents = read_file(path, field)?;
    let mut reader = BufReader::new(Cursor::new(&contents));
    private_key(&mut reader)
        .map_err(|error| {
            iggy_connector_sdk::Error::InvalidConfigValue(format!("{field} is invalid: {error}"))
        })?
        .ok_or_else(|| {
            iggy_connector_sdk::Error::InvalidConfigValue(format!(
                "{field} does not contain a PEM private key"
            ))
        })
}

fn system_root_cert_store() -> Result<RootCertStore, iggy_connector_sdk::Error> {
    let mut root_cert_store = RootCertStore::empty();
    let native_certificates = load_native_certs();
    for certificate in native_certificates.certs {
        root_cert_store.add(certificate).map_err(|error| {
            iggy_connector_sdk::Error::InvalidConfigValue(format!(
                "system TLS certificate is invalid: {error}"
            ))
        })?;
    }
    if root_cert_store.is_empty() {
        return Err(iggy_connector_sdk::Error::InvalidConfigValue(
            "no system TLS root certificates were found".to_string(),
        ));
    }
    Ok(root_cert_store)
}

fn assemble_tls_client_config(
    ca: Option<Vec<CertificateDer<'static>>>,
    client_auth: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<ClientConfig, iggy_connector_sdk::Error> {
    let root_cert_store = match ca {
        Some(ca) => {
            let mut root_cert_store = RootCertStore::empty();
            for certificate in ca {
                root_cert_store.add(certificate).map_err(|error| {
                    iggy_connector_sdk::Error::InvalidConfigValue(format!(
                        "tls.ca_file contains an invalid certificate: {error}"
                    ))
                })?;
            }
            if root_cert_store.is_empty() {
                return Err(iggy_connector_sdk::Error::InvalidConfigValue(
                    "tls.ca_file does not contain a usable certificate".to_string(),
                ));
            }
            root_cert_store
        }
        None => system_root_cert_store()?,
    };
    let client_config = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|error| {
        iggy_connector_sdk::Error::InvalidConfigValue(format!("invalid TLS versions: {error}"))
    })?
    .with_root_certificates(root_cert_store);
    let Some((client_certificates, client_key)) = client_auth else {
        return Ok(client_config.with_no_client_auth());
    };
    client_config
        .with_client_auth_cert(client_certificates, client_key)
        .map_err(|error| {
            iggy_connector_sdk::Error::InvalidConfigValue(format!(
                "TLS client certificate and key do not match: {error}"
            ))
        })
}

const fn mqtt5_qos(qos: rumqttc::QoS) -> rumqttc::v5::mqttbytes::QoS {
    match qos {
        rumqttc::QoS::AtMostOnce => rumqttc::v5::mqttbytes::QoS::AtMostOnce,
        rumqttc::QoS::AtLeastOnce => rumqttc::v5::mqttbytes::QoS::AtLeastOnce,
        rumqttc::QoS::ExactlyOnce => rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Apply the default classification to all other broker responses"
)]
fn mqtt5_puback_rejection(packet_id: u16, reason: PubAckReason) -> PublishWindowFailure {
    let message = format!("MQTT 5 PUBACK rejected packet ID {packet_id}: {reason:?}");
    match reason {
        PubAckReason::UnspecifiedError
        | PubAckReason::ImplementationSpecificError
        | PubAckReason::PacketIdentifierInUse
        | PubAckReason::QuotaExceeded => PublishWindowFailure::TransientBrokerRejected(message),
        _ => PublishWindowFailure::BrokerRejected(message),
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Apply the default classification to all other broker responses"
)]
fn mqtt5_pubrec_rejection(packet_id: u16, reason: PubRecReason) -> PublishWindowFailure {
    let message = format!("MQTT 5 PUBREC rejected packet ID {packet_id}: {reason:?}");
    match reason {
        PubRecReason::UnspecifiedError
        | PubRecReason::ImplementationSpecificError
        | PubRecReason::PacketIdentifierInUse
        | PubRecReason::QuotaExceeded => PublishWindowFailure::TransientBrokerRejected(message),
        _ => PublishWindowFailure::BrokerRejected(message),
    }
}

enum ConnAckEventLoop<'a> {
    Mqtt311(&'a mut Mqtt311EventLoop),
    Mqtt5 {
        event_loop: &'a mut Mqtt5EventLoop,
        qos: u8,
        retain: bool,
    },
}

async fn wait_for_connack_mqtt311(
    event_loop: &mut Mqtt311EventLoop,
    id: u32,
    connect_timeout: Duration,
) -> Result<(), iggy_connector_sdk::Error> {
    wait_for_connack(ConnAckEventLoop::Mqtt311(event_loop), id, connect_timeout)
        .await
        .map(|_| ())
}

async fn wait_for_connack(
    mut connection: ConnAckEventLoop<'_>,
    id: u32,
    connect_timeout: Duration,
) -> Result<Option<u32>, iggy_connector_sdk::Error> {
    let protocol = match connection {
        ConnAckEventLoop::Mqtt311(_) => "MQTT 3.1.1",
        ConnAckEventLoop::Mqtt5 { .. } => "MQTT 5",
    };
    timeout(connect_timeout, async {
        loop {
            match &mut connection {
                ConnAckEventLoop::Mqtt311(event_loop) => {
                    let event = event_loop
                        .poll()
                        .await
                        .map_err(|error| mqtt311_connection_error(error, id))?;
                    if let Mqtt311Event::Incoming(Mqtt311Incoming::ConnAck(connack)) = event {
                        mqtt311_connack_result(connack.code, id)?;
                        return Ok(None);
                    }
                }
                ConnAckEventLoop::Mqtt5 {
                    event_loop,
                    qos,
                    retain,
                } => {
                    let event = event_loop
                        .poll()
                        .await
                        .map_err(|error| mqtt5_connection_error(error, id))?;
                    if let Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(connack)) = event {
                        mqtt5_connack_result(connack.code, id)?;
                        validate_mqtt5_connack_capabilities(
                            connack.properties.as_ref(),
                            *qos,
                            *retain,
                            id,
                        )?;
                        return Ok(connack
                            .properties
                            .and_then(|properties| properties.max_packet_size));
                    }
                }
            }
        }
    })
    .await
    .map_err(|_| {
        iggy_connector_sdk::Error::Connection(format!(
            "timed out waiting for {protocol} CONNACK for connector ID {id}"
        ))
    })?
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Apply the default classification to all other broker responses"
)]
fn mqtt311_connection_error(error: Mqtt311ConnectionError, id: u32) -> iggy_connector_sdk::Error {
    match error {
        Mqtt311ConnectionError::ConnectionRefused(code) => mqtt311_connack_error(code, id),
        Mqtt311ConnectionError::Tls(error) => mqtt_tls_connection_error(&error, id),
        error => iggy_connector_sdk::Error::Connection(format!(
            "MQTT 3.1.1 connection failed for connector ID {id}: {error}"
        )),
    }
}

fn mqtt311_connack_result(
    code: rumqttc::mqttbytes::v4::ConnectReturnCode,
    id: u32,
) -> Result<(), iggy_connector_sdk::Error> {
    if code == rumqttc::mqttbytes::v4::ConnectReturnCode::Success {
        Ok(())
    } else {
        Err(mqtt311_connack_error(code, id))
    }
}

fn mqtt311_connack_error(
    code: rumqttc::mqttbytes::v4::ConnectReturnCode,
    id: u32,
) -> iggy_connector_sdk::Error {
    use rumqttc::mqttbytes::v4::ConnectReturnCode;

    match code {
        ConnectReturnCode::BadUserNamePassword | ConnectReturnCode::NotAuthorized => {
            iggy_connector_sdk::Error::InvalidConfigValue(format!(
                "MQTT 3.1.1 broker rejected authentication for connector ID {id}: {code:?}"
            ))
        }
        ConnectReturnCode::RefusedProtocolVersion | ConnectReturnCode::BadClientId => {
            iggy_connector_sdk::Error::InvalidConfigValue(format!(
                "MQTT 3.1.1 broker rejected connection configuration for connector ID {id}: {code:?}"
            ))
        }
        ConnectReturnCode::ServiceUnavailable => iggy_connector_sdk::Error::Connection(format!(
            "MQTT 3.1.1 broker is unavailable for connector ID {id}"
        )),
        ConnectReturnCode::Success => {
            unreachable!("success is handled before mapping connection failures")
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Apply the default classification to all other broker responses"
)]
fn mqtt5_connection_error(error: Mqtt5ConnectionError, id: u32) -> iggy_connector_sdk::Error {
    match error {
        Mqtt5ConnectionError::ConnectionRefused(code) => mqtt5_connack_error(code, id),
        Mqtt5ConnectionError::Tls(error) => mqtt_tls_connection_error(&error, id),
        Mqtt5ConnectionError::MqttState(Mqtt5StateError::ServerDisconnect {
            reason_code: DisconnectReasonCode::ServerMoved,
            ..
        }) => mqtt5_server_moved_error(id),
        Mqtt5ConnectionError::MqttState(Mqtt5StateError::ServerDisconnect {
            reason_code:
                reason_code @ (DisconnectReasonCode::RetainNotSupported
                | DisconnectReasonCode::QoSNotSupported
                | DisconnectReasonCode::NotAuthorized
                | DisconnectReasonCode::TopicNameInvalid),
            reason_string,
        }) => iggy_connector_sdk::Error::InvalidConfigValue(format!(
            "MQTT 5 broker disconnected connector ID {id} with {reason_code:?}: {reason_string:?}"
        )),
        error => iggy_connector_sdk::Error::Connection(format!(
            "MQTT 5 connection failed for connector ID {id}: {error}"
        )),
    }
}

fn mqtt_tls_connection_error(error: &rumqttc::TlsError, id: u32) -> iggy_connector_sdk::Error {
    if let rumqttc::TlsError::Io(io_error) = error
        && io_error
            .get_ref()
            .and_then(|source| source.downcast_ref::<rustls::Error>())
            .is_none()
    {
        return iggy_connector_sdk::Error::Connection(format!(
            "MQTT TLS connection failed for connector ID {id}: {error}"
        ));
    }

    iggy_connector_sdk::Error::InvalidConfigValue(format!(
        "MQTT TLS validation failed for connector ID {id}: {error}"
    ))
}

fn mqtt5_connack_result(
    code: Mqtt5ConnectReturnCode,
    id: u32,
) -> Result<(), iggy_connector_sdk::Error> {
    if code == Mqtt5ConnectReturnCode::Success {
        Ok(())
    } else {
        Err(mqtt5_connack_error(code, id))
    }
}

fn validate_mqtt5_connack_capabilities(
    properties: Option<&rumqttc::v5::mqttbytes::v5::ConnAckProperties>,
    qos: u8,
    retain: bool,
    id: u32,
) -> Result<(), iggy_connector_sdk::Error> {
    validate_mqtt5_broker_capabilities(
        properties.and_then(|properties| properties.max_qos),
        properties.and_then(|properties| properties.retain_available),
        qos,
        retain,
        id,
    )
}

fn validate_mqtt5_broker_capabilities(
    max_qos: Option<u8>,
    retain_available: Option<u8>,
    qos: u8,
    retain: bool,
    id: u32,
) -> Result<(), iggy_connector_sdk::Error> {
    if let Some(max_qos) = max_qos
        && qos > max_qos
    {
        return Err(iggy_connector_sdk::Error::InvalidConfigValue(format!(
            "MQTT 5 broker maximum QoS {max_qos} is lower than configured qos {qos} for connector ID {id}"
        )));
    }
    if retain && retain_available == Some(0) {
        return Err(iggy_connector_sdk::Error::InvalidConfigValue(format!(
            "MQTT 5 broker does not support retained publications for connector ID {id}"
        )));
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Apply the default classification to all other broker responses"
)]
fn mqtt5_connack_error(code: Mqtt5ConnectReturnCode, id: u32) -> iggy_connector_sdk::Error {
    use Mqtt5ConnectReturnCode::{
        BadAuthenticationMethod, BadUserNamePassword, Banned, ClientIdentifierNotValid,
        ConnectionRateExceeded, NotAuthorized, PacketTooLarge, QuotaExceeded,
        RefusedProtocolVersion, ServerBusy, ServerMoved, ServerUnavailable, Success,
        UnsupportedProtocolVersion, UseAnotherServer,
    };

    match code {
        BadUserNamePassword | NotAuthorized | Banned | BadAuthenticationMethod => {
            iggy_connector_sdk::Error::InvalidConfigValue(format!(
                "MQTT 5 broker rejected authentication for connector ID {id}: {code:?}"
            ))
        }
        RefusedProtocolVersion
        | UnsupportedProtocolVersion
        | ClientIdentifierNotValid
        | PacketTooLarge => iggy_connector_sdk::Error::InvalidConfigValue(format!(
            "MQTT 5 broker rejected connection configuration for connector ID {id}: {code:?}"
        )),
        ServerMoved => mqtt5_server_moved_error(id),
        ServerUnavailable
        | ServerBusy
        | UseAnotherServer
        | ConnectionRateExceeded
        | QuotaExceeded => iggy_connector_sdk::Error::Connection(format!(
            "MQTT 5 broker temporarily rejected connection for connector ID {id}: {code:?}"
        )),
        Success => unreachable!("success is handled before mapping connection failures"),
        _ => iggy_connector_sdk::Error::InitError(format!(
            "MQTT 5 broker rejected connection for connector ID {id}: {code:?}"
        )),
    }
}

fn mqtt5_server_moved_error(id: u32) -> iggy_connector_sdk::Error {
    iggy_connector_sdk::Error::InvalidConfigValue(format!(
        "MQTT 5 broker reported ServerMoved for connector ID {id}. Update broker_url to the new broker address."
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use iggy_common::IggyTimestamp;
    use iggy_connector_sdk::{Error, Payload, Sink, TopicMetadata};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, duplex, join},
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::timeout,
    };

    use rumqttc::v5::mqttbytes::v5::{
        DisconnectReasonCode, PubAckReason, PubCompReason, PubRecReason,
    };

    use super::{
        ClientConfig, DriverCommand, DriverEvent, Mqtt5Broker, Mqtt5Client, Mqtt5Event,
        Mqtt5Incoming, Mqtt5Options, Mqtt5Outgoing, MqttClient, MqttDriver, PublishWindowFailure,
        PublishWindowProgress, PublishWindowState, RootCertStore, mqtt5_connection_error,
        poll_mqtt311_event, rumqttc, rustls,
    };
    use crate::routing::{PreparedPublication, PublicationTopic};
    use crate::tests::{test_config, test_messages};
    use crate::{
        MqttProtocol, MqttSink, PublicationAccounting, TopicMode, WindowOutcomeAccounting,
    };

    #[test]
    fn given_ipv6_tls_broker_when_connecting_should_send_client_hello() {
        let tls_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let listener = TcpListener::bind("[::1]:0").await.unwrap();
            for protocol in [MqttProtocol::Mqtt311, MqttProtocol::Mqtt5] {
                let mut config = test_config();
                config.broker_url = format!("mqtts://{}", listener.local_addr().unwrap());
                config.protocol = protocol;
                let mut sink = MqttSink::new(1, config);
                sink.tls_config = Some(tls_config.clone().into());

                let broker = async {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut record = [0; 6];
                    let _: usize = socket.read_exact(&mut record).await.unwrap();
                    assert_eq!(record[0], 22, "TLS handshake record");
                    assert_eq!(record[5], 1, "TLS ClientHello");
                };
                timeout(Duration::from_secs(5), async {
                    let (connection, ()) = tokio::join!(sink.connect_driver(), broker);
                    assert!(connection.is_err(), "broker closes after ClientHello");
                })
                .await
                .expect("IPv6 broker must receive a TLS ClientHello");
            }
        });
    }

    #[test]
    fn given_tiny_publish_limit_when_connecting_should_accept_connack() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            for protocol in [MqttProtocol::Mqtt311, MqttProtocol::Mqtt5] {
                timeout(Duration::from_secs(5), async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut config = test_config();
                    config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                    config.protocol = protocol;
                    config.clean_start = true;
                    config.max_packet_size = Some(1);
                    let sink = MqttSink::new(1, config);

                    let broker = async {
                        let mut socket = accept_mqtt_connect(&listener).await;
                        match protocol {
                            MqttProtocol::Mqtt311 => {
                                socket.write_all(&[0x20, 2, 0, 0]).await.unwrap();
                            }
                            MqttProtocol::Mqtt5 => {
                                send_mqtt5_connack(&mut socket, 128, false).await;
                            }
                        }
                        socket
                    };
                    let (driver, _socket) = tokio::join!(sink.connect_driver(), broker);
                    let mut driver = driver.expect("MQTT handshake must succeed");
                    assert_eq!(driver.begin_batch().await.unwrap(), 1);
                })
                .await
                .expect("MQTT handshake must finish");
            }
        });
    }

    #[test]
    fn given_publications_when_calculating_packet_size_should_match_rumqttc() {
        let properties = rumqttc_v5::mqttbytes::v5::PublishProperties {
            payload_format_indicator: Some(1),
            message_expiry_interval: Some(42),
            topic_alias: Some(1),
            response_topic: Some("response".into()),
            correlation_data: Some(Bytes::from_static(b"correlation")),
            user_properties: vec![("key".into(), "value".into())],
            subscription_identifiers: vec![1, 128],
            content_type: Some("text/plain".into()),
        };

        for payload_len in [0, 120, 121, 122, 123, 124, 127, 128, 16_380, 16_384] {
            for qos in 0..=2 {
                for publish_properties in [None, Some(properties.clone())] {
                    let publication = PreparedPublication {
                        offset: 0,
                        topic: PublicationTopic::Owned("topic".into()),
                        payload: Bytes::from(vec![0; payload_len]),
                        packet_size: 0,
                        properties: publish_properties.clone(),
                        expiry_deadline: None,
                    };
                    let qos_v4 = match qos {
                        0 => rumqttc_v4::QoS::AtMostOnce,
                        1 => rumqttc_v4::QoS::AtLeastOnce,
                        _ => rumqttc_v4::QoS::ExactlyOnce,
                    };
                    let mut v4 = rumqttc_v4::mqttbytes::v4::Publish::from_bytes(
                        "topic",
                        qos_v4,
                        publication.payload.clone(),
                    );
                    v4.pkid = 1;
                    assert_eq!(
                        super::publication_packet_size(
                            &publication,
                            crate::MqttProtocol::Mqtt311,
                            qos
                        ),
                        v4.size()
                    );

                    let mut v5 = rumqttc_v5::mqttbytes::v5::Publish::new(
                        "topic",
                        super::mqtt5_qos(qos_v4),
                        publication.payload.clone(),
                        publish_properties,
                    );
                    v5.pkid = 1;
                    assert_eq!(
                        super::publication_packet_size(
                            &publication,
                            crate::MqttProtocol::Mqtt5,
                            qos
                        ),
                        v5.size()
                    );
                }
            }
        }
    }

    #[test]
    fn given_tls_io_failure_when_classifying_should_return_connection_error() {
        let error = mqtt5_connection_error(
            rumqttc::v5::ConnectionError::Tls(rumqttc::TlsError::Io(std::io::Error::other(
                "connection reset",
            ))),
            1,
        );

        assert!(matches!(
            error,
            iggy_connector_sdk::Error::Connection(message)
                if message.contains("MQTT TLS connection failed")
        ));
    }

    #[test]
    fn given_wrapped_tls_certificate_failure_when_classifying_should_return_configuration_error() {
        let certificate_error = rumqttc::tokio_rustls::rustls::Error::InvalidCertificate(
            rumqttc::tokio_rustls::rustls::CertificateError::UnknownIssuer,
        );
        let error = mqtt5_connection_error(
            rumqttc::v5::ConnectionError::Tls(rumqttc::TlsError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                certificate_error,
            ))),
            1,
        );

        assert!(matches!(
            error,
            iggy_connector_sdk::Error::InvalidConfigValue(message)
                if message.contains("TLS validation")
        ));
    }

    #[test]
    fn given_out_of_order_qos_one_acknowledgements_when_applied_should_confirm_matching_publications()
     {
        let mut state = PublishWindowState::new(3, rumqttc::QoS::AtLeastOnce);

        state.submitted(0);
        state.submitted(1);
        state.submitted(2);
        state.apply(&DriverEvent::OutgoingPublish(41)).unwrap();
        state.apply(&DriverEvent::OutgoingPublish(42)).unwrap();
        state.apply(&DriverEvent::OutgoingPublish(43)).unwrap();
        state.apply(&DriverEvent::PubAck(42)).unwrap();
        state.apply(&DriverEvent::PubAck(41)).unwrap();
        state.apply(&DriverEvent::PubAck(43)).unwrap();

        assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [0, 1, 2]);
    }

    #[test]
    fn given_out_of_order_qos_two_acknowledgements_when_applied_should_confirm_matching_publications()
     {
        let mut state = PublishWindowState::new(2, rumqttc::QoS::ExactlyOnce);

        state.submitted(0);
        state.submitted(1);
        state.apply(&DriverEvent::OutgoingPublish(51)).unwrap();
        state.apply(&DriverEvent::OutgoingPublish(52)).unwrap();
        state.apply(&DriverEvent::PubComp(52)).unwrap();

        assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [1]);
        assert!(!state.is_complete());

        state.apply(&DriverEvent::PubComp(51)).unwrap();
        assert!(state.is_complete());
    }

    #[test]
    fn given_mqtt_five_qos_two_timeout_when_pubcomp_is_ready_should_complete_window() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            for completes_during_cleanup in [false, true] {
                let options = Mqtt5Options::new("test-client", Mqtt5Broker::tcp("localhost", 1883));
                let (client, _event_loop) = Mqtt5Client::builder(options).try_build().unwrap();
                let (event_sender, events) = mpsc::channel(2);
                let (commands, mut command_receiver) = mpsc::channel(1);
                let mut driver = MqttDriver {
                    client: MqttClient::Mqtt5(client),
                    events,
                    commands,
                    task: None,
                };
                let mut state = PublishWindowState::new(1, rumqttc::QoS::ExactlyOnce);
                state.submitted(0);
                event_sender
                    .try_send(DriverEvent::OutgoingPublish(51))
                    .unwrap();
                let pubcomp = DriverEvent::Mqtt5PubComp {
                    packet_id: 51,
                    reason: PubCompReason::Success,
                };
                let deadline = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
                let result = if completes_during_cleanup {
                    assert!(matches!(
                        driver.drive_window(&mut state, deadline).await,
                        Err(error) if error.requires_clean
                    ));
                    let cleanup = async {
                        let Some(DriverCommand::Clean {
                            pending_event_sender: Some(sender),
                        }) = command_receiver.recv().await
                        else {
                            panic!("expected cleanup request");
                        };
                        assert!(sender.send(Some(pubcomp)).is_ok());
                    };
                    let (result, ()) =
                        tokio::join!(driver.clean_timed_out_window(&mut state), cleanup);
                    result
                } else {
                    event_sender.try_send(pubcomp).unwrap();
                    driver.drive_window(&mut state, deadline).await
                };
                assert!(matches!(result, Ok(PublishWindowProgress::Complete)));
                assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [0]);
            }
        });
    }

    #[test]
    fn given_mqtt_five_qos_zero_when_a_write_fails_should_request_requeue() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let (broker_sender, mut broker_receiver) = mpsc::unbounded_channel();
                let mut options =
                    Mqtt5Options::new("test-client", Mqtt5Broker::tcp("localhost", 1883));
                let _: &mut _ = options.set_socket_connector(move |_, _| {
                    let broker_sender = broker_sender.clone();
                    async move {
                        let (reader, mut broker_writer) = duplex(64);
                        let (writer, broker_reader) = duplex(64);
                        broker_writer.write_all(&[0x20, 3, 0, 0, 0]).await?;
                        broker_sender.send((broker_reader, broker_writer)).unwrap();
                        Ok(join(reader, writer))
                    }
                });
                let (client, mut event_loop) = Mqtt5Client::builder(options).try_build().unwrap();
                assert!(matches!(
                    event_loop.poll().await.unwrap(),
                    Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(_))
                ));
                let (broker_reader, _broker_writer) = broker_receiver.recv().await.unwrap();
                let (event_sender, events) = mpsc::channel(1);
                let (commands, _command_receiver) = mpsc::channel(1);
                let mut driver = MqttDriver {
                    client: MqttClient::Mqtt5(client),
                    events,
                    commands,
                    task: None,
                };
                let publications = Arc::from([PreparedPublication {
                    offset: 0,
                    topic: PublicationTopic::Owned("topic".into()),
                    payload: Bytes::from_static(b"data"),
                    packet_size: 0,
                    properties: None,
                    expiry_deadline: None,
                }]);
                let qos = rumqttc::QoS::AtMostOnce;
                let mut state = PublishWindowState::new(1, qos);
                driver
                    .enqueue_window(&publications, &[0], qos, false, &mut state)
                    .await
                    .unwrap();

                // Keep the broker's write side open so polling fails on the outgoing write.
                drop(broker_reader);
                let connection_error = event_loop.poll().await.unwrap_err();
                event_sender
                    .send(DriverEvent::ConnectionError(mqtt5_connection_error(
                        connection_error,
                        1,
                    )))
                    .await
                    .unwrap();

                let result = driver
                    .drive_window(&mut state, Instant::now() + Duration::from_secs(1))
                    .await;
                assert!(matches!(result, Err(error) if error.retryable && error.requires_requeue));
                assert!(state.confirmed_indexes().next().is_none());
            })
            .await
            .expect("MQTT 5 QoS 0 write test must finish");
        });
    }

    #[test]
    fn given_mqtt311_qos_zero_when_a_flush_fails_should_confirm_only_the_flushed_publication() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let (broker_sender, mut broker_receiver) = mpsc::unbounded_channel();
                let mut options = rumqttc::MqttOptions::new("test-client", "localhost");
                let _: &mut _ = options
                    .set_request_channel_capacity(2)
                    .set_max_request_batch(1);
                let _: &mut _ = options.set_socket_connector(move |_, _| {
                    let broker_sender = broker_sender.clone();
                    async move {
                        let (reader, mut broker_writer) = duplex(64);
                        let (writer, broker_reader) = duplex(64);
                        broker_writer.write_all(&[0x20, 2, 0, 0]).await?;
                        broker_sender.send((broker_reader, broker_writer)).unwrap();
                        Ok(join(reader, writer))
                    }
                });
                let (client, mut event_loop) =
                    rumqttc::AsyncClient::builder(options).try_build().unwrap();
                assert!(matches!(
                    poll_mqtt311_event(&mut event_loop, 1, 64).await,
                    Ok(DriverEvent::Reconnected { .. })
                ));
                let (broker_reader, _broker_writer) = broker_receiver.recv().await.unwrap();
                let (event_sender, events) = mpsc::channel(1);
                let (commands, _command_receiver) = mpsc::channel(1);
                let mut driver = MqttDriver {
                    client: MqttClient::Mqtt311(client),
                    events,
                    commands,
                    task: None,
                };
                let publications = Arc::from([0, 1].map(|offset| PreparedPublication {
                    offset,
                    topic: PublicationTopic::Owned("topic".into()),
                    payload: Bytes::from_static(b"data"),
                    packet_size: 0,
                    properties: None,
                    expiry_deadline: None,
                }));
                let qos = rumqttc::QoS::AtMostOnce;
                let mut state = PublishWindowState::new(2, qos);
                driver
                    .enqueue_window(&publications, &[0, 1], qos, false, &mut state)
                    .await
                    .unwrap();

                assert!(matches!(
                    poll_mqtt311_event(&mut event_loop, 1, 64).await,
                    Ok(DriverEvent::Other)
                ));
                // Keep the read side open so the next poll encounters a write failure.
                drop(broker_reader);
                assert!(event_loop.poll().await.is_err());
                let stale_event = event_loop.state.events.front();
                assert!(matches!(
                    stale_event,
                    Some(rumqttc::Event::Outgoing(rumqttc::Outgoing::Publish(0)))
                ));
                event_sender
                    .send(DriverEvent::OutgoingPublish(0))
                    .await
                    .unwrap();

                let result = driver
                    .drive_window(&mut state, Instant::now() + Duration::from_secs(1))
                    .await;
                assert!(matches!(result, Err(error) if error.retryable && error.requires_requeue));
                assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [0]);
            })
            .await
            .expect("MQTT QoS 0 flush test must finish");
        });
    }

    #[test]
    fn given_outgoing_publish_beyond_window_when_applied_should_return_protocol_error() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::AtLeastOnce);

        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(41)).unwrap();
        let error = state.apply(&DriverEvent::OutgoingPublish(42)).unwrap_err();

        assert!(matches!(
            error,
            PublishWindowFailure::Protocol(message)
                if message.contains("unexpected MQTT publish packet")
        ));
    }

    #[test]
    fn given_stale_acknowledgement_when_new_window_reuses_packet_id_should_not_confirm_publication()
    {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::AtLeastOnce);

        state.apply(&DriverEvent::PubAck(71)).unwrap();
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(71)).unwrap();

        assert!(!state.is_complete());
    }

    #[test]
    fn given_duplicate_confirmation_should_count_each_publication_once() {
        let mut state = PublishWindowState::new(2, rumqttc::QoS::AtLeastOnce);

        state.confirm(0);
        state.confirm(0);

        assert!(!state.is_complete());

        state.confirm(1);

        assert!(state.is_complete());
    }

    #[test]
    fn given_session_reset_when_rumqttc_replays_publish_should_keep_its_packet_mapping() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::ExactlyOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(81)).unwrap();

        state.apply(&DriverEvent::OutgoingPublish(81)).unwrap();
        state.apply(&DriverEvent::PubComp(81)).unwrap();

        assert!(state.is_complete());
    }

    #[test]
    fn given_mqtt_five_no_matching_subscribers_puback_when_applied_should_confirm_publication() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::AtLeastOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(61)).unwrap();

        state
            .apply(&DriverEvent::Mqtt5PubAck {
                packet_id: 61,
                reason: PubAckReason::NoMatchingSubscribers,
            })
            .unwrap();

        assert!(state.is_complete());
    }

    #[test]
    fn given_confirmed_and_rejected_records_when_accounting_should_require_skip_opt_in() {
        let metadata = TopicMetadata {
            stream: "devices".to_string(),
            topic: "telemetry".to_string(),
        };
        let mut state = PublishWindowState::new(2, rumqttc::QoS::AtLeastOnce);
        state.submitted(0);
        state.submitted(1);
        state.apply(&DriverEvent::OutgoingPublish(62)).unwrap();
        state.apply(&DriverEvent::OutgoingPublish(64)).unwrap();
        state.apply(&DriverEvent::PubAck(62)).unwrap();
        state
            .apply(&DriverEvent::Mqtt5PubAck {
                packet_id: 64,
                reason: PubAckReason::NotAuthorized,
            })
            .unwrap();

        for skip_undeliverable_records in [false, true] {
            let mut config = test_config();
            config.skip_undeliverable_records = skip_undeliverable_records;
            let mut sink = MqttSink::new(1, config);
            sink.enable_at_least_once().unwrap();
            let publications = sink
                .prepare_publications(&metadata, 1, test_messages())
                .unwrap();
            sink.in_flight_publications.store(2, Ordering::Relaxed);
            let mut accounting = PublicationAccounting {
                sink: &sink,
                confirmed: vec![false; 2],
                armed: true,
            };
            let mut skipped = 0;

            let result = sink.account_window_outcomes(
                &mut WindowOutcomeAccounting {
                    topic_metadata: &metadata,
                    partition_id: 1,
                    publications: &publications,
                    confirmed: &mut accounting.confirmed,
                    skipped: &mut skipped,
                    window_indices: &[0, 1],
                },
                &state,
            );

            if skip_undeliverable_records {
                result.unwrap();
                assert_eq!(skipped, 1);
                accounting.disarm();
            } else {
                assert!(matches!(
                    result,
                    Err(Error::InvalidRecordValue(message)) if message.contains("partition_id: 1, offset: 11")
                ));
            }
            assert_eq!(accounting.confirmed, [true, skip_undeliverable_records]);
            drop(accounting);
            assert_eq!(sink.in_flight_publications.load(Ordering::Relaxed), 0);
            assert_eq!(sink.publish_errors.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn given_mqtt_five_rejected_puback_when_applied_should_record_rejection_and_continue_window() {
        let mut state = PublishWindowState::new(2, rumqttc::QoS::AtLeastOnce);
        state.submitted(0);
        state.submitted(1);
        state.apply(&DriverEvent::OutgoingPublish(62)).unwrap();
        state.apply(&DriverEvent::OutgoingPublish(64)).unwrap();

        state
            .apply(&DriverEvent::Mqtt5PubAck {
                packet_id: 62,
                reason: PubAckReason::NotAuthorized,
            })
            .unwrap();

        assert!(!state.is_complete());
        assert_eq!(
            state.rejected_publications().collect::<Vec<_>>(),
            vec![(0, "MQTT 5 PUBACK rejected packet ID 62: NotAuthorized")]
        );

        state
            .apply(&DriverEvent::Mqtt5PubAck {
                packet_id: 64,
                reason: PubAckReason::Success,
            })
            .unwrap();

        assert!(state.is_complete());
        assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn given_mqtt_five_quota_exceeded_puback_when_applied_should_request_retry() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::AtLeastOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(64)).unwrap();

        let error = state
            .apply(&DriverEvent::Mqtt5PubAck {
                packet_id: 64,
                reason: PubAckReason::QuotaExceeded,
            })
            .unwrap_err();

        assert!(error.retryable());
        assert!(matches!(
            error.error(),
            iggy_connector_sdk::Error::Connection(message)
                if message.contains("QuotaExceeded")
        ));
    }

    #[test]
    fn given_mqtt_five_packet_identifier_in_use_puback_when_applied_should_request_retry() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::AtLeastOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(64)).unwrap();

        let error = state
            .apply(&DriverEvent::Mqtt5PubAck {
                packet_id: 64,
                reason: PubAckReason::PacketIdentifierInUse,
            })
            .unwrap_err();

        assert!(error.retryable());
        assert!(state.confirmed_indexes().next().is_none());
        assert!(state.rejected_publications().next().is_none());
    }

    #[test]
    fn given_mqtt_five_rejected_pubrec_when_applied_should_record_rejection_and_continue_window() {
        let mut state = PublishWindowState::new(2, rumqttc::QoS::ExactlyOnce);
        state.submitted(0);
        state.submitted(1);
        state.apply(&DriverEvent::OutgoingPublish(63)).unwrap();
        state.apply(&DriverEvent::OutgoingPublish(65)).unwrap();

        state
            .apply(&DriverEvent::Mqtt5PubRec {
                packet_id: 63,
                reason: PubRecReason::NotAuthorized,
            })
            .unwrap();

        assert!(!state.is_complete());
        assert_eq!(
            state.rejected_publications().collect::<Vec<_>>(),
            vec![(0, "MQTT 5 PUBREC rejected packet ID 63: NotAuthorized")]
        );

        state
            .apply(&DriverEvent::Mqtt5PubRec {
                packet_id: 65,
                reason: PubRecReason::Success,
            })
            .unwrap();
        assert!(!state.is_complete());

        state
            .apply(&DriverEvent::Mqtt5PubComp {
                packet_id: 65,
                reason: PubCompReason::Success,
            })
            .unwrap();

        assert!(state.is_complete());
        assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn given_mqtt_five_quota_exceeded_pubrec_when_applied_should_request_retry() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::ExactlyOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(65)).unwrap();

        let error = state
            .apply(&DriverEvent::Mqtt5PubRec {
                packet_id: 65,
                reason: PubRecReason::QuotaExceeded,
            })
            .unwrap_err();

        assert!(error.retryable());
        assert!(matches!(
            error.error(),
            iggy_connector_sdk::Error::Connection(message)
                if message.contains("QuotaExceeded")
        ));
    }

    #[test]
    fn given_mqtt_five_packet_identifier_in_use_pubrec_when_applied_should_request_retry() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::ExactlyOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(66)).unwrap();

        let error = state
            .apply(&DriverEvent::Mqtt5PubRec {
                packet_id: 66,
                reason: PubRecReason::PacketIdentifierInUse,
            })
            .unwrap_err();

        assert!(error.retryable());
        assert!(matches!(
            error.error(),
            iggy_connector_sdk::Error::Connection(message)
                if message.contains("PacketIdentifierInUse")
        ));
    }

    #[test]
    fn given_mqtt_five_packet_identifier_not_found_pubcomp_when_applied_should_request_retry() {
        let mut state = PublishWindowState::new(1, rumqttc::QoS::ExactlyOnce);
        state.submitted(0);
        state.apply(&DriverEvent::OutgoingPublish(63)).unwrap();

        let error = state
            .apply(&DriverEvent::Mqtt5PubComp {
                packet_id: 63,
                reason: PubCompReason::PacketIdentifierNotFound,
            })
            .unwrap_err();

        assert!(error.retryable());
        assert!(!state.is_complete());
        assert!(state.confirmed_indexes().next().is_none());
        assert!(state.rejected_publications().next().is_none());
    }

    #[test]
    fn given_mqtt_five_policy_disconnect_should_return_permanent_error() {
        for reason_code in [
            DisconnectReasonCode::QoSNotSupported,
            DisconnectReasonCode::RetainNotSupported,
            DisconnectReasonCode::NotAuthorized,
            DisconnectReasonCode::TopicNameInvalid,
        ] {
            let error = mqtt5_connection_error(
                rumqttc::v5::ConnectionError::MqttState(
                    rumqttc::v5::StateError::ServerDisconnect {
                        reason_code,
                        reason_string: None,
                    },
                ),
                1,
            );

            assert!(error.is_permanent(), "{reason_code:?}: {error}");
        }
    }

    #[test]
    fn given_idle_reconnect_events_when_starting_window_should_discard_them() {
        let (sender, mut events) = tokio::sync::mpsc::channel(2);
        sender
            .try_send(DriverEvent::ConnectionError(
                iggy_connector_sdk::Error::Connection("idle reconnect".to_string()),
            ))
            .expect("idle connection error must queue");
        sender
            .try_send(DriverEvent::Reconnected {
                session_present: false,
                max_packet_size: 4096,
                replay_limit: None,
            })
            .expect("idle session event must queue");

        super::discard_queued_events(&mut events);

        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn given_permanent_broker_error_when_starting_batch_should_return_saved_error() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");
        runtime.block_on(async {
            for (packet, reason, reconnect, batch_active) in [
                (&[0x20, 3, 0, 0x87, 0][..], "NotAuthorized", true, false),
                (&[0x20, 3, 0, 0x95, 0][..], "PacketTooLarge", true, false),
                (&[0x20, 3, 0, 0x9D, 0][..], "ServerMoved", true, false),
                (&[0xE0, 2, 0x9D, 0][..], "ServerMoved", false, false),
                (&[0xE0, 2, 0x9D, 0][..], "ServerMoved", false, true),
            ] {
                timeout(Duration::from_secs(5), async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut config = test_config();
                    config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                    config.max_retries = Some(0);
                    let mut sink = MqttSink::new(1, config);
                    sink.retry_delay = Duration::from_millis(1);

                    let (driver, first_socket) = tokio::join!(sink.connect_driver(), async {
                        let mut socket = accept_mqtt_connect(&listener).await;
                        send_mqtt5_connack(&mut socket, 4096, false).await;
                        socket
                    });
                    let mut driver = driver.unwrap();
                    let mut socket = if reconnect {
                        drop(first_socket);
                        accept_mqtt_connect(&listener).await
                    } else {
                        first_socket
                    };

                    if batch_active {
                        assert_eq!(driver.begin_batch().await.unwrap(), 4096);
                    }
                    socket.write_all(packet).await.unwrap();
                    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
                    if batch_active {
                        // Model a completed window that no longer reads batch events.
                        while driver.events.is_empty() {
                            tokio::task::yield_now().await;
                        }
                        driver.end_batch().await.unwrap();
                    }
                    assert!(
                        timeout(Duration::from_millis(100), listener.accept())
                            .await
                            .is_err(),
                        "the driver must stop reconnecting after {reason}"
                    );

                    let error = driver.begin_batch().await.unwrap_err();
                    assert!(error.is_permanent(), "{reason}: {error}");
                    assert!(
                        matches!(
                            error,
                            Error::InvalidConfigValue(ref message)
                                if message.contains(reason)
                                    && (reason != "ServerMoved" || message.contains("broker_url"))
                        ),
                        "unexpected error for {reason}: {error}"
                    );
                })
                .await
                .expect("the next batch must receive the saved broker error");
            }
        });
    }

    #[test]
    fn given_idle_reconnect_backoff_when_shutting_down_should_skip_reconnect() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = test_config();
                config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                let mut sink = MqttSink::new(1, config);
                sink.retry_delay = Duration::from_secs(60);
                sink.max_retry_delay = sink.retry_delay;

                let (driver, mut socket) = tokio::join!(sink.connect_driver(), async {
                    let mut socket = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut socket, 4096, false).await;
                    socket
                });
                let mut driver = driver.unwrap();
                socket.shutdown().await.unwrap();
                assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);

                tokio::select! {
                    biased;
                    result = listener.accept() => panic!("unexpected reconnect during shutdown: {result:?}"),
                    result = driver.disconnect(Duration::from_secs(1)) => result.unwrap(),
                }
            })
            .await
            .expect("shutdown during idle reconnect backoff must finish");
        });
    }

    #[test]
    fn given_idle_disconnect_when_starting_batch_should_use_reconnected_packet_limit() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = test_config();
                config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                let mut sink = MqttSink::new(1, config);
                sink.retry_delay = Duration::from_millis(1);

                let (driver, first_socket) = tokio::join!(sink.connect_driver(), async {
                    let mut socket = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut socket, 4096, false).await;
                    socket
                });
                let mut driver = driver.unwrap();
                assert_eq!(driver.begin_batch().await.unwrap(), 4096);
                driver.end_batch().await.unwrap();
                drop(first_socket);

                let socket = accept_mqtt_connect(&listener).await;
                let batch_start = driver.begin_batch();
                tokio::pin!(batch_start);
                assert!(
                    timeout(Duration::from_millis(50), &mut batch_start)
                        .await
                        .is_err(),
                    "batch start must wait for the reconnect CONNACK"
                );
                // The batch command can interrupt an idle CONNECT before it receives CONNACK.
                let mut socket = match socket.try_read(&mut [0]) {
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => socket,
                    Ok(0) => accept_mqtt_connect(&listener).await,
                    result => panic!("unexpected data from the reconnecting client: {result:?}"),
                };
                send_mqtt5_connack(&mut socket, 16_384, false).await;
                assert_eq!(batch_start.await.unwrap(), 16_384);
            })
            .await
            .expect("MQTT batch must start after reconnect");
        });
    }

    #[test]
    fn given_mqtt_five_puback_before_disconnect_should_publish_next_record_after_resume() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = test_config();
                config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                let mut sink = MqttSink::new(1, config);
                sink.retry_delay = Duration::from_millis(1);
                let metadata = TopicMetadata {
                    stream: "devices".to_string(),
                    topic: "telemetry".to_string(),
                };

                let broker = async {
                    let mut first = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut first, 128, false).await;
                    let (packet_id, _, payload) = read_test_publish(&mut first).await;
                    assert_eq!(payload, b"first");
                    // Write PUBACK and DISCONNECT together to exercise rumqttc's read batching.
                    first
                        .write_all(&[0x40, 2, packet_id[0], packet_id[1], 0xE0, 0])
                        .await
                        .unwrap();

                    let mut resumed = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut resumed, 128, true).await;
                    let (second_packet_id, _, second_payload) =
                        read_test_publish(&mut resumed).await;
                    assert_eq!(second_payload, b"second");
                    resumed
                        .write_all(&[0x40, 2, second_packet_id[0], second_packet_id[1]])
                        .await
                        .unwrap();
                    resumed
                };

                let (result, _socket) =
                    tokio::join!(sink.publish_messages(&metadata, 1, test_messages()), broker);
                assert_eq!(result.unwrap(), 2);
            })
            .await
            .expect("MQTT batch must finish after PUBACK and DISCONNECT");
        });
    }

    #[test]
    fn given_mqtt_five_keepalive_scan_when_puback_precedes_disconnect_should_confirm_publish() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (broker_sender, mut broker_receiver) = mpsc::unbounded_channel();
            let mut options = Mqtt5Options::new("test-client", Mqtt5Broker::tcp("localhost", 1883));
            let _: &mut _ = options.set_keep_alive(1).set_read_batch_size(1);
            let _: &mut _ = options.set_socket_connector(move |_, _| {
                let broker_sender = broker_sender.clone();
                async move {
                    let (stream, mut broker) = duplex(256);
                    broker.write_all(&[0x20, 3, 0, 0, 0]).await?;
                    broker_sender.send(broker).unwrap();
                    Ok(stream)
                }
            });
            let (client, mut event_loop) = Mqtt5Client::builder(options).try_build().unwrap();
            assert!(matches!(
                event_loop.poll().await.unwrap(),
                Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(_))
            ));
            let mut broker = broker_receiver.recv().await.unwrap();
            let (event_sender, events) = mpsc::channel(2);
            let (commands, _command_receiver) = mpsc::channel(1);
            let mut driver = MqttDriver {
                client: MqttClient::Mqtt5(client),
                events,
                commands,
                task: None,
            };
            let publications = Arc::from([PreparedPublication {
                offset: 0,
                topic: PublicationTopic::Owned("topic".into()),
                payload: Bytes::from_static(b"data"),
                packet_size: 0,
                properties: None,
                expiry_deadline: None,
            }]);
            let qos = rumqttc::QoS::AtLeastOnce;
            let mut state = PublishWindowState::new(1, qos);
            driver
                .enqueue_window(&publications, &[0], qos, false, &mut state)
                .await
                .unwrap();
            let Mqtt5Event::Outgoing(Mqtt5Outgoing::Publish(packet_id)) =
                event_loop.poll().await.unwrap()
            else {
                panic!("expected the outgoing PUBLISH");
            };
            event_sender
                .send(DriverEvent::OutgoingPublish(packet_id))
                .await
                .unwrap();
            assert!(matches!(
                event_loop.poll().await.unwrap(),
                Mqtt5Event::Outgoing(Mqtt5Outgoing::PingReq)
            ));
            tokio::time::advance(Duration::from_secs(1)).await;

            // The first packet gives the network one turn before the expired timer scans the rest.
            let [high, low] = packet_id.to_be_bytes();
            broker
                .write_all(&[0x30, 4, 0, 1, b't', 0, 0x40, 2, high, low, 0xe0, 0])
                .await
                .unwrap();
            assert!(matches!(
                event_loop.poll().await.unwrap(),
                Mqtt5Event::Incoming(Mqtt5Incoming::Publish(_))
            ));
            let error = event_loop.poll().await.unwrap_err();
            assert!(matches!(
                error,
                rumqttc::v5::ConnectionError::MqttState(
                    rumqttc::v5::StateError::ServerDisconnect { .. }
                )
            ));
            assert!(event_loop.pending_is_empty());
            event_sender
                .send(DriverEvent::ConnectionError(mqtt5_connection_error(
                    error, 1,
                )))
                .await
                .unwrap();

            let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
            assert!(matches!(
                driver.drive_window(&mut state, deadline.into_std()).await,
                Ok(PublishWindowProgress::CompleteAfterDisconnect)
            ));
            assert_eq!(state.confirmed_indexes().collect::<Vec<_>>(), [0]);
        });
    }

    #[test]
    fn given_expiring_qos_two_batch_when_interrupted_should_resume_pubrel_and_refresh_publish() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            for wait_for_pubcomp_timeout in [false, true] {
                timeout(Duration::from_secs(8), async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let mut config = test_config();
                    config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                    config.qos = 2;
                    config.max_in_flight = Some(2);
                    config.topic_mode = TopicMode::Dynamic;
                    let mut sink = MqttSink::new(1, config);
                    sink.enable_at_least_once().unwrap();
                    sink.publish_timeout = Duration::from_secs(2);
                    sink.retry_delay = Duration::from_millis(1);
                    let metadata = TopicMetadata {
                        stream: "devices".to_string(),
                        topic: "telemetry".to_string(),
                    };
                    let mut messages = test_messages();
                    for (message, (interval, data)) in
                        messages.iter_mut().zip([(1, "YQ=="), (30, "Yg==")])
                    {
                        let mut envelope = format!(
                            r#"{{"version":1,"topic":"t","properties":{{"message_expiry_interval":{interval}}},"payload_base64":"{data}"}}"#,
                        )
                        .into_bytes();
                        message.payload = Payload::Json(
                            iggy_connector_sdk::json::to_owned_value(&mut envelope).unwrap(),
                        );
                        message.timestamp = IggyTimestamp::now().as_micros();
                    }

                    let broker = async {
                        let mut first = accept_mqtt_connect(&listener).await;
                        send_mqtt5_connack(&mut first, 128, false).await;
                        let mut publish = [0; 14];
                        let _: usize = first.read_exact(&mut publish).await.unwrap();
                        assert_eq!(&publish[..5], &[0x34, 12, 0, 1, b't']);
                        assert_eq!(&publish[7..], &[5, 0x02, 0, 0, 0, 1, b'a']);
                        let packet_id = [publish[5], publish[6]];
                        first
                            .write_all(&[0x50, 2, packet_id[0], packet_id[1]])
                            .await
                            .unwrap();
                        let pubrel = [0x62, 2, packet_id[0], packet_id[1]];
                        let mut packet = [0; 4];
                        let _: usize = first.read_exact(&mut packet).await.unwrap();
                        assert_eq!(packet, pubrel);
                        if wait_for_pubcomp_timeout {
                            // Keep the socket open and withhold PUBCOMP to trigger the sink timeout.
                            assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
                        }
                        drop(first);

                        let mut resumed = accept_mqtt_connect(&listener).await;
                        if !wait_for_pubcomp_timeout {
                            tokio::time::sleep(Duration::from_millis(1100)).await;
                        }
                        send_mqtt5_connack(&mut resumed, 128, true).await;
                        let _: usize = resumed.read_exact(&mut packet).await.unwrap();
                        assert_eq!(packet, pubrel);
                        resumed
                            .write_all(&[0x70, 2, packet_id[0], packet_id[1]])
                            .await
                            .unwrap();

                        let _: usize = resumed.read_exact(&mut publish).await.unwrap();
                        assert_eq!(&publish[..5], &[0x34, 12, 0, 1, b't']);
                        assert_eq!(&publish[7..9], &[5, 0x02]);
                        assert_eq!(publish[13], b'b');
                        let first_interval = u32::from_be_bytes(publish[9..13].try_into().unwrap());
                        drop(resumed);

                        let mut fresh = accept_mqtt_connect(&listener).await;
                        tokio::time::sleep(Duration::from_millis(1100)).await;
                        send_mqtt5_connack(&mut fresh, 128, false).await;
                        let _: usize = fresh.read_exact(&mut publish).await.unwrap();
                        assert_eq!(&publish[..5], &[0x34, 12, 0, 1, b't']);
                        assert_eq!(&publish[7..9], &[5, 0x02]);
                        assert_eq!(publish[13], b'b');
                        let retry_interval = u32::from_be_bytes(publish[9..13].try_into().unwrap());
                        assert!((1..first_interval).contains(&retry_interval));
                        let [high, low] = [publish[5], publish[6]];
                        fresh.write_all(&[0x50, 2, high, low]).await.unwrap();
                        let _: usize = fresh.read_exact(&mut packet).await.unwrap();
                        assert_eq!(packet, [0x62, 2, high, low]);
                        fresh.write_all(&[0x70, 2, high, low]).await.unwrap();
                        fresh
                    };

                    let (result, _socket) =
                        tokio::join!(sink.publish_messages(&metadata, 1, messages), broker);
                    assert_eq!(result.unwrap(), 2);
                })
                .await
                .expect("MQTT batch must finish after resuming PUBREL and retrying PUBLISH");
            }
        });
    }

    #[test]
    fn given_lower_receive_maximum_on_resumed_session_should_retry_with_new_packet_id() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = test_config();
                config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                config.max_in_flight = Some(2);
                let mut sink = MqttSink::new(1, config);
                sink.retry_delay = Duration::from_millis(1);
                let metadata = TopicMetadata {
                    stream: "devices".to_string(),
                    topic: "telemetry".to_string(),
                };

                let broker = async {
                    let mut first = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack_with_receive_maximum(&mut first, 2, false).await;
                    let (packet_id, _, payload) = read_test_publish(&mut first).await;
                    assert_eq!(packet_id, [0, 1]);
                    assert_eq!(payload, b"first");
                    first.write_all(&[0x40, 2, 0, 1]).await.unwrap();

                    let (second_packet_id, _, second_payload) = read_test_publish(&mut first).await;
                    assert_eq!(second_packet_id, [0, 2]);
                    assert_eq!(second_payload, b"second");
                    drop(first);

                    let mut resumed = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack_with_receive_maximum(&mut resumed, 1, true).await;
                    assert_eq!(resumed.read(&mut [0]).await.unwrap(), 0);

                    let mut fresh = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack_with_receive_maximum(&mut fresh, 1, false).await;
                    let (retried_packet_id, flags, retried_payload) =
                        read_test_publish(&mut fresh).await;
                    assert_eq!(retried_packet_id, [0, 1]);
                    assert_eq!(flags, 0x32);
                    assert_eq!(retried_payload, b"second");
                    fresh.write_all(&[0x40, 2, 0, 1]).await.unwrap();
                    fresh
                };

                let (result, _socket) =
                    tokio::join!(sink.publish_messages(&metadata, 1, test_messages()), broker);
                assert_eq!(result.unwrap(), 2);
            })
            .await
            .expect("MQTT batch must finish after Receive Maximum drops");
        });
    }

    #[test]
    fn given_smaller_limit_on_resumed_session_should_apply_oversized_record_policy() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            for oversized_index in [0, 1] {
                for skip in [false, true] {
                    timeout(Duration::from_secs(5), async {
                        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let mut config = test_config();
                        config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                        config.skip_undeliverable_records = skip;
                        let mut sink = MqttSink::new(1, config);
                        sink.enable_at_least_once().unwrap();
                        sink.retry_delay = Duration::from_millis(1);
                        let metadata = TopicMetadata {
                            stream: "devices".to_string(),
                            topic: "telemetry".to_string(),
                        };
                        let mut messages = test_messages();
                        messages[oversized_index].payload = Payload::Raw(vec![b'x'; 64]);
                        let oversized_offset = messages[oversized_index].offset;

                        let broker = async {
                            let mut first = accept_mqtt_connect(&listener).await;
                            send_mqtt5_connack(&mut first, 128, false).await;
                            let (_, first_flags, first_payload) =
                                read_test_publish(&mut first).await;
                            assert_eq!(first_flags, 0x32);
                            assert_eq!(
                                first_payload.len(),
                                if oversized_index == 0 { 64 } else { 5 }
                            );
                            drop(first);

                            let mut resumed = accept_mqtt_connect(&listener).await;
                            send_mqtt5_connack(&mut resumed, 32, true).await;
                            if oversized_index == 1 {
                                let (packet_id, flags, payload) =
                                    read_test_publish(&mut resumed).await;
                                assert_eq!(flags, 0x3A);
                                assert_eq!(payload, b"first");
                                resumed
                                    .write_all(&[0x40, 2, packet_id[0], packet_id[1]])
                                    .await
                                    .unwrap();
                            } else {
                                assert_eq!(resumed.read(&mut [0]).await.unwrap(), 0);
                                resumed = accept_mqtt_connect(&listener).await;
                                send_mqtt5_connack(&mut resumed, 40, false).await;
                                if skip {
                                    let (packet_id, flags, payload) =
                                        read_test_publish(&mut resumed).await;
                                    assert_eq!(flags, 0x32);
                                    assert_eq!(payload, b"second");
                                    resumed
                                        .write_all(&[0x40, 2, packet_id[0], packet_id[1]])
                                        .await
                                        .unwrap();
                                }
                            }
                            resumed
                        };

                        let (result, _socket) =
                            tokio::join!(sink.publish_messages(&metadata, 1, messages), broker);
                        if skip {
                            assert_eq!(result.unwrap(), 1);
                        } else {
                            assert!(matches!(
                                result,
                                Err(Error::InvalidRecordValue(message))
                                    if message.contains(&format!("offset: {oversized_offset}"))
                                        && message.contains(if oversized_index == 0 {
                                            "max_packet_size: 40"
                                        } else {
                                            "max_packet_size: 32"
                                        })
                            ));
                        }
                        assert_eq!(sink.in_flight_publications.load(Ordering::Relaxed), 0);
                    })
                    .await
                    .expect("MQTT batch must apply the reduced packet limit");
                }
            }
        });
    }

    #[test]
    fn given_confirmed_large_qos_two_publish_when_session_resets_should_retry_only_pending() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = test_config();
                config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                config.qos = 2;
                config.max_in_flight = Some(2);
                let mut sink = MqttSink::new(1, config);
                sink.enable_at_least_once().unwrap();
                sink.retry_delay = Duration::from_millis(1);
                let metadata = TopicMetadata {
                    stream: "devices".to_string(),
                    topic: "telemetry".to_string(),
                };
                let mut messages = test_messages();
                messages[1].payload = Payload::Raw(vec![b'x'; 64]);

                let broker = async {
                    let mut first = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut first, 128, false).await;
                    let (pending_id, pending_flags, pending_payload) =
                        read_test_publish(&mut first).await;
                    assert_eq!(pending_flags, 0x34);
                    assert_eq!(pending_payload, b"first");
                    let (confirmed_id, confirmed_flags, confirmed_payload) =
                        read_test_publish(&mut first).await;
                    assert_eq!(confirmed_flags, 0x34);
                    assert_eq!(confirmed_payload, vec![b'x'; 64]);

                    for packet_id in [pending_id, confirmed_id] {
                        first
                            .write_all(&[0x50, 2, packet_id[0], packet_id[1]])
                            .await
                            .unwrap();
                        let mut packet = [0; 4];
                        let _: usize = first.read_exact(&mut packet).await.unwrap();
                        assert_eq!(packet, [0x62, 2, packet_id[0], packet_id[1]]);
                    }
                    first
                        .write_all(&[0x70, 2, confirmed_id[0], confirmed_id[1]])
                        .await
                        .unwrap();
                    drop(first);

                    let mut reset = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut reset, 32, false).await;
                    assert_eq!(reset.read(&mut [0]).await.unwrap(), 0);

                    let mut fresh = accept_mqtt_connect(&listener).await;
                    send_mqtt5_connack(&mut fresh, 32, false).await;
                    let (packet_id, flags, payload) = read_test_publish(&mut fresh).await;
                    assert_eq!(flags, 0x34);
                    assert_eq!(payload, b"first");
                    fresh
                        .write_all(&[0x50, 2, packet_id[0], packet_id[1]])
                        .await
                        .unwrap();
                    let mut packet = [0; 4];
                    let _: usize = fresh.read_exact(&mut packet).await.unwrap();
                    assert_eq!(packet, [0x62, 2, packet_id[0], packet_id[1]]);
                    fresh
                        .write_all(&[0x70, 2, packet_id[0], packet_id[1]])
                        .await
                        .unwrap();
                    fresh
                };

                let (result, _socket) =
                    tokio::try_join!(sink.publish_messages(&metadata, 1, messages), async {
                        Ok(broker.await)
                    })
                    .unwrap();
                assert_eq!(result, 2);
                assert_eq!(sink.in_flight_publications.load(Ordering::Relaxed), 0);
            })
            .await
            .expect("MQTT batch must finish after retrying the pending publication");
        });
    }

    #[test]
    fn given_mqtt_five_receive_maximum_when_waiting_to_publish_should_skip_expired_envelope() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime must start");
        runtime.block_on(async {
            timeout(Duration::from_secs(5), async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut config = test_config();
                config.broker_url = format!("mqtt://{}", listener.local_addr().unwrap());
                config.clean_start = true;
                config.max_in_flight = Some(3);
                let sink = MqttSink::new(1, config);
                let (driver, socket) = tokio::join!(sink.connect_driver(), async {
                    let mut socket = accept_mqtt_connect(&listener).await;
                    // CONNACK with Receive Maximum = 1.
                    socket
                        .write_all(&[0x20, 6, 0, 0, 3, 0x21, 0, 1])
                        .await
                        .unwrap();
                    socket
                });
                let mut driver = driver.unwrap();
                let mut socket = socket;
                let _: usize = driver.begin_batch().await.unwrap();

                let now = u128::from(IggyTimestamp::now().as_micros());
                let publication =
                    |payload: &'static [u8], expiry_deadline: Option<u128>| PreparedPublication {
                        offset: 0,
                        topic: PublicationTopic::Owned("t".to_string()),
                        payload: Bytes::from_static(payload),
                        packet_size: 0,
                        properties: expiry_deadline.map(|_| {
                            rumqttc::v5::mqttbytes::v5::PublishProperties {
                                message_expiry_interval: Some(42),
                                ..Default::default()
                            }
                        }),
                        expiry_deadline,
                    };
                let publications = Arc::from([
                    publication(b"a", None),
                    publication(b"outside the window", None),
                    publication(b"b", Some(now + 500_000)),
                    publication(b"c", Some(now + 8_000_000)),
                ]);
                let qos = rumqttc::QoS::AtLeastOnce;
                let mut state = PublishWindowState::new(3, qos);
                driver
                    .enqueue_window(&publications, &[0, 2, 3], qos, false, &mut state)
                    .await
                    .unwrap();
                let deadline = std::time::Instant::now() + Duration::from_secs(4);

                let broker = async {
                    let mut first_packet = [0; 9];
                    let _: usize = socket.read_exact(&mut first_packet).await.unwrap();
                    assert_eq!(&first_packet[..5], &[0x32, 7, 0, 1, b't']);
                    assert_eq!(first_packet[8], b'a');
                    tokio::time::sleep(Duration::from_millis(550)).await;
                    socket
                        .write_all(&[0x40, 2, first_packet[5], first_packet[6]])
                        .await
                        .unwrap();

                    let mut last = [0; 14];
                    let _: usize = socket.read_exact(&mut last).await.unwrap();
                    assert_eq!(&last[..5], &[0x32, 12, 0, 1, b't']);
                    assert_eq!(&last[7..9], &[5, 0x02]);
                    let interval = u32::from_be_bytes(last[9..13].try_into().unwrap());
                    assert!((1..=8).contains(&interval));
                    assert_eq!(last[13], b'c');
                    socket
                        .write_all(&[0x40, 2, last[5], last[6]])
                        .await
                        .unwrap();
                };
                let delivery = async {
                    assert!(matches!(
                        driver.drive_window(&mut state, deadline).await,
                        Ok(PublishWindowProgress::Expired(1))
                    ));
                    assert!(matches!(
                        driver.drive_window(&mut state, deadline).await,
                        Ok(PublishWindowProgress::Complete)
                    ));
                };
                tokio::join!(broker, delivery);
            })
            .await
            .expect("MQTT window must finish");
        });
    }

    async fn accept_mqtt_connect(listener: &TcpListener) -> TcpStream {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), 0x10);
        let len = socket.read_u8().await.unwrap();
        assert!(
            len < 128,
            "test CONNECT must use a one-byte remaining length"
        );
        let _: usize = socket
            .read_exact(&mut vec![0; usize::from(len)])
            .await
            .unwrap();
        socket
    }

    async fn read_test_publish(socket: &mut TcpStream) -> ([u8; 2], u8, Vec<u8>) {
        let flags = socket.read_u8().await.unwrap();
        assert_eq!(flags >> 4, 3);
        let len = socket.read_u8().await.unwrap();
        assert!(len < 128);
        let mut body = vec![0; usize::from(len)];
        let _: usize = socket.read_exact(&mut body).await.unwrap();
        let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let packet_id = [body[2 + topic_len], body[3 + topic_len]];
        assert_eq!(body[4 + topic_len], 0);
        (packet_id, flags, body.split_off(5 + topic_len))
    }

    async fn send_mqtt5_connack(
        socket: &mut TcpStream,
        max_packet_size: u32,
        session_present: bool,
    ) {
        // CONNACK with a single Maximum Packet Size property.
        let mut packet = [0x20, 8, u8::from(session_present), 0, 5, 0x27, 0, 0, 0, 0];
        packet[6..].copy_from_slice(&max_packet_size.to_be_bytes());
        socket.write_all(&packet).await.unwrap();
    }

    async fn send_mqtt5_connack_with_receive_maximum(
        socket: &mut TcpStream,
        receive_maximum: u16,
        session_present: bool,
    ) {
        let mut packet = [0x20, 6, u8::from(session_present), 0, 3, 0x21, 0, 0];
        packet[6..].copy_from_slice(&receive_maximum.to_be_bytes());
        socket.write_all(&packet).await.unwrap();
    }
}
