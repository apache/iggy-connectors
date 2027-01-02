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

use async_trait::async_trait;
use bytes::Bytes;
use iggy::prelude::Consumer;
use iggy_common::{ConsumerOffsetClient, Identifier};
use iggy_connector_sdk::Schema;
use iggy_connector_testing::mqtt::{
    DEFAULT_IGGY_TOPIC, DEFAULT_TEST_STREAM, INVALID_MQTT_PASSWORD, MQTT_PASSWORD, MQTT_USERNAME,
    MqttBrokerContainer,
};
use integration::harness::{TestBinaryError, TestFixture, TestHarness};
use rumqttc_v4::{
    AsyncClient as Mqtt311Client, Broker as Mqtt311Broker, Event as Mqtt311Event,
    EventLoop as Mqtt311EventLoop, Incoming as Mqtt311Incoming, MqttOptions as Mqtt311Options,
    SubscribeReasonCode as Mqtt311SubscribeReasonCode, mqttbytes::QoS as Mqtt311Qos,
};
use rumqttc_v5::{
    AsyncClient as Mqtt5Client, Broker as Mqtt5Broker, BrokerSessionResumePolicy,
    Event as Mqtt5Event, EventLoop as Mqtt5EventLoop, Incoming as Mqtt5Incoming,
    MqttOptions as Mqtt5Options, Outgoing as Mqtt5Outgoing,
    mqttbytes::{
        FixedHeader, QoS as Mqtt5Qos,
        v5::{Publish, PublishProperties, SubscribeReasonCode as Mqtt5SubscribeReasonCode},
    },
};
use std::{
    collections::{HashMap, HashSet},
    io,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};
use url::Url;

const DEFAULT_SINK_TOPIC: &str = "iggy.messages";
const SINK_CONSUMER_GROUP: &str = "mqtt_sink_test_cg";
const SINK_CLIENT_ID: &str = "iggy-mqtt-integration-sink";
const SUBSCRIBER_CLIENT_ID: &str = "iggy-mqtt-integration-sink-subscriber";
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(10);
const MAXIMUM_TEST_PACKET_SIZE: usize = 1024 * 1024;

const ENV_SINK_BROKER_URL: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_BROKER_URL";
const ENV_SINK_CLIENT_ID: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_CLIENT_ID";
const ENV_SINK_CLEAN_START: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_CLEAN_START";
const ENV_SINK_KEEP_ALIVE: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_KEEP_ALIVE";
const ENV_SINK_MAX_IN_FLIGHT: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_MAX_IN_FLIGHT";
const ENV_SINK_MAX_RETRIES: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_MAX_RETRIES";
const ENV_SINK_PASSWORD: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_PASSWORD";
const ENV_SINK_PROTOCOL: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_PROTOCOL";
const ENV_SINK_QOS: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_QOS";
const ENV_SINK_TOPIC: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_TOPIC";
const ENV_SINK_TOPIC_MODE: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_TOPIC_MODE";
const ENV_SINK_TOPIC_TEMPLATE: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_TOPIC_TEMPLATE";
const ENV_SINK_FALLBACK_TOPIC: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_FALLBACK_TOPIC";
const ENV_SINK_USERNAME: &str = "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_USERNAME";
const ENV_SINK_PATH: &str = "IGGY_CONNECTORS_SINK_MQTT_PATH";
const ENV_SINK_STREAMS_0_CONSUMER_GROUP: &str =
    "IGGY_CONNECTORS_SINK_MQTT_STREAMS_0_CONSUMER_GROUP";
const ENV_SINK_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SINK_MQTT_STREAMS_0_SCHEMA";
const ENV_SINK_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SINK_MQTT_STREAMS_0_STREAM";
const ENV_SINK_STREAMS_0_TOPICS: &str = "IGGY_CONNECTORS_SINK_MQTT_STREAMS_0_TOPICS";

pub struct MqttSinkFixture {
    broker: MqttBrokerContainer,
    subscriber: Mutex<MqttSubscriber>,
    protocol: MqttProtocol,
    qos: u8,
    schema: Schema,
    max_in_flight: usize,
    keep_alive: Duration,
    max_retries: usize,
    password: String,
    topic: Option<String>,
    topic_mode: MqttTopicMode,
    topic_template: Option<String>,
    fallback_topic: Option<String>,
}

#[derive(Clone, Copy)]
enum MqttProtocol {
    Mqtt311,
    Mqtt5,
}

#[derive(Clone, Copy)]
enum MqttTopicMode {
    Static,
    Template,
    Dynamic,
}

struct MqttRoutingConfig {
    topic_mode: MqttTopicMode,
    topic: Option<String>,
    topic_template: Option<String>,
    fallback_topic: Option<String>,
    subscription_filters: Vec<String>,
}

impl MqttTopicMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Static => "static",
            Self::Template => "template",
            Self::Dynamic => "dynamic",
        }
    }
}

pub struct ReceivedMqttPublication {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
    pub properties: Option<PublishProperties>,
}

impl MqttSinkFixture {
    async fn start(
        protocol: MqttProtocol,
        qos: u8,
        schema: Schema,
        max_in_flight: usize,
    ) -> Result<Self, TestBinaryError> {
        Self::start_with_routing(
            protocol,
            qos,
            schema,
            max_in_flight,
            MqttRoutingConfig {
                topic_mode: MqttTopicMode::Static,
                topic: Some(DEFAULT_SINK_TOPIC.to_string()),
                topic_template: None,
                fallback_topic: None,
                subscription_filters: vec![DEFAULT_SINK_TOPIC.to_string()],
            },
        )
        .await
    }

    async fn start_with_routing(
        protocol: MqttProtocol,
        qos: u8,
        schema: Schema,
        max_in_flight: usize,
        routing: MqttRoutingConfig,
    ) -> Result<Self, TestBinaryError> {
        let MqttRoutingConfig {
            topic_mode,
            topic,
            topic_template,
            fallback_topic,
            subscription_filters,
        } = routing;
        let broker = MqttBrokerContainer::start().await?;
        let subscriber =
            MqttSubscriber::connect(&broker.broker_url, protocol, &subscription_filters).await?;
        Ok(Self {
            broker,
            subscriber: Mutex::new(subscriber),
            protocol,
            qos,
            schema,
            max_in_flight,
            keep_alive: Duration::from_secs(30),
            max_retries: 5,
            password: MQTT_PASSWORD.to_string(),
            topic,
            topic_mode,
            topic_template,
            fallback_topic,
        })
    }

    async fn start_with_keep_alive(
        protocol: MqttProtocol,
        qos: u8,
        schema: Schema,
        keep_alive: Duration,
        max_retries: usize,
    ) -> Result<Self, TestBinaryError> {
        let mut fixture = Self::start(protocol, qos, schema, 1).await?;
        fixture.keep_alive = keep_alive;
        fixture.max_retries = max_retries;
        Ok(fixture)
    }

    pub async fn receive_messages(&self, count: usize) -> Result<Vec<Vec<u8>>, TestBinaryError> {
        Ok(self
            .receive_publications(count)
            .await?
            .into_iter()
            .map(|publication| publication.payload)
            .collect())
    }

    pub async fn receive_publications(
        &self,
        count: usize,
    ) -> Result<Vec<ReceivedMqttPublication>, TestBinaryError> {
        self.subscriber
            .lock()
            .await
            .receive_publications(count)
            .await
    }

    pub async fn receive_until_payloads(
        &self,
        expected_payloads: &[Vec<u8>],
        forbidden_payload: Option<&[u8]>,
    ) -> Result<(), TestBinaryError> {
        self.subscriber
            .lock()
            .await
            .receive_until_payloads(expected_payloads, forbidden_payload)
            .await
    }

    pub async fn deny_sink_publications(&self) -> Result<(), TestBinaryError> {
        self.broker
            .deny_publish(MQTT_USERNAME, DEFAULT_SINK_TOPIC)
            .await
    }
}

#[async_trait]
impl TestFixture for MqttSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Self::start(MqttProtocol::Mqtt5, 1, Schema::Json, 1).await
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([
            (
                ENV_SINK_BROKER_URL.to_string(),
                self.broker.broker_url.clone(),
            ),
            (ENV_SINK_CLIENT_ID.to_string(), SINK_CLIENT_ID.to_string()),
            (
                ENV_SINK_KEEP_ALIVE.to_string(),
                format!("{}s", self.keep_alive.as_secs()),
            ),
            (ENV_SINK_PASSWORD.to_string(), self.password.clone()),
            (
                ENV_SINK_PROTOCOL.to_string(),
                match self.protocol {
                    MqttProtocol::Mqtt311 => "mqtt311",
                    MqttProtocol::Mqtt5 => "mqtt5",
                }
                .to_string(),
            ),
            (ENV_SINK_QOS.to_string(), self.qos.to_string()),
            (
                ENV_SINK_TOPIC_MODE.to_string(),
                self.topic_mode.as_str().to_string(),
            ),
            (
                ENV_SINK_MAX_IN_FLIGHT.to_string(),
                self.max_in_flight.to_string(),
            ),
            (
                ENV_SINK_MAX_RETRIES.to_string(),
                self.max_retries.to_string(),
            ),
            (ENV_SINK_USERNAME.to_string(), MQTT_USERNAME.to_string()),
            (
                ENV_SINK_STREAMS_0_STREAM.to_string(),
                DEFAULT_TEST_STREAM.to_string(),
            ),
            (
                ENV_SINK_STREAMS_0_TOPICS.to_string(),
                format!("[{DEFAULT_IGGY_TOPIC}]"),
            ),
            (
                ENV_SINK_STREAMS_0_SCHEMA.to_string(),
                self.schema.to_string(),
            ),
            (
                ENV_SINK_STREAMS_0_CONSUMER_GROUP.to_string(),
                SINK_CONSUMER_GROUP.to_string(),
            ),
            (
                ENV_SINK_PATH.to_string(),
                "libiggy_connector_mqtt_sink".to_string(),
            ),
        ])
        .into_iter()
        .chain(
            self.topic
                .as_ref()
                .map(|topic| (ENV_SINK_TOPIC.to_string(), topic.clone())),
        )
        .chain(
            self.topic_template
                .as_ref()
                .map(|template| (ENV_SINK_TOPIC_TEMPLATE.to_string(), template.clone())),
        )
        .chain(
            self.fallback_topic
                .as_ref()
                .map(|topic| (ENV_SINK_FALLBACK_TOPIC.to_string(), topic.clone())),
        )
        .collect()
    }
}

pub struct MqttSinkIdleFixture {
    inner: MqttSinkFixture,
    proxy_url: String,
    idle_ping: Mutex<oneshot::Receiver<()>>,
    proxy_task: JoinHandle<io::Result<()>>,
}

impl MqttSinkIdleFixture {
    pub async fn wait_for_idle_ping(&self) {
        let result = timeout(RECEIVE_TIMEOUT, &mut *self.idle_ping.lock().await).await;
        result
            .expect("the sink must send an idle PINGREQ before the deadline")
            .expect("the original MQTT connection must complete the idle ping");
    }
}

impl std::ops::Deref for MqttSinkIdleFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Drop for MqttSinkIdleFixture {
    fn drop(&mut self) {
        self.proxy_task.abort();
    }
}

#[async_trait]
impl TestFixture for MqttSinkIdleFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let inner = MqttSinkFixture::start_with_keep_alive(
            MqttProtocol::Mqtt5,
            1,
            Schema::Json,
            Duration::from_secs(5),
            0,
        )
        .await?;
        let broker_url = Url::parse(&inner.broker.broker_url).expect("broker URL must parse");
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("MQTT test proxy must bind");
        let proxy_url = format!(
            "mqtt://{}",
            listener
                .local_addr()
                .expect("proxy listener must have a local address")
        );
        let (idle_ping_tx, idle_ping) = oneshot::channel();
        let proxy_task = tokio::spawn(async move {
            let (mut sink, _) = listener.accept().await?;
            // The subscriber can only receive publications from this connection.
            drop(listener);
            let mut broker = TcpStream::connect((
                broker_url.host_str().expect("broker URL must have a host"),
                broker_url.port().expect("broker URL must have a port"),
            ))
            .await?;
            let _: bool = forward_mqtt_handshake(&mut sink, &mut broker).await?;

            let (ping, _) = read_mqtt_packet(&mut sink).await?;
            assert_eq!(ping, [0xc0, 0], "the sink must send PINGREQ while idle");
            broker.write_all(&ping).await?;
            let (response, _) = read_mqtt_packet(&mut broker).await?;
            assert_eq!(response, [0xd0, 0], "the broker must reply with PINGRESP");
            sink.write_all(&response).await?;
            let _: Option<()> = idle_ping_tx.send(()).ok();

            let _: (u64, u64) = tokio::io::copy_bidirectional(&mut sink, &mut broker).await?;
            Ok(())
        });
        Ok(Self {
            inner,
            proxy_url,
            idle_ping: Mutex::new(idle_ping),
            proxy_task,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        let _: Option<String> = envs.insert(ENV_SINK_BROKER_URL.to_owned(), self.proxy_url.clone());
        envs
    }
}

pub struct MqttSinkRawSchemaFixture {
    inner: MqttSinkFixture,
}

impl std::ops::Deref for MqttSinkRawSchemaFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl std::ops::DerefMut for MqttSinkRawSchemaFixture {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

#[async_trait]
impl TestFixture for MqttSinkRawSchemaFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: MqttSinkFixture::start(MqttProtocol::Mqtt5, 1, Schema::Raw, 1).await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

macro_rules! mqtt_sink_fixture {
    ($name:ident, $protocol:expr, $qos:expr, $max_in_flight:expr) => {
        pub struct $name {
            inner: MqttSinkFixture,
        }

        impl std::ops::Deref for $name {
            type Target = MqttSinkFixture;

            fn deref(&self) -> &Self::Target {
                &self.inner
            }
        }

        impl std::ops::DerefMut for $name {
            fn deref_mut(&mut self) -> &mut Self::Target {
                &mut self.inner
            }
        }

        #[async_trait]
        impl TestFixture for $name {
            async fn setup() -> Result<Self, TestBinaryError> {
                Ok(Self {
                    inner: MqttSinkFixture::start($protocol, $qos, Schema::Json, $max_in_flight)
                        .await?,
                })
            }

            fn connectors_runtime_envs(&self) -> HashMap<String, String> {
                self.inner.connectors_runtime_envs()
            }
        }
    };
}

mqtt_sink_fixture!(Mqtt311SinkQosZeroFixture, MqttProtocol::Mqtt311, 0, 1);
mqtt_sink_fixture!(Mqtt311SinkQosOneFixture, MqttProtocol::Mqtt311, 1, 1);
mqtt_sink_fixture!(Mqtt311SinkQosTwoFixture, MqttProtocol::Mqtt311, 2, 1);
mqtt_sink_fixture!(MqttSinkQosZeroFixture, MqttProtocol::Mqtt5, 0, 1);
mqtt_sink_fixture!(MqttSinkQosTwoFixture, MqttProtocol::Mqtt5, 2, 3);

pub type MqttSinkRestartFixture = MqttSinkInterruptedFixture<true, false>;
pub type MqttSinkResumedSessionFixture = MqttSinkInterruptedFixture<false, true>;
pub type MqttSinkNewSessionFixture = MqttSinkInterruptedFixture<false, false>;
pub const INTERRUPTED_MESSAGE_EXPIRY_SECS: u64 = 5;
pub type MqttSinkExpiredPublicationFixture =
    MqttSinkInterruptedFixture<false, false, INTERRUPTED_MESSAGE_EXPIRY_SECS>;

pub struct MqttSinkInterruptedFixture<
    const RESTART: bool,
    const RESUME: bool,
    const EXPIRY_SECS: u64 = 0,
> {
    inner: MqttSinkFixture,
    proxy_url: String,
    interrupted: Mutex<Option<oneshot::Receiver<()>>>,
    session_present: Mutex<Option<oneshot::Receiver<bool>>>,
    proxy_task: JoinHandle<io::Result<()>>,
}

impl<const RESTART: bool, const RESUME: bool, const EXPIRY_SECS: u64>
    MqttSinkInterruptedFixture<RESTART, RESUME, EXPIRY_SECS>
{
    pub async fn receive_baseline(&self, payload: Vec<u8>) {
        self.inner
            .receive_until_payloads(&[payload], None)
            .await
            .expect("the broker must receive the baseline publication before interruption");
    }

    pub async fn wait_for_interruption(&self) {
        let interrupted = self
            .interrupted
            .lock()
            .await
            .take()
            .expect("fixture signal must be available");
        timeout(RECEIVE_TIMEOUT, interrupted)
            .await
            .expect("the sink must send a PUBLISH")
            .expect("the proxy must intercept the PUBLISH before it reaches the broker");
    }

    pub async fn assert_recovery(&self, payloads: &[Vec<u8>], forbidden_payload: Option<&[u8]>) {
        let session_present = self
            .session_present
            .lock()
            .await
            .take()
            .expect("fixture signal must be available");
        assert_eq!(
            timeout(RECEIVE_TIMEOUT, session_present)
                .await
                .expect("the sink must reconnect and retransmit if the session resumed")
                .expect("the proxy must observe CONNACK and any required retransmission"),
            RESUME
        );
        self.inner
            .receive_until_payloads(payloads, forbidden_payload)
            .await
            .expect("every original publication must reach the broker after interruption");
    }

    pub async fn assert_recovery_and_stored_offset(
        &self,
        harness: &TestHarness,
        payloads: &[Vec<u8>],
        expected_offset: u64,
    ) {
        self.assert_recovery(payloads, None).await;
        self.wait_for_stored_offset(harness, expected_offset).await;
    }

    pub async fn wait_for_stored_offset(&self, harness: &TestHarness, expected_offset: u64) {
        let client = harness
            .root_client()
            .await
            .expect("root client must connect");
        let consumer =
            Consumer::group(Identifier::named(SINK_CONSUMER_GROUP).expect("valid consumer group"));
        let stream = Identifier::named(DEFAULT_TEST_STREAM).expect("valid stream name");
        let topic = Identifier::named(DEFAULT_IGGY_TOPIC).expect("valid topic name");

        let stored = timeout(RECEIVE_TIMEOUT, async {
            loop {
                let offset = client
                    .get_consumer_offset(&consumer, &stream, &topic, Some(0))
                    .await
                    .expect("consumer offset lookup must succeed");
                if offset.is_some_and(|offset| offset.stored_offset == expected_offset) {
                    return;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(
            stored.is_ok(),
            "Iggy must store consumer offset {expected_offset}"
        );
    }
}

impl<const RESTART: bool, const RESUME: bool, const EXPIRY_SECS: u64> Drop
    for MqttSinkInterruptedFixture<RESTART, RESUME, EXPIRY_SECS>
{
    fn drop(&mut self) {
        self.proxy_task.abort();
    }
}

#[async_trait]
impl<const RESTART: bool, const RESUME: bool, const EXPIRY_SECS: u64> TestFixture
    for MqttSinkInterruptedFixture<RESTART, RESUME, EXPIRY_SECS>
{
    async fn setup() -> Result<Self, TestBinaryError> {
        let mut inner = MqttSinkFixture::start(MqttProtocol::Mqtt5, 1, Schema::Json, 3).await?;
        if EXPIRY_SECS > 0 {
            inner.topic_mode = MqttTopicMode::Dynamic;
            inner.fallback_topic = inner.topic.take();
        }
        let broker_url = Url::parse(&inner.broker.broker_url).expect("broker URL must parse");
        let broker_address = (
            broker_url
                .host_str()
                .expect("broker URL must have a host")
                .to_owned(),
            broker_url.port().expect("broker URL must have a port"),
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("MQTT test proxy must bind");
        let proxy_url = format!(
            "mqtt://{}",
            listener
                .local_addr()
                .expect("proxy listener must have a local address")
        );
        let (interrupted_tx, interrupted_rx) = oneshot::channel();
        let (session_tx, session_rx) = oneshot::channel();
        let proxy_task = tokio::spawn(async move {
            let mut interrupted_tx = Some(interrupted_tx);
            let mut interrupted_publish = None;
            let mut session_tx = Some(session_tx);
            loop {
                let (mut sink, _) = listener.accept().await?;
                let mut broker_stream =
                    TcpStream::connect((broker_address.0.as_str(), broker_address.1)).await?;
                let session_present = forward_mqtt_handshake(&mut sink, &mut broker_stream).await?;
                if let Some(interrupted_tx) = interrupted_tx.take() {
                    if RESTART {
                        // Let the runtime save an offset before interrupting the next batch.
                        let (baseline, _) = read_mqtt_packet(&mut sink).await?;
                        assert_eq!(baseline[0] >> 4, 3, "the sink must publish the baseline");
                        broker_stream.write_all(&baseline).await?;
                        let (ack, _) = read_mqtt_packet(&mut broker_stream).await?;
                        assert_eq!(ack[0], 0x40, "the broker must acknowledge the baseline");
                        sink.write_all(&ack).await?;
                    }
                    let (packet, body) = read_mqtt_packet(&mut sink).await?;
                    assert_eq!(packet[0] >> 4, 3, "the sink must send a PUBLISH");
                    if RESUME {
                        interrupted_publish = Some(decode_publish(&packet, body));
                    }
                    let _: Option<()> = interrupted_tx.send(()).ok();
                    if RESTART {
                        // Keep the connection open without forwarding any PUBLISH until
                        // the sink closes it. The restart must recover from Iggy's offset.
                        let _: u64 = tokio::io::copy(&mut sink, &mut tokio::io::sink()).await?;
                    } else if EXPIRY_SECS > 0 {
                        // Hold the initial PUBLISH past its expiry before forcing a reconnect.
                        sleep(Duration::from_secs(EXPIRY_SECS)).await;
                    }
                } else {
                    if let Some(session_tx) = session_tx.take() {
                        if RESUME && session_present {
                            let original = interrupted_publish
                                .take()
                                .expect("the proxy must capture the interrupted PUBLISH");
                            // Inspect this connection before the proxy can accept another one.
                            let (packet, body) = loop {
                                let (packet, body) = read_mqtt_packet(&mut sink)
                                    .await
                                    .expect("the sink must retransmit on the resumed connection");
                                if packet[0] >> 4 == 3 {
                                    break (packet, body);
                                }
                                broker_stream.write_all(&packet).await?;
                            };
                            let retransmitted = decode_publish(&packet, body);
                            assert_eq!(retransmitted.pkid, original.pkid, "packet ID must match");
                            assert!(retransmitted.dup, "retransmitted PUBLISH must set DUP");
                            assert_eq!(retransmitted.topic, original.topic, "topic must match");
                            assert_eq!(
                                retransmitted.payload, original.payload,
                                "payload must match the interrupted PUBLISH"
                            );
                            broker_stream.write_all(&packet).await?;
                        }
                        let _: Option<()> = session_tx.send(session_present).ok();
                    }
                    let _: (u64, u64) =
                        tokio::io::copy_bidirectional(&mut sink, &mut broker_stream).await?;
                }
            }
        });

        Ok(Self {
            inner,
            proxy_url,
            interrupted: Mutex::new(Some(interrupted_rx)),
            session_present: Mutex::new(Some(session_rx)),
            proxy_task,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.extend([
            (ENV_SINK_BROKER_URL.to_owned(), self.proxy_url.clone()),
            (ENV_SINK_CLEAN_START.to_owned(), "false".to_owned()),
            (
                "IGGY_CONNECTORS_SINK_MQTT_DELIVERY_GUARANTEE".to_owned(),
                "at_least_once".to_owned(),
            ),
            (
                "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_SESSION_EXPIRY_INTERVAL".to_owned(),
                if RESUME || EXPIRY_SECS > 0 {
                    "3600"
                } else {
                    "0"
                }
                .to_owned(),
            ),
        ]);
        if RESTART {
            envs.extend([
                (
                    "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_PUBLISH_TIMEOUT".to_owned(),
                    "3s".to_owned(),
                ),
                (ENV_SINK_MAX_RETRIES.to_owned(), "0".to_owned()),
            ]);
        }
        if EXPIRY_SECS > 0 {
            let _: Option<String> = envs.insert(
                "IGGY_CONNECTORS_SINK_MQTT_PLUGIN_CONFIG_SKIP_UNDELIVERABLE_RECORDS".to_owned(),
                "true".to_owned(),
            );
        }
        envs
    }
}

async fn forward_mqtt_handshake(sink: &mut TcpStream, broker: &mut TcpStream) -> io::Result<bool> {
    let (connect, _) = read_mqtt_packet(sink).await?;
    assert_eq!(connect[0], 0x10, "the first MQTT packet must be CONNECT");
    broker.write_all(&connect).await?;
    let (connack, body) = read_mqtt_packet(broker).await?;
    assert_eq!(connack[0], 0x20, "the broker must send CONNACK");
    assert_eq!(
        connack[body + 1],
        0,
        "the broker must accept the connection"
    );
    sink.write_all(&connack).await?;
    Ok(connack[body] & 1 != 0)
}

fn decode_publish(packet: &[u8], body: usize) -> Publish {
    let header = FixedHeader::new(packet[0], body - 1, packet.len() - body);
    Publish::read(header, Bytes::copy_from_slice(packet)).expect("PUBLISH must decode")
}

async fn read_mqtt_packet(stream: &mut TcpStream) -> io::Result<(Vec<u8>, usize)> {
    let mut packet = vec![stream.read_u8().await?];
    let mut length = 0;
    for shift in [0, 7, 14, 21] {
        let byte = stream.read_u8().await?;
        packet.push(byte);
        length |= usize::from(byte & 0x7f) << shift;
        if length > MAXIMUM_TEST_PACKET_SIZE {
            break;
        }
        if byte & 0x80 == 0 {
            let body = packet.len();
            packet.resize(body + length, 0);
            let _: usize = stream.read_exact(&mut packet[body..]).await?;
            return Ok((packet, body));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid MQTT packet length",
    ))
}

pub struct MqttSinkRetainedSessionFixture {
    inner: MqttSinkFixture,
}

impl std::ops::Deref for MqttSinkRetainedSessionFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for MqttSinkRetainedSessionFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let inner = MqttSinkFixture::start(MqttProtocol::Mqtt5, 2, Schema::Json, 1).await?;
        let url = Url::parse(&inner.broker.broker_url).expect("broker URL must parse");
        let mut options = Mqtt5Options::new(
            SINK_CLIENT_ID,
            Mqtt5Broker::tcp(
                url.host_str().expect("broker URL must have a host"),
                url.port().expect("broker URL must have a port"),
            ),
        );
        let _: &mut Mqtt5Options = options
            .set_credentials(MQTT_USERNAME, MQTT_PASSWORD)
            .set_clean_start(false)
            .set_session_expiry_interval(Some(3600))
            .set_broker_session_resume_policy(BrokerSessionResumePolicy::AllowBrokerOnly);

        for expected_session_present in [false, true] {
            let (client, mut event_loop) = Mqtt5Client::builder(options.clone())
                .try_build()
                .expect("session setup client must build");
            let session_present = timeout(RECEIVE_TIMEOUT, async {
                loop {
                    if let Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(connack)) =
                        event_loop.poll().await.expect("session setup must connect")
                    {
                        break connack.session_present;
                    }
                }
            })
            .await
            .expect("session setup must receive CONNACK");
            assert_eq!(session_present, expected_session_present);
            client.disconnect().await.expect("disconnect must enqueue");
            timeout(RECEIVE_TIMEOUT, async {
                loop {
                    if event_loop.poll().await.expect("disconnect must flush")
                        == Mqtt5Event::Outgoing(Mqtt5Outgoing::Disconnect)
                    {
                        break;
                    }
                }
            })
            .await
            .expect("session setup must disconnect");
        }
        Ok(Self { inner })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        let _: Option<String> = envs.insert(ENV_SINK_CLEAN_START.to_string(), "false".to_string());
        envs
    }
}

pub struct MqttSinkInvalidCredentialsFixture {
    inner: MqttSinkFixture,
}

impl std::ops::Deref for MqttSinkInvalidCredentialsFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for MqttSinkInvalidCredentialsFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let mut inner = MqttSinkFixture::start(MqttProtocol::Mqtt5, 1, Schema::Json, 1).await?;
        inner.password = INVALID_MQTT_PASSWORD.to_string();
        Ok(Self { inner })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

pub struct MqttSinkTemplateTopicFixture {
    inner: MqttSinkFixture,
}

impl std::ops::Deref for MqttSinkTemplateTopicFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for MqttSinkTemplateTopicFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: MqttSinkFixture::start_with_routing(
                MqttProtocol::Mqtt5,
                1,
                Schema::Json,
                1,
                MqttRoutingConfig {
                    topic_mode: MqttTopicMode::Template,
                    topic: None,
                    topic_template: Some("integration/{stream}/{topic}".to_string()),
                    fallback_topic: None,
                    subscription_filters: vec!["integration/#".to_string()],
                },
            )
            .await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

pub struct MqttSinkDynamicTopicFixture {
    inner: MqttSinkFixture,
}

impl std::ops::Deref for MqttSinkDynamicTopicFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for MqttSinkDynamicTopicFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: MqttSinkFixture::start_with_routing(
                MqttProtocol::Mqtt5,
                1,
                Schema::Raw,
                1,
                MqttRoutingConfig {
                    topic_mode: MqttTopicMode::Dynamic,
                    topic: None,
                    topic_template: None,
                    fallback_topic: Some("fallback/{stream}/{topic}".to_string()),
                    subscription_filters: vec![
                        "devices/living-room".to_string(),
                        "fallback/test_stream/test_topic".to_string(),
                    ],
                },
            )
            .await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

pub struct MqttSinkEnvelopeFixture {
    inner: MqttSinkFixture,
}

impl std::ops::Deref for MqttSinkEnvelopeFixture {
    type Target = MqttSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for MqttSinkEnvelopeFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: MqttSinkFixture::start_with_routing(
                MqttProtocol::Mqtt5,
                1,
                Schema::Json,
                1,
                MqttRoutingConfig {
                    topic_mode: MqttTopicMode::Dynamic,
                    topic: None,
                    topic_template: None,
                    fallback_topic: Some("fallback/{stream}/{topic}".to_string()),
                    subscription_filters: vec![
                        "devices/roof/telemetry".to_string(),
                        "devices/valid/one".to_string(),
                        "devices/valid/two".to_string(),
                        "fallback/test_stream/test_topic".to_string(),
                    ],
                },
            )
            .await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.inner.connectors_runtime_envs()
    }
}

enum MqttSubscriber {
    Mqtt311 {
        client: Mqtt311Client,
        event_loop: Box<Mqtt311EventLoop>,
    },
    Mqtt5 {
        client: Mqtt5Client,
        event_loop: Box<Mqtt5EventLoop>,
    },
}

impl MqttSubscriber {
    async fn connect(
        broker_url: &str,
        protocol: MqttProtocol,
        subscription_filters: &[String],
    ) -> Result<Self, TestBinaryError> {
        let url = Url::parse(broker_url).map_err(|error| TestBinaryError::FixtureSetup {
            fixture_type: "MqttSubscriber".to_string(),
            message: format!("Failed to parse MQTT broker URL: {error}"),
        })?;
        let host = url
            .host_str()
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "MqttSubscriber".to_string(),
                message: "MQTT broker URL has no host".to_string(),
            })?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "MqttSubscriber".to_string(),
                message: "MQTT broker URL has no port".to_string(),
            })?;
        let mut subscriber = match protocol {
            MqttProtocol::Mqtt311 => Self::connect_mqtt311(host, port)?,
            MqttProtocol::Mqtt5 => Self::connect_mqtt5(host, port)?,
        };
        for filter in subscription_filters {
            match &subscriber {
                Self::Mqtt311 { client, .. } => client
                    .subscribe(filter, Mqtt311Qos::ExactlyOnce)
                    .await
                    .map_err(|error| error.to_string()),
                Self::Mqtt5 { client, .. } => client
                    .subscribe(filter, Mqtt5Qos::ExactlyOnce)
                    .await
                    .map_err(|error| error.to_string()),
            }
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttSubscriber".to_string(),
                message: format!("Failed to subscribe to MQTT topic: {error}"),
            })?;
        }

        timeout(RECEIVE_TIMEOUT, async {
            let mut acknowledgements = 0;
            while acknowledgements < subscription_filters.len() {
                let acknowledged = match &mut subscriber {
                    Self::Mqtt311 { event_loop, .. } => event_loop
                        .poll()
                        .await
                        .map_err(|error| error.to_string())
                        .and_then(|event| match event {
                            Mqtt311Event::Incoming(Mqtt311Incoming::SubAck(ack)) => {
                                if ack.return_codes
                                    == [Mqtt311SubscribeReasonCode::Success(
                                        Mqtt311Qos::ExactlyOnce,
                                    )]
                                {
                                    Ok(true)
                                } else {
                                    Err(format!(
                                        "Expected MQTT 3.1.1 QoS 2 grant, got {:?}",
                                        ack.return_codes
                                    ))
                                }
                            }
                            Mqtt311Event::Incoming(_) | Mqtt311Event::Outgoing(_) => Ok(false),
                        }),
                    Self::Mqtt5 { event_loop, .. } => event_loop
                        .poll()
                        .await
                        .map_err(|error| error.to_string())
                        .and_then(|event| match event {
                            Mqtt5Event::Incoming(Mqtt5Incoming::SubAck(ack)) => {
                                if ack.return_codes
                                    == [Mqtt5SubscribeReasonCode::Success(Mqtt5Qos::ExactlyOnce)]
                                {
                                    Ok(true)
                                } else {
                                    Err(format!(
                                        "Expected MQTT 5 QoS 2 grant, got {:?}",
                                        ack.return_codes
                                    ))
                                }
                            }
                            Mqtt5Event::Incoming(_)
                            | Mqtt5Event::Outgoing(_)
                            | Mqtt5Event::Auth(_) => Ok(false),
                        }),
                }
                .map_err(|error| TestBinaryError::FixtureSetup {
                    fixture_type: "MqttSubscriber".to_string(),
                    message: format!("Failed to establish MQTT subscription: {error}"),
                })?;
                acknowledgements += usize::from(acknowledged);
            }
            Ok::<(), TestBinaryError>(())
        })
        .await
        .map_err(|_| TestBinaryError::FixtureSetup {
            fixture_type: "MqttSubscriber".to_string(),
            message: "Timed out waiting for MQTT subscription acknowledgement".to_string(),
        })??;

        Ok(subscriber)
    }

    async fn receive_publications(
        &mut self,
        count: usize,
    ) -> Result<Vec<ReceivedMqttPublication>, TestBinaryError> {
        timeout(RECEIVE_TIMEOUT, async {
            let mut messages = Vec::with_capacity(count);
            while messages.len() < count {
                match self {
                    Self::Mqtt311 { event_loop, .. } => match event_loop.poll().await {
                        Ok(Mqtt311Event::Incoming(Mqtt311Incoming::Publish(publish))) => {
                            messages.push(ReceivedMqttPublication {
                                topic: String::from_utf8_lossy(&publish.topic).into_owned(),
                                payload: publish.payload.to_vec(),
                                qos: publish.qos as u8,
                                retain: publish.retain,
                                properties: None,
                            });
                        }
                        Ok(_) => {}
                        Err(error) => {
                            return Err(TestBinaryError::FixtureSetup {
                                fixture_type: "MqttSubscriber".to_string(),
                                message: format!("Failed to receive MQTT publication: {error}"),
                            });
                        }
                    },
                    Self::Mqtt5 { event_loop, .. } => match event_loop.poll().await {
                        Ok(Mqtt5Event::Incoming(Mqtt5Incoming::Publish(publish))) => {
                            messages.push(ReceivedMqttPublication {
                                topic: String::from_utf8_lossy(&publish.topic).into_owned(),
                                payload: publish.payload.to_vec(),
                                qos: publish.qos as u8,
                                retain: publish.retain,
                                properties: publish.properties,
                            });
                        }
                        Ok(_) => {}
                        Err(error) => {
                            return Err(TestBinaryError::FixtureSetup {
                                fixture_type: "MqttSubscriber".to_string(),
                                message: format!("Failed to receive MQTT publication: {error}"),
                            });
                        }
                    },
                }
            }
            Ok(messages)
        })
        .await
        .map_err(|_| TestBinaryError::FixtureSetup {
            fixture_type: "MqttSubscriber".to_string(),
            message: format!("Timed out waiting for {count} MQTT publications"),
        })?
    }

    async fn receive_until_payloads(
        &mut self,
        expected_payloads: &[Vec<u8>],
        forbidden_payload: Option<&[u8]>,
    ) -> Result<(), TestBinaryError> {
        let mut remaining = expected_payloads.iter().cloned().collect::<HashSet<_>>();

        timeout(RECEIVE_TIMEOUT, async {
            while !remaining.is_empty() {
                let publication = self
                    .receive_publications(1)
                    .await?
                    .pop()
                    .expect("one requested MQTT publication must be returned");
                assert_ne!(
                    Some(publication.payload.as_slice()),
                    forbidden_payload,
                    "the sink replayed a publication that must not be delivered after interruption"
                );
                let _: bool = remaining.remove(&publication.payload);
            }
            Ok(())
        })
        .await
        .map_err(|_| TestBinaryError::FixtureSetup {
            fixture_type: "MqttSubscriber".to_string(),
            message: "Timed out waiting for all expected MQTT publications".to_string(),
        })?
    }

    fn connect_mqtt311(host: &str, port: u16) -> Result<Self, TestBinaryError> {
        let mut options = Mqtt311Options::new(SUBSCRIBER_CLIENT_ID, Mqtt311Broker::tcp(host, port));
        let _: &mut _ = options
            .set_credentials(MQTT_USERNAME, MQTT_PASSWORD)
            .set_max_packet_size(MAXIMUM_TEST_PACKET_SIZE, MAXIMUM_TEST_PACKET_SIZE);
        let (client, event_loop) = Mqtt311Client::builder(options)
            .capacity(16)
            .try_build()
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttSubscriber".to_string(),
                message: format!("Failed to build MQTT client: {error}"),
            })?;
        Ok(Self::Mqtt311 {
            client,
            event_loop: Box::new(event_loop),
        })
    }

    fn connect_mqtt5(host: &str, port: u16) -> Result<Self, TestBinaryError> {
        let mut options = Mqtt5Options::new(SUBSCRIBER_CLIENT_ID, Mqtt5Broker::tcp(host, port));
        let _: &mut _ = options
            .set_credentials(MQTT_USERNAME, MQTT_PASSWORD)
            .set_max_packet_size(Some(
                u32::try_from(MAXIMUM_TEST_PACKET_SIZE).expect("test packet size fits in u32"),
            ));
        let (client, event_loop) = Mqtt5Client::builder(options)
            .capacity(16)
            .try_build()
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "MqttSubscriber".to_string(),
                message: format!("Failed to build MQTT client: {error}"),
            })?;
        Ok(Self::Mqtt5 {
            client,
            event_loop: Box::new(event_loop),
        })
    }
}
