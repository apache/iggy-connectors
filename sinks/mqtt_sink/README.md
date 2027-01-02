# Apache Iggy MQTT Sink Connector (`iggy_connector_mqtt_sink`)

The **MQTT Sink Connector** is a dynamically loaded shared library plugin
(`.so` / `.dylib` / `.dll`) for Apache Iggy. It reads Iggy messages and
publishes them to MQTT brokers such as **EMQX** or Mosquitto.

See the [MQTT sink documentation](https://iggy.apache.org/docs/connectors/sinks/mqtt/) for setup,
routing, security, and delivery behavior.

---

## Features

* **Multi-Protocol Support**: Supports **MQTT 3.1.1** (`mqtt311`) and **MQTT 5** (`mqtt5`).
* **Quality of Service (QoS)**: Publishes with QoS 0, QoS 1, and QoS 2.
* **Topic Routing**: Supports static topics, `{stream}` and `{topic}` templates, and dynamic MQTT topics from headers or JSON envelopes.
* **Bounded Pipelining**: Limits outstanding publications with `max_in_flight`.
* **Reconnect Recovery**: rumqttc retransmits after session resumption. The sink recreates its driver and requeues after a session reset.
* **Idle Connection Keep-Alive**: A managed MQTT task polls the event loop between batches, so it sends and receives keep-alive packets.
* **Malformed Record Reporting**: Detects malformed MQTT envelopes and applies the configured delivery policy.
* **MQTT 5 Properties**: Publishes supported envelope properties with the decoded payload.
* **TLS and Mutual TLS**: Supports system roots, custom CA files, client certificates, and client private keys through Rustls.
* **Session Control**: Supports `clean_start` and MQTT 5 `session_expiry_interval`.
* **Bounded Shutdown Cleanup**: Uses `shutdown_timeout` to limit MQTT disconnect cleanup after the runtime finishes waiting for all consume tasks.

---

## Configuration

The connector TOML file has two parts. The runtime section identifies the
sink and selects the Iggy records that it reads. The `[plugin_config]` section
defines the MQTT connection and publication behavior.

The default sample uses static routing. It publishes every selected Iggy record
to one MQTT topic. Optional authentication, TLS, template routing, and dynamic
routing remain commented. Uncomment the fields that you need and replace the
active `topic_mode` value when you select another routing mode.

```toml
type = "sink"
key = "mqtt_telemetry"
enabled = true
version = 1
name = "MQTT Telemetry Sink"
path = "target/release/libiggy_connector_mqtt_sink"
plugin_config_format = "json"

[[streams]]
stream = "telemetry"
topics = ["events"]
schema = "raw"
batch_length = 100
max_wait = "1s"
min_count = 1
consumer_group = "mqtt_telemetry_sink"

[plugin_config]
broker_url = "mqtt://127.0.0.1:1883"
protocol = "mqtt5"
clean_start = true
session_expiry_interval = 3600

# Select one routing block. Keep one topic_mode line active.
# Static routing publishes every selected Iggy record to one MQTT topic.
topic_mode = "static"
topic = "iggy.messages"
qos = 1
retain = false
max_packet_size = 1048576

# Template routing creates an MQTT topic from the Iggy stream and topic.
# To select it, comment the active static topic and topic_mode lines above.
# topic_mode = "template"
# topic_template = "{stream}/{topic}"

# Dynamic routing reads mqtt.topic from Iggy headers or an MQTT 5 envelope.
# To select it, comment the active static topic and topic_mode lines above.
# topic_mode = "dynamic"
# fallback_topic = "{stream}/{topic}"
# For MQTT 5 envelopes, change schema to "json" in each [[streams]] entry
# that carries envelopes.

# Optional broker authentication.
# username = "emqx-user"
# password = "replace-me"

# Optional TLS configuration for mqtts:// brokers.
# [plugin_config.tls]
# ca_file = "/etc/iggy/certs/emqx-ca.pem"
# client_cert_file = "/etc/iggy/certs/client-cert.pem"
# client_key_file = "/etc/iggy/certs/client-key.pem"
```

`sinks/mqtt_sink/config.toml` and the runtime example use this layout.
The runtime example uses its own Iggy route.

## Runtime Configuration Reference

| Field | Description |
| :--- | :--- |
| `type` | Set this value to `"sink"`. |
| `key` | Names this connector instance. Each loaded connector needs a unique key. |
| `enabled` | Starts the connector when the runtime starts. |
| `version` | Selects the stored configuration version. |
| `name` | Provides a readable name for logs and the control API. |
| `path` | Gives the path to the MQTT sink shared library. |
| `plugin_config_format` | Optional default response format when a control API request for the plugin configuration omits `format`. If this field is also omitted, the API returns TOML. |
| `streams[].stream` | Selects an Iggy stream to read. |
| `streams[].topics` | Selects one or more Iggy topics in that stream. |
| `streams[].schema` | Selects the decoder for the Iggy record payload. Use `"raw"` for unchanged bytes. Use `"json"` for MQTT 5 envelope routing. |
| `streams[].batch_length` | Limits the number of Iggy records in one runtime batch. |
| `streams[].max_wait` | Sets the longest wait for a batch to reach `min_count`. |
| `streams[].min_count` | Sets how many records a poll waits for. The poll can return fewer records when `max_wait` expires. |
| `streams[].consumer_group` | Stores the Iggy read position for this sink route. Use a unique name for each sink instance. |

## MQTT Routing Modes

Static mode publishes every Iggy record from one sink route to the value of
`topic`. This is the default mode. `topic_template` and `fallback_topic` do
not select the output topic in this mode.

```toml
topic_mode = "static"
topic = "manual/static"
```

Template mode creates an MQTT topic from the Iggy stream and topic names. The
template accepts only `{stream}` and `{topic}`. The `topic` field does not
select the output topic in this mode.

```toml
topic_mode = "template"
topic_template = "iggy/{stream}/{topic}"
```

In dynamic mode, the sink ignores blank topics. It first tries the topic in
the versioned JSON envelope for MQTT 5. If that topic is missing or blank, the
sink tries the `mqtt.topic` header. It uses the header only if its value is a
nonblank string. If neither provides a topic, the sink uses `fallback_topic`.
If you omit `fallback_topic`, the sink uses `topic_template`, which defaults
to `"{stream}/{topic}"`.

```toml
topic_mode = "dynamic"
fallback_topic = "iggy/fallback"
```

Dynamic mode accepts this MQTT 5 envelope. The connector decodes
`payload_base64` before it publishes the MQTT payload. If
`payload_format_indicator` is `1`, the sink rejects the envelope when the
decoded payload is invalid UTF-8.

In dynamic mode, the sink treats any JSON object with both top-level `version`
and `payload_base64` keys as an MQTT 5 envelope. These keys are envelope
markers. If a document contains both keys but does not follow the envelope
format, the sink treats it as a malformed envelope.

MQTT 5 envelope routing has three required rules:

1. Set `topic_mode = "dynamic"`.
2. Set `protocol = "mqtt5"`.
3. Set `schema = "json"` for every sink stream that carries envelopes.

If an MQTT source produces the input, set `include_metadata = true` in that
source and use `schema = "json"` for its destination stream. With
`schema = "raw"`, the sink treats the envelope as ordinary bytes and publishes
the JSON envelope instead of its decoded MQTT payload.

Static and template routing treat the Iggy payload as opaque. They do not
forward Iggy headers to MQTT, including `mqtt.topic`.

For `message_expiry_interval`, the connector subtracts the time that the
record spent in Iggy. If the Iggy timestamp is ahead of the connector's clock,
the connector caps the remaining lifetime at the original interval. The record
expires when the remaining lifetime is zero.
If a retry needs to resend a `PUBLISH` with an expiry deadline, the sink starts
a new session and calculates the remaining lifetime again before sending it.
If the record expired, the sink applies the delivery policy for expired
envelopes. After the broker accepts a QoS 2 `PUBLISH` with `PUBREC`, the sink
can resume the existing session and resend `PUBREL` without recalculating the
remaining lifetime.

The sink sends QoS 2 records with an expiry deadline one at a time. This lets
a record retry its `PUBLISH` in a new session without interrupting another
record that is waiting for `PUBCOMP`, the final QoS 2 acknowledgment.

The connector ignores `topic_alias` because an alias belongs to the MQTT
connection that created it.

```json
{
  "version": 1,
  "topic": "devices/site-a/telemetry",
  "payload_base64": "eyJ0ZW1wZXJhdHVyZSI6MjJ9",
  "properties": {
    "response_topic": "devices/site-a/replies",
    "content_type": "application/json",
    "user_properties": [{"key": "site", "value": "a"}]
  }
}
```

## Plugin Configuration Reference

The sink rejects a `client_id`, `username`, or `password` longer than 65,535 bytes before it connects to the broker.
It also rejects a null character (U+0000) in `client_id` or `username`.

| Field | Used when | Default | Description |
| :--- | :--- | :--- | :--- |
| `broker_url` | Always | None | Sets the MQTT broker URL. Use `mqtt://` or `tcp://` for plain TCP (default port 1883). Use `mqtts://` or `ssl://` for TLS. Do not add credentials or MQTT options to this URL. |
| `protocol` | All modes | `"mqtt5"` | Selects `"mqtt5"` or `"mqtt311"`. |
| `client_id` | All modes | Generated for clean sessions | Identifies the MQTT client. For persistent sessions, set a stable, non-empty value. For clean sessions, the connector generates a unique 23-character alphanumeric value when it is omitted. |
| `username` | Authenticated brokers | None | Sets the broker user name. Set `password` with this field. |
| `password` | Authenticated brokers | None | Sets the broker password. The connector does not write it to logs. |
| `clean_start` | All modes | `true` | Controls session reuse when the same driver reconnects. Every new driver resets the broker session. MQTT 5 starts a clean session on the first connection, even when this field is `false`. |
| `session_expiry_interval` | MQTT 5 | `3600` | Sets the MQTT 5 session expiry time in seconds. |
| `topic_mode` | All modes | `"static"` | Selects `"static"`, `"template"`, or `"dynamic"`. |
| `topic` | Static mode | `"iggy.messages"` | Sets the MQTT output topic for static routing. It must not begin with `$` or contain `+` or `#`. |
| `topic_template` | Template mode or dynamic mode without `fallback_topic` | `"{stream}/{topic}"` | Sets the template for the MQTT output topic. It accepts only `{stream}` and `{topic}`. The rendered topic must not begin with `$` or contain `+` or `#`. |
| `fallback_topic` | Dynamic mode | Value of `topic_template` | Sets the MQTT output topic when the dynamic topic is absent or blank. The rendered topic must not begin with `$` or contain `+` or `#`. |
| `skip_undeliverable_records` | At-least-once delivery | `false` | Allows skips and logs each skipped Iggy offset. |
| `qos` | All modes | `1` | Sets MQTT publication QoS. Use `0`, `1`, or `2`. |
| `retain` | All modes | `false` | Sets the MQTT retained-message flag. |
| `keep_alive` | All modes | `"30s"` | MQTT ping interval. MQTT 3.1.1 accepts `"0s"` or values from `"1s"` through `"65535s"`. MQTT 5 accepts whole seconds from `"0s"` through `"65535s"`. An MQTT 5 broker can override the interval. |
| `request_capacity` | All modes | `32` | Limits queued MQTT client requests. Set a value greater than zero. |
| `publish_timeout` | All modes | `"30s"` | Time limit per broker connection attempt and per attempt to receive acknowledgments for a group of publications. Retries can extend the total wait for the group. If the wait for reconnect at batch start expires, the sink drops the connection and uses its connection retry policy. The maximum value is `"1h"`. |
| `shutdown_timeout` | All modes | `"30s"` | Limits MQTT disconnect cleanup. The runtime waits for all consume tasks to finish before it calls `close()`. The timer starts when `close()` begins. |
| `max_retries` | All modes | `3` | Sets the number of retries after the initial connection attempt. Publish windows share one retry budget for the whole batch. The budget covers retries after uncertain publication attempts, so earlier windows can use retries that later windows need. |
| `retry_delay` | All modes | `"1s"` | Sets the first retry delay. |
| `max_retry_delay` | All modes | `"30s"` | Maximum retry delay. If `retry_delay` exceeds `max_retry_delay`, the sink swaps the two values and uses the smaller value for the first retry and the larger value as the cap. |
| `max_in_flight` | All modes | `10` | Limits publications that wait for acknowledgment. The allowed range is 1 through the smaller of `request_capacity` and 65,535. |
| `max_packet_size` | All modes | `1048576` | Maximum encoded MQTT PUBLISH packet size in bytes, capped at 268,435,460 bytes. MQTT 5 also uses a lower limit sent by the broker. |
| `verbose_logging` | All modes | `false` | Changes the log level for the number of messages published in each successful batch from `debug` to `info`. |
| `tls.ca_file` | TLS brokers | None | Sets a PEM file that contains custom CA certificates. The system trust store is used when it is omitted. |
| `tls.client_cert_file` | Mutual TLS | None | Sets the PEM client certificate for mutual TLS. Set `tls.client_key_file` with this field. |
| `tls.client_key_file` | Mutual TLS | None | Sets the PEM client key for mutual TLS. Set `tls.client_cert_file` with this field. |

Use `broker_url` only for the broker address. A trailing slash is optional.
The connector rejects paths other than `/`, query strings, and fragments.
Set MQTT options such as `client_id`, `keep_alive`, `clean_start`, and
`max_in_flight` in separate fields.

## TLS and Multiple Routes

The connector validates the broker certificate and host name. It cannot disable
certificate validation. Keep the complete `[plugin_config.tls]` table in the
connector TOML file because environment overrides cannot update nested fields.

Use one connector instance for each MQTT route. Give each instance a unique
connector key, client ID, consumer group, and output topic. The runtime loads
each connector TOML file from its configured `config_dir`.

---

## Publication and Acknowledgement Mechanism

For QoS 0, the MQTT 3.1.1 sink waits for the client to report a successful
socket flush. The MQTT 5 sink waits for the client's `Outgoing::Publish` event.
QoS 0 has no broker acknowledgment. For QoS 1, the sink waits for `PUBACK`.
For QoS 2, it waits for `PUBCOMP`. If the result is uncertain, the sink
reconnects and retries. This can publish duplicates.

The sink makes its first submission of each record in Iggy partition offset
order. Retries can change the order that subscribers receive records, even
for records from the same Iggy partition sent to the same MQTT topic. For
example, if the broker rejects the first record and delivers the second, a
retry of the first record can reach subscribers after the second.

For `clean_start = false`, set a stable, unique `client_id` for this sink.
When a new MQTT 3.1.1 driver starts, the sink clears the old broker session,
including its subscriptions and queued messages, then creates a fresh
persistent session. For MQTT 5, the sink starts a clean session when a new
driver connects, even when `clean_start = false`. The same driver can resume
its session after a connection loss, but a new driver cannot resume the old
session.

The runtime uses at-most-once delivery by default and saves Iggy offsets when
it polls. To use at-least-once delivery, set `guarantee = "at_least_once"` in
`[delivery]` and use QoS 1 or 2. The runtime saves offsets after a successful
batch and flush. If a later group of publications fails with a retryable error
before the runtime saves the offset, the runtime can retry the whole batch.
This can republish records from earlier groups that the broker already accepted.

---

## Failure Modes

| Failure Scenario | Current Behavior | Result |
| :--- | :--- | :--- |
| Invalid configuration | Validation fails before connection | The connector reports an invalid configuration error. |
| MQTT 5 broker capability mismatch | Connection initialization rejects a configured QoS or retained publication mode that the broker does not support. | The connector does not publish records or retry the mismatch. |
| QoS 0 publication | MQTT 3.1.1 waits for a successful socket flush. MQTT 5 waits for `Outgoing::Publish`. | A connection failure before broker delivery can lose the record. |
| Invalid MQTT record, such as a malformed or expired MQTT 5 envelope, an invalid topic resolved for one record in dynamic mode, or a packet that exceeds `max_packet_size` or the broker limit | At most once, the sink logs and skips the record. At least once, the sink returns a permanent error by default. | At most once, the sink continues with valid records. At least once, delivery stops at the failed batch and its offsets stay uncommitted unless record skipping is enabled. |
| Invalid topic rendered in template mode, such as a topic longer than 65,535 bytes after expansion | The sink validates the topic before it prepares any records. It rejects the whole batch unless at-least-once delivery and `skip_undeliverable_records = true` are both enabled. | If the sink rejects the batch, it publishes none of its records. If skipping is enabled in at-least-once mode, the sink skips every record in the batch and logs each skipped offset. |
| Raw MQTT 5 envelope | The sink treats the JSON envelope as ordinary bytes. | The broker receives the envelope JSON, not the original MQTT payload. |
| Transient connection failure | The event loop reconnects with capped backoff while idle. If either retry delay is zero, it waits one second between idle reconnect attempts. rumqttc retransmits after session resumption. The sink recreates its driver and requeues after a session reset. | Uncertain publications can duplicate while retries remain. |
| Permanent refusal during idle reconnect | The sink stops reconnecting while idle and saves the error. | The next batch fails with the saved error. |
| MQTT 5 `ServerMoved` in CONNACK or DISCONNECT | The sink treats the move as a configuration error and stops reconnecting. If the current batch finishes before it reads the disconnect error, the next batch returns that error. | Update `broker_url` to the new broker address. |
| Publication timeout or exhausted MQTT retries | The sink attempts to recover the publication. If it exhausts `max_retries`, it returns a connection error. | At most once, undelivered records can be lost because Iggy saved the offset when it polled. At least once, the failed batch stays uncommitted and the runtime retries it. |
| Permanent MQTT 5 broker rejection of a publication | At most once, the sink logs and skips only the rejected record. At least once, the sink returns a permanent error by default. | At most once, the sink continues with later records. At least once, delivery stops at the failed batch and its offsets stay uncommitted unless record skipping is enabled. |
| Authentication failure | Connection initialization fails | The sink does not publish records. |
| Timeout during MQTT `DISCONNECT` | The disconnect exceeds the remaining shutdown time. | The sink returns a disconnect error. |

In at-least-once mode, set `skip_undeliverable_records = true` in
`[plugin_config]` to skip invalid MQTT records and permanent publication
rejections. The sink logs each skipped Iggy offset. The runtime can advance
past those offsets after the batch and flush succeed.

After the sink exhausts its MQTT retries in at-least-once mode, the runtime
retries the batch. If the runtime reaches the `retry_max_attempts` limit in
`[delivery]`, delivery stops and the failed batch stays uncommitted.

---
