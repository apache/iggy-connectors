# OTLP Sink

The OTLP sink exports logs from Iggy topics to any backend that speaks the OpenTelemetry Protocol: an OpenTelemetry Collector, Grafana Cloud, Honeycomb, Datadog, Elastic, Splunk and others. It sends OTLP over HTTP with protobuf bodies, which is the default, or over gRPC.

## What a message holds

The `encoding` key tells the sink what the messages on the consumed topics hold.

| `encoding` | A message holds | Stream `schema` |
| --- | --- | --- |
| `otlp_proto` (default) | One protobuf `ExportLogsServiceRequest`, which the sink forwards as it is. | `raw` |
| `log_record` | Anything that the stream `schema` decodes. The sink wraps each message in one log record. | Any |

### `otlp_proto`

This is the `otlp_proto` encoding of the OpenTelemetry Collector's Kafka exporter and receiver, so a topic written by a collector can be exported unchanged.

The sink checks that each message decodes, then forwards it as the bytes it arrived in. Resources, scopes and attributes are not rewritten, and fields this sink does not know still reach the receiver.

A message is dropped and logged when it does not decode, when it holds no resource entry, or when one of its log records has a `trace_id` that is not 16 bytes or a `span_id` that is not 8 bytes. An absent ID is valid. The length is checked because a Collector rejects a whole request for one such ID, and a request packs many messages. The other messages of the batch are still exported.

### `log_record`

Use this encoding for topics that hold application data, such as JSON events or lines of text. Each message becomes one log record, and the sink drops none. The runtime drops a message that the stream `schema` cannot decode before the sink gets it, for example a message that is not JSON with the `json` schema.

The `raw`, `text` and `json` encodings of the OpenTelemetry Collector's Kafka receiver match `log_record` with the `raw`, `text` and `json` stream `schema`.

| Log record field | Value |
| --- | --- |
| `body` | The payload. A JSON payload becomes a structured body, a text payload becomes a string, and a binary payload becomes bytes. With the `raw` schema every payload is binary. |
| `time_unix_nano` | The origin timestamp of the message, or its append time when the producer set none. |
| `observed_time_unix_nano` | The append time of the message. |
| `attributes` | One per user header, and the Iggy coordinates of the message. |
| `severity_number`, `severity_text` | Not set. The sink does not read a level from the payload. |

In a structured body, an object becomes a key-value list, an array stays an array, strings, numbers and booleans keep their types, and a `null` becomes a value with nothing set. The first 30 levels of objects and arrays stay structured. An object or array below them becomes its JSON text, because most protobuf decoders refuse a deeper request.

Text from the `proto_convert` transform becomes a structured body when it is a JSON document, which `proto_convert` passes on when it has no descriptor, and a string otherwise.

Each user header becomes an attribute. Its key is the [header name](../../sdk/README.md#user-header-names) that every sink uses. Its value keeps the type of the header: a string, a boolean, an integer, a float or bytes. A string value that is not valid UTF-8 becomes bytes.

With `include_metadata`, which is the default, each record also has the attributes `iggy.stream`, `iggy.topic`, `iggy.partition_id`, `iggy.offset` and `iggy.message_id`, so a record can be traced back to its message. `iggy.message_id` is a string, because a message ID is 128 bits wide. A header with one of these names is then not exported, because the keys of OTLP attributes must be unique. The record counts it in `dropped_attributes_count`, and the sink logs the header name at `debug`.

These names follow the OpenTelemetry convention for the attributes of one messaging system, such as `kafka.offset`. The general `messaging.*` attributes describe the operation of a producer or a consumer, and are still in development.

An OTLP integer is 64 bits wide and signed. In a body and in `iggy.offset`, an integer outside of that range becomes its decimal text. A header of kind `uint64`, `int128` or `uint128` is always text, even when its value fits, so that a header has one type in every record.

Every record is exported under one resource, which holds the `resource_attributes`, and under the scope `iggy_connector_otlp_sink`. Set `service.name` there, because most backends name and group logs by it. Without it, they show the records as `unknown_service`, and the sink logs a warning at start.

## Configuration

| Key | Default | Description |
| --- | --- | --- |
| `endpoint` | Required | Must start with `http://` or `https://`. Without a port, the sink uses 80 for `http` and 443 for `https`. HTTP: the base URL, `http(s)://host:4318`, to which `/v1/logs` is appended after any path it has. A query string is kept. An endpoint that already ends with `/v1/logs` is rejected. gRPC: `http(s)://host:4317`. A path, a query string, a fragment or credentials in it are rejected, because gRPC would not send them. |
| `protocol` | `http/protobuf` | `http/protobuf` or `grpc`. `http` is another name for `http/protobuf`. |
| `encoding` | `otlp_proto` | `otlp_proto` or `log_record`. See [What a message holds](#what-a-message-holds). |
| `compression` | `none` | `none` or `gzip`. The sink compresses a request once, before the first attempt. |
| `headers` | none | Sent with every export as HTTP headers or gRPC metadata. Values are treated as secrets and never logged. Names are case-insensitive, so two names that differ only in case are rejected. Some names are rejected, as listed below the table. Set them in the connector's TOML file or through the HTTP config provider: a map cannot come from an environment variable. |
| `timeout` | `10s` | Timeout of one attempt. Must be greater than zero. Over gRPC, the receiver also gets it as the deadline of the call, so it is at most `99999999h`, the longest that a gRPC call can state. A gRPC connection is closed when its keep-alive ping gets no answer within half of the timeout. |
| `max_retries` | `8` | Total attempts per request, including the first. `0` and `1` both mean a single attempt. With the default delays, 8 attempts wait about 45 s in total between them, or up to about 70 s when every answer carries a long `Retry-After` or `RetryInfo` delay. A connector with several topics can wait longer. A higher value holds a batch longer instead of losing it, for retryable failures only. See [Delivery](#delivery). |
| `retry_delay` | `1s` | Backoff before the first retry. It doubles per retry, with ±20% jitter. |
| `max_retry_delay` | `10s` | Upper bound on one backoff, and on one wait that a receiver asks for. When `retry_delay` is larger, every backoff is within 20% below `max_retry_delay`. A `Retry-After` header with `http/protobuf` or a `RetryInfo` with gRPC asks for a wait that the sink follows up to this bound, never past it, and that holds the requests that follow as well. With several topics, the time between two attempts can be longer than this bound, see [Delivery](#delivery). |
| `max_request_bytes` | `4000000` | Upper bound on the encoded size of one request, below the 4 MiB limit most receivers use. Messages are packed whole into requests, so a single message larger than this is sent on its own, with a warning in the log. The OTLP specification tells a client not to send a request above its own limit, which the sink does not follow for such a message. With `log_record`, a value that the resource and the scope fill before the first record is rejected. |
| `resource_attributes` | none | `log_record` only. The attributes of the resource that every record is exported under, as strings. A key must not be empty. Set them where `headers` are set: a map cannot come from an environment variable. |
| `include_metadata` | `true` | `log_record` only. Add the `iggy.*` attributes to each record. |
| `verbose_logging` | `false` | Log each batch at `info` with the running counters, instead of at `debug`. |

A key that is not in this table is rejected, so a misspelled key stops the connector at start instead of taking its default. `resource_attributes` and `include_metadata` do nothing with `otlp_proto`, and the sink logs a warning when one of them is set. With `grpc`, `max_request_bytes` is at most `4294967295`, the longest message that gRPC can frame.

These header names are rejected:

- HTTP: `content-type` and `content-encoding`, because the sink sets both.
- gRPC: `content-type`, `te` and every name that starts with `grpc-`, because the sink sets them or gRPC drops them.
- gRPC: `connection`, `keep-alive`, `proxy-connection`, `transfer-encoding` and `upgrade`, which HTTP/2 does not send.
- gRPC: `content-length`, which fails every call, and a name that ends with `-bin`, which gRPC keeps for binary values.
- gRPC: `host`, which would go out next to the `:authority` of the endpoint. A receiver can refuse a call whose two names differ.

Over gRPC the headers also have to fit the grammar of gRPC metadata, or the connector does not start. A name holds only letters, digits, `_`, `.` and `-`. A value holds only printable ASCII, is not empty, and does not start or end with a space. A configured `user-agent` goes out with the name of the gRPC client, `tonic/<version>`, appended.

TLS is used when the endpoint scheme is `https`, verified against the system's root certificates. Client certificates (mTLS) are not supported.

Over HTTP, the sink uses a proxy that `HTTPS_PROXY`, `HTTP_PROXY` or `ALL_PROXY` names, unless `NO_PROXY` excludes the endpoint. Over gRPC, it connects to the endpoint directly and ignores these variables.

```toml
[[streams]]
stream = "telemetry"
topics = ["logs"]
schema = "raw"
batch_length = 500
consumer_group = "otlp_sink"

[plugin_config]
endpoint = "https://otlp.example.com:4318"
compression = "gzip"

[plugin_config.headers]
authorization = "Bearer <YOUR_TOKEN_HERE>"
```

The same export over gRPC:

```toml
[plugin_config]
endpoint = "https://otlp.example.com:4317"
protocol = "grpc"
compression = "gzip"

[plugin_config.headers]
authorization = "Bearer <YOUR_TOKEN_HERE>"
```

A topic of JSON events, exported as log records:

```toml
[[streams]]
stream = "shop"
topics = ["events"]
schema = "json"
batch_length = 500
consumer_group = "otlp_sink"

[plugin_config]
endpoint = "https://otlp.example.com:4318"
encoding = "log_record"

[plugin_config.resource_attributes]
"service.name" = "checkout"
```

## Delivery

The sink delivers at most once: the connectors runtime commits a batch's offsets before handing it to the sink, so a batch that fails is not redelivered. The sink retries instead, inside `consume`, for these failures:

- HTTP: `429`, `502`, `503`, `504` and transport errors, such as a refused connection.
- gRPC: `UNAVAILABLE`, which a refused connection also gives, `DEADLINE_EXCEEDED`, `ABORTED`, `CANCELLED`, `OUT_OF_RANGE`, `DATA_LOSS`, a connection that breaks or a stream that the receiver resets during a call, and an attempt that gets no answer within `timeout`.
- gRPC: `RESOURCE_EXHAUSTED`, only when the receiver sends a `RetryInfo` with it.
- gRPC: an HTTP `429`, `502`, `503` or `504` without a gRPC status, which is the answer of a proxy or a load balancer that cannot reach the receiver.

Every other answer is permanent and is not retried: an HTTP status such as `400`, `401` or `413`, and a gRPC status such as `INVALID_ARGUMENT`, `UNAUTHENTICATED` or `UNIMPLEMENTED`. Redirects are not followed, so a `3xx` answer is permanent too. Over HTTP, the OTLP specification also retries `408`, which the sink does not. A request is encoded and compressed once, so every retry sends the same bytes.

A stream reset is retried because tonic reports it like a connection that broke. The gRPC specification maps most resets to `INTERNAL`, and a reset with `ENHANCE_YOUR_CALM` to `RESOURCE_EXHAUSTED`. The OTLP specification does not retry `INTERNAL`, and retries `RESOURCE_EXHAUSTED` only with a `RetryInfo`, so the sink departs from it for a reset.

A stream reset with `INADEQUATE_SECURITY` is permanent. So is a connection close with it, for a call that the close reports as not handled. The gRPC specification gives `UNAVAILABLE` to such a call, and the sink follows tonic instead.

Without a `RetryInfo`, a `RESOURCE_EXHAUSTED` that the receiver sends is permanent, as the specification says. That is the answer of a grpc-go receiver, such as the Collector, to a request above its size limit. A `RetryInfo` in status details that name another code than the status is not followed.

When a retried response carries a `Retry-After` header in whole seconds with `http/protobuf`, or a `RetryInfo` with gRPC, the sink waits at least that long before the next attempt, up to `max_retry_delay`. A delay shorter than the computed backoff keeps the backoff. To follow longer server windows, raise `max_retry_delay`. Over gRPC the sink does not read `Retry-After`, so the HTTP answer of a proxy gets the computed backoff.

That wait holds every request of the connector, not only the one that was answered. When the answered request has no attempt left, as with `max_retries = 1`, the next request starts only once the wait is over. A request that is held logs how long it waits at least.

A connector with several topics exports them at the same time. A retry of one topic can then end its backoff and find a wait that the receiver asked for in an answer to another topic. It waits for that as well, so the time between two attempts can be longer than `max_retry_delay`.

A gRPC response whose status tonic cannot read is permanent, whatever code the receiver sent, `OK` and `UNAVAILABLE` included:

- a `grpc-status-details-bin` header that is not base64
- a `grpc-message` that is not UTF-8
- a `grpc-encoding` that the sink did not offer
- a response that ends inside a message
- an HTTP `200` response that ends without a `grpc-status`

The gRPC specification tells a client not to fail on a `grpc-message` that it cannot decode. tonic does, and the sink follows tonic.

The retry rules above hold for a response whose headers and whose trailers each fit in 1 MiB. Above that, the HTTP/2 client resets the stream, closes the connection or drops the last fields of the trailers. A reset stream and a closed connection are retried, although the receiver can have the request. Dropped fields can take the `grpc-status` with them, which makes the failure permanent, or the details with their `RetryInfo`, without which `RESOURCE_EXHAUSTED` is not retried.

The sink does not guess from the size of a request whether a receiver finds it too large. It follows the status, for a single message larger than `max_request_bytes` as for any other request:

- `OUT_OF_RANGE` is the answer of a tonic receiver when the bytes of the request on the wire are above its limit. The specification retries it, so the sink sends the request again until the attempts run out, and the receiver refuses each of them.
- `RESOURCE_EXHAUSTED` without a `RetryInfo` is the answer of a tonic receiver when a gzip request passes the limit only once the receiver expands it. That is permanent.
- Over HTTP the answer is `413`, which is permanent.

When the receiver accepts a request but reports a `partial_success` with rejected log records, those records are logged and counted, and are not retried, as the specification requires.

A success response that the sink cannot use counts as a failed request. Whether it is retried depends on the transport:

- HTTP: a response that cannot be read, that is larger than 64 KiB, or whose `application/x-protobuf` body is not an `ExportLogsServiceResponse` is not retried, because the receiver already has the request. A body of another content type is read under the same limit but not decoded, and the request then counts as accepted.
- gRPC: a response that does not decode, that holds no message, or that is larger than 4 MiB before or after it is expanded, is not retried, for the same reason.
- gRPC: a response that stalls until `timeout`, whose connection breaks or whose stream the receiver resets is retried, although the receiver can have the request.

The sink does not support the runtime's [at-least-once delivery](../../runtime/README.md#sink-delivery-guarantees) yet, so a connector with `[delivery] guarantee = "at_least_once"` does not start.

Some limits of this approach:

- A `Retry-After` or `RetryInfo` delay longer than `max_retry_delay` is not followed. The wait is then just under `max_retry_delay`, within 20% below it. The retry arrives before the receiver asked for it and is likely refused again, which spends an attempt, and the request is lost once the attempts run out. Raise `max_retry_delay`, `max_retries` or both to cover the windows you expect.
- The date form of `Retry-After` is not read. The log calls a `RetryInfo` delay above `max_retry_delay` a `Retry-After`.
- A retry can deliver records twice. That happens when the receiver stored a request but its answer did not arrive.
- While a request is retried, `consume` does not return. That is the only backpressure: the runtime polls the next batch only after `consume` returns. With the defaults, one request can take about 45 s of backoff, or up to about 70 s when the receiver keeps asking for long waits, plus up to `timeout` per attempt. A connector stop waits for it.
- A request can wait before its first attempt, when the receiver asked for a wait in its answer to an earlier request. With one topic, that wait is at most `max_retry_delay`. With several topics, the waits that the receiver asks for in its answers to the other topics come on top of the totals above.
- A permanent failure is not retried, so it causes no wait. The SDK logs it as a `Permanent HTTP error`, over gRPC too. A status such as `401`, `404` or `UNAUTHENTICATED` ends the request after one attempt, and the runtime goes on to read and commit the next batch. An expired token or a wrong endpoint path therefore drains the backlog: every batch is read, refused and lost until the config is fixed.
- The requests of one batch are sent one after another, each with its own retries, so a batch that needs several requests can wait that long once per request. Lower `batch_length` to bound how many requests a batch needs.
- A batch with a dropped message counts as one error, and as zero processed messages, in the runtime's metrics, although its other messages were exported. When an export of the batch also failed, the error the runtime logs is the export failure.

The sink does not contact the endpoint when it opens, so it starts even when the receiver is down. Over gRPC it connects on the first export, and connects again after a connection drops or an attempt runs into `timeout`. When the connector stops, its gRPC connections are closed before `close` returns.

The warning for dropped messages names the stream, the topic, the partition and the offset of the first dropped message. The error for a failed request names the stream, the topic, the partition and the offsets of its first and last message, so the messages can be found in Iggy.

## Counters

The sink keeps these counters, logs them when it closes and, with `verbose_logging`, after every batch:

| Counter | Meaning |
| --- | --- |
| `messages_sent` | Messages in requests the receiver accepted. |
| `messages_failed` | Messages in requests that failed after every retry. |
| `messages_dropped` | Messages that could not be decoded, that held no resource entry, or that held a `trace_id` or `span_id` of the wrong length. Always zero with `log_record`. |
| `batches_sent` / `batches_failed` | Export requests that succeeded or failed. |
| `items_rejected` | Log records the receiver reported as rejected. |
| `retries` | Retried attempts. |
| `average_batch_latency_ms` | Average time of one request, with its retries and with every wait before an attempt, the first included. |

They are not on the runtime's `/metrics` endpoint, which plugins cannot publish to yet. The runtime's own `iggy_connector_messages_processed_total` and `iggy_connector_errors_total` cover the sink like every other.
