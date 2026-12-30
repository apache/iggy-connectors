# Apache IoTDB Sink Connector

The Apache IoTDB sink writes Iggy messages to an existing Apache IoTDB 2.x table through the IoTDB REST API. It uses the table-model `insertTablet` endpoint and Basic authentication.

Each message becomes one table row. The Iggy message timestamp becomes `time`, and top-level JSON fields are written to the table columns named in `columns`.

## Requirements

- Apache IoTDB 2.x with the table model.
- The IoTDB REST service enabled. The service is disabled by default; set `enable_rest_service=true` in `iotdb-system.properties`. The default REST port is `18080`.
- A pre-created database and table. The sink validates the table at startup and does not create databases, tables, or columns.
- An account that can read table metadata and insert rows.

## Configuration

Build the plugin from the repository root:

```bash
cargo build --release -p iggy_connector_iotdb_sink
```

Create the target table first. This example matches the configuration below:

```sql
CREATE DATABASE IF NOT EXISTS iotdb_sink;
USE iotdb_sink;
CREATE TABLE IF NOT EXISTS readings (
    device_id STRING TAG,
    region STRING TAG,
    model STRING ATTRIBUTE,
    temperature FLOAT FIELD,
    humidity DOUBLE FIELD,
    status BOOLEAN FIELD
);
```

Save this connector configuration in the runtime's connector directory:

```toml
type = "sink"
key = "iotdb"
enabled = true
version = 0
name = "Apache IoTDB sink"
path = "target/release/libiggy_connector_iotdb_sink"
plugin_config_format = "toml"
verbose = false

[[streams]]
stream = "events"
topics = ["iotdb_events"]
schema = "json"
batch_length = 100
consumer_group = "iotdb_sink"

[delivery]
guarantee = "at_least_once"

[plugin_config]
url = "http://127.0.0.1:18080"
username = "root"
password = "root"
database = "iotdb_sink"
table = "readings"
columns = ["device_id", "region", "model", "temperature", "humidity", "status"]
timestamp_precision = "auto"
batch_size = 1000
timeout = "30s"
max_connections = 10
```

Start the Iggy stream and topic, then send a row:

```bash
iggy stream create events
iggy topic create events iotdb_events 1 none 1d
iggy message send --partition-id 0 events iotdb_events \
  '{"device_id":"device-1","region":"east","model":"model-1","temperature":21.5,"humidity":40.25,"status":true}'
```

The sink accepts JSON objects only. Use `schema = "json"` or a transform that produces a JSON payload. The password can be supplied with `IGGY_CONNECTORS_SINK_IOTDB_PLUGIN_CONFIG_PASSWORD` instead of storing it in the file.

### Options

| Option | Default | Description |
| ------ | ------- | ----------- |
| `url` | required | Base URL of the IoTDB REST service, such as `http://127.0.0.1:18080` |
| `username` | `root` | IoTDB username |
| `password` | `root` | IoTDB password |
| `database` | required | Existing IoTDB database |
| `table` | required | Existing IoTDB table |
| `columns` | required | Table columns to populate. Each top-level JSON field with the same name is written to the column |
| `timestamp_precision` | `auto` | `auto`, `ms`, `us`, or `ns`. `auto` reads the server setting |
| `batch_size` | `1000` | Maximum rows per `insertTablet` request (`1..=100000`) |
| `timeout` | `30s` | HTTP request timeout, as a humantime duration |
| `max_connections` | `10` | Maximum idle HTTP connections per host (`1..=256`) |
| `tls_ca_cert_path` | none | PEM certificate for a private HTTPS certificate authority |
| `verbose_logging` | `false` | Log successful batches at `info` instead of `debug` |

Unknown options fail configuration parsing. An invalid or zero `timeout` falls back to `30s` with a warning. `url` must use `http` or `https`, must include a host, and must not contain credentials, a query string, or a fragment. `tls_ca_cert_path` requires an `https` URL. Certificate verification remains enabled.

## Table and payload mapping

At startup the sink reads the table definition from IoTDB. Every column in `columns` must exist and be a writable table column. The `columns` list must include every `TAG` column of the table and at least one `FIELD` column. Column names are matched case-insensitively and the server's spelling is used in requests.

JSON fields are read by name from the top level of each message. Fields not listed in `columns` are ignored. Missing or null `TAG` values reject the message. Missing or null `FIELD` values are written as `null`.

Missing or null `ATTRIBUTE` values omit that attribute from the request, so the stored attribute remains unchanged. Rows are grouped by the set of attributes they provide, and a batch can therefore become several requests. A message without at least one non-null `FIELD` value is rejected.

The following column types are supported:

| IoTDB type | Accepted JSON |
| ---------- | ------------- |
| `BOOLEAN` | boolean |
| `INT32`, `INT64` | integer in the column's range |
| `FLOAT`, `DOUBLE` | number |
| `TEXT`, `STRING` | string |
| `TIMESTAMP` | integer, in the server timestamp precision |
| `DATE` | `YYYY-MM-DD` string or an integer `yyyyMMdd` |

## Timestamps

Iggy message timestamps are in microseconds. The sink converts them to the IoTDB server precision: milliseconds truncate the sub-millisecond digits, microseconds are stored as received, and nanoseconds are multiplied by 1000.

With `timestamp_precision = "auto"`, startup reads `TimestampPrecision` from the table REST `SHOW VARIABLES` query. If that query is not permitted, the sink falls back to `SELECT now() FROM information_schema.databases LIMIT 1` and infers the precision from the returned clock value. Set `timestamp_precision` explicitly when neither query can determine it.

## Delivery

The sink validates every message in a batch before sending any request. A payload or schema error therefore fails the batch without writing another row. A batch is then sent as one or more `insertTablet` requests, one per attribute group and at most `batch_size` rows per request.

Requests are not transactional across the batch. A failure after an earlier request succeeded can leave those rows in IoTDB. Both runtime delivery modes work.

With `[delivery] guarantee = "at_least_once"`, the runtime stores offsets only after all requests succeed; a retried batch can replay rows that an earlier attempt already wrote, and IoTDB applies its normal handling of duplicate timestamps and tags. With the default at-most-once mode, a failed write loses the batch, as with any sink that does not buffer messages.

Transport errors, HTTP `429` and `503`, and IoTDB overload codes `602`, `606`, `712`, `1701`, `1704`, and `1705` are reported as transient errors. Other IoTDB errors, including authentication and schema errors, are permanent.

## HTTPS

Use an `https://` URL when the REST service has HTTPS enabled. Set `tls_ca_cert_path` to trust a private certificate authority. The sink does not create or alter TLS settings on the IoTDB server.

## Build and verification

```bash
cargo build -p iggy_connector_iotdb_sink
cargo nextest run -p iggy_connector_iotdb_sink --lib
./scripts/build-test-server.sh
cargo build
cargo nextest run -p iggy_connector_iotdb_sink --test iotdb
```

The unit tests need no external services. The integration tests start `apache/iotdb:2.0.10-standalone` with the REST service enabled, exercise table and payload mapping, and run a second server with `timestamp_precision=us`.
