# Apache Fluss source connector

Reads an [Apache Fluss](https://fluss.apache.org/) table and publishes it to an Apache Iggy stream as JSON.

Each row of a log table becomes one Apache Iggy message, and so does each change of a [primary-key table](#primary-key-tables). Offsets are tracked per bucket and persisted through the runtime state API, so a restart resumes where the previous run stopped.
Offsets only advance once the runtime acknowledges a delivered batch. A rejected batch is kept and sent again on the next poll, and a poll that fails partway points the scanner back at the last acknowledged offsets before it reads on. The start position is saved on its own before anything is read, so a restart does not resolve `latest` again past rows written in between, even when reads fail or those rows are rejected.
After five rejected batches in a row the source stops and needs a manual connector restart.

## Configuration

| Field | Required | Default | Description |
| ----- | -------- | ------- | ----------- |
| `bootstrap_servers` | yes | | Coordinator server address, for example `localhost:9123`, or several of them separated by commas. The connector resolves the names itself each time it connects, each within half of `request_timeout`, and hands the client the addresses. When the check that runs once per `request_timeout` gets only errors back, and the address a name would get now (its first IPv4 address, or else its first IPv6 one) is not the one the client has, it connects again. |
| `database` | yes | | Apache Fluss database name. |
| `table` | yes | | Apache Fluss table name. |
| `table_type` | no | `log` | `log` or `primary_key`. It must match the table, or the connector fails at startup. With `primary_key` each message is a change, see [Primary-key tables](#primary-key-tables). |
| `starting_offset` | no | `earliest` | `earliest`, `latest` (both resolved at startup), or an explicit offset from `0` through `9223372036854775807`, such as `128`. Applies to the first start only, while no offsets are saved. An explicit offset is used as is for every bucket, so it suits a table whose bucket offsets you know, such as one with a single bucket. Once offsets are saved, a bucket they do not hold was added to the table later, and the next start reads it from its beginning. |
| `columns` | no | all columns | Columns written to each message. Must name at least one column, no column twice, and the whole key of a primary-key table. The order of the fields is not kept: the runtime encodes each JSON object again, and an object of more than 32 fields comes out in another order. They are picked after the rows are read, so the server still sends every column: a projection pushed down to `fluss-rs` 1.0 fails on rows tiered to remote storage before a column was added. |
| `poll_interval` | no | `1s` | Delay before each poll. While rows are known to be waiting the next poll starts at once, see [Reading a backlog](#reading-a-backlog). After a failed poll the delay is at least `1s`, since the connector is polled again right after an error. The delay never runs past a planned reconnect. |
| `poll_timeout` | no | `5s` | How long a single server poll waits for records. It and `poll_interval` cannot both be zero. Must not exceed `1day`. A poll that gets no answer within `poll_timeout + request_timeout` fails. |
| `request_timeout` | no | `30s` | How long the cluster may take to answer. Opening fails after that long without an answer. While reading, the connector asks each bucket leader for its end offset, and the coordinator for the table id, once per `request_timeout`. When either gets no answer in time it reports an error and connects again from the last acknowledged offsets. Must be greater than 0 and must not exceed `1day`. |
| `batch_size` | no | `500` | Maximum records returned per poll (`scanner.log.max-poll-records`). Must be greater than 0. In a primary-key table an update can be two records, which one poll always returns together, even when the second is one more than `batch_size`. |
| `payload_format` | no | `json` | Only `json` is accepted. See [Limitations](#limitations). |
| `include_metadata` | no | `false` | Adds `_fluss_bucket`, `_fluss_offset` and `_fluss_timestamp` (the record timestamp in epoch milliseconds) to each JSON object. While it is on, a column that `columns` selects is rejected at startup when its name starts with `_fluss_`, since it would be overwritten. A column left out of `columns` is not checked. For a primary-key table the values go into `source` as `bucket`, `offset` and `timestamp`, and no column name is reserved. |
| `sasl_username` | no | | Enables SASL/PLAIN together with `sasl_password`. Set both or neither. `fluss-rs` 1.0 has no TLS setting, so both cross the network in clear text. Use SASL only on a network you trust. |
| `sasl_password` | no | | The connector never logs it and `/stats` never shows it, but the runtime does not redact it: its config API returns the raw plugin config, such as `GET /sources/{key}/configs/plugin`. A password that an environment variable turns into a number, a boolean or a list, such as `12345`, `1.5`, `true` or one in brackets, has to be set in the configuration file, since the connector rejects a value that is not a string. |
| `verbose_logging` | no | `false` | Logs per-batch counts at info instead of debug. |

A `poll_interval`, `poll_timeout` or `request_timeout` that cannot be parsed is replaced by its default, with a warning in the runtime log.

### Reading a backlog

The connector reads again without the `poll_interval` delay in three cases:

- after a read of `batch_size` rows,
- after the short read right behind such a read,
- after a read that left one of its buckets short of the end offset the cluster reported.

The third case covers wide rows. `fluss-rs` fetches at most 1 MiB per bucket, which is fewer rows than the default `batch_size` once a row passes about 2 KiB, so a read of a backlog comes back short of a full batch.

The end offsets come from the request the connector sends with the first poll and then once per `request_timeout`. Rows written after that request count from the next one on, so a table that grows faster than one fetch per `poll_interval` is caught up once per `request_timeout`. A read that returns no rows waits `poll_interval`, or less when a reconnect is planned before it ends.

The last two cases need a `poll_timeout` above zero. With `0s` the next read does not wait for the fetch that is on its way, returns no rows and falls back to `poll_interval`.

## Example

```toml
type = "source"
key = "fluss"
enabled = true
version = 0
name = "Apache Fluss source"
path = "libiggy_connector_fluss_source"

[[streams]]
stream = "fluss_events"
topic = "events"
schema = "json"
batch_length = 100

[plugin_config]
bootstrap_servers = "localhost:9123"
database = "mydb"
table = "events"
poll_interval = "1s"
batch_size = 500
```

The connector produces JSON, so give each `[[streams]]` entry `schema = "json"` or another schema the runtime can encode JSON into. `raw` is not one: the runtime rejects every batch, and the source stops after five of them.

Bring up a local cluster with the [official Docker compose recipe](https://fluss.apache.org/docs/install-deploy/deploying-with-docker/) (ZooKeeper, one coordinator server, one tablet server), then start the connectors runtime. The runtime creates a missing stream and topic itself. A topic you create with the Apache Iggy CLI needs `--durability persisted`, since the runtime refuses a source topic with any other durability.

## Primary-key tables

With `table_type = "primary_key"` the connector reads the changelog of the table. Each change becomes one message, with the same `source`, `op`, `before` and `after` fields as in the SQL Server source. Fluss has no schemas, so `source` has no `schema`:

```json
{
  "source": { "database": "shop", "table": "orders" },
  "op": "update",
  "before": { "id": 1, "amount": "100.00" },
  "after": { "id": 1, "amount": "150.00" }
}
```

| Fluss records | `op` | `before` | `after` |
| ------------- | ---- | -------- | ------- |
| `+I` | `insert` | `null` | the new row |
| `-U` and `+U` | `update` | the previous row | the new row |
| `+U` alone | `update` | `null` | the new row |
| `-D` | `delete` | the deleted row | `null` |

**Apply an `insert` and an `update` as an upsert.** An `insert` can arrive for a key that the consumer still has: after a redelivery, after Fluss expired the row, which sends no `delete`, or after the connector dropped a `delete` that it could not convert.

An `update` can arrive for a key that the consumer does not have yet. It has `before = null` when the previous row is not known, which happens in three cases:

- The table has `table.changelog.image = WAL`. Fluss then leaves out `-U`, so every update has `before = null`. The first write of a key can arrive as an `update` too.
- Reading starts between `-U` and `+U`, for example from such a `starting_offset`. The update keeps the `id` it has when both are read. The connector itself never saves an offset between the two.
- The previous row holds a value that cannot be converted. The connector logs a warning with the bucket and offset.

**Keep the messages in one partition.** Changes of one key are in order only within one partition of the topic. Set `partition_id = 0` on the stream, or use a topic with one partition. Without either, the runtime spreads messages over the partitions of an existing topic.

**The changelog is not the whole table.** The connector sends no snapshot, since `fluss-rs` 1.0 cannot read one. `earliest` is the oldest change that Fluss still holds. Fluss deletes changes after `table.log.ttl`, 7 days by default, so a row that was written before that and did not change since can be missing.

**An expired row sends no `delete`.** Fluss removes rows after `table.kv.ttl`, which is off by default, without a record in the changelog. The consumer has to expire them itself.

With the default merge engine, a write of the same row again arrives as an `update`. A write that Fluss ignores, such as a delete of a missing key, produces no message.

**Transforms see the event, not the row.** `delete_fields` and `filter_fields` do not reach the columns inside `before` and `after`, so use `columns` to leave a column out. The `unwrap_envelope` transform with `field = "after"` gives a sink the flat row, but it drops `op`, and a delete becomes a JSON `null` payload.

## Type mapping

| Apache Fluss type | JSON |
| ----------------- | ---- |
| `BOOLEAN` | boolean |
| `TINYINT`, `SMALLINT`, `INT` | number |
| `BIGINT` | number. A value beyond 2^53 loses precision in a consumer that reads JSON numbers as doubles, such as JavaScript |
| `FLOAT`, `DOUBLE` | number, `null` when not finite. Rejected at startup in a primary key, see [Limitations](#limitations) |
| `CHAR`, `STRING` | string |
| `DECIMAL` | string without an exponent, to keep the full precision, `0.00000012` |
| `DATE` | string, `2024-02-29` |
| `TIME` | string, `12:34:56.789`. A column of more than 3 fractional digits that `columns` selects is rejected at startup, also when the `TIME` is inside an `ARRAY`, `MAP` or `ROW`, since `fluss-rs` 1.0 reads `TIME` in milliseconds |
| `TIMESTAMP` | string without a timezone, `2023-11-14 22:13:20.123456` |
| `TIMESTAMP_LTZ` | string in UTC, RFC 3339, `2023-11-14T22:13:20.123456+00:00` |
| `BINARY`, `BYTES` | base64 string |
| `ARRAY` | array |
| `MAP` | object, `{"a": 1}`. A key that is not text is written as the text of its value, `{"7": 1}` or `{"2024-02-29": 1}`, and a number that is not finite as `NaN`, `Infinity` or `-Infinity`. A key that repeats is written once, with its last value. A column that `columns` selects is rejected at startup when it holds a `MAP` keyed by an `ARRAY`, `MAP` or `ROW`, or by `TIMESTAMP(0)` or `TIMESTAMP_LTZ(0)`, see [Limitations](#limitations) |
| `ROW` | object with the field names of the row |

Array elements, map values and row fields are written the same way as columns of their type, at every depth that `fluss-rs` 1.0 can load, see [Limitations](#limitations). A null `ARRAY`, `MAP` or `ROW` is written as `null`, and an empty array or map as `[]` or `{}`.

Timestamps keep every fractional digit the column holds, so the default `TIMESTAMP(6)` keeps its microseconds. They are formatted the same way the PostgreSQL source formats them: `TIMESTAMP` carries no timezone and is written without one, while `TIMESTAMP_LTZ` is an instant and is written in UTC.

Rows are decoded with the table schema read when the connector starts. A row written before a column was added carries `null` for it, and a column added after startup stays out of the output until the connector restarts.

Rows the cluster has already moved to remote storage are read from there, with the credentials the cluster hands out. The client reads remote storage on a local file system, S3 or OSS. Reading from a cluster that tiers to another store, such as HDFS, fails, and S3 has [limits](#limitations). The client downloads those segments into a `fluss-remote-logs*` directory under the system temp directory and removes it when the connector closes, so a runtime that is killed leaves the directory behind.

A client that was replaced while a server stayed silent keeps its directory as well, see [Limitations](#limitations).

Every message carries an `id` derived from its bucket and offset, for an update the offset of the new row, so a consumer can spot a record replayed after an at-least-once redelivery (the Apache Iggy server does not deduplicate on it).
The id is unique within one table only. Another table, or the same table dropped and created again, produces the same ids, so deduplicate on it only in a topic that one table feeds.
The offset fills the low 64 bits, the bucket the next 32, and the top bit is always set, since a zero id would be replaced with a random one when the message is sent.

The connector also hands the runtime the Fluss record timestamp as `origin_timestamp`, in microseconds. Transforms can read it, but the runtime does not put it on the Apache Iggy message, so Apache Iggy stamps each message with its own time. Turn on `include_metadata` to keep the record timestamp in the payload as `_fluss_timestamp`, or as `source.timestamp` for a primary-key table.

## Limitations

These are the limits of this connector. Some of them come from the `fluss-rs` 1.0 client.

- **`payload_format = "arrow_ipc"` is not implemented yet.** The client does expose an Arrow `RecordBatch` scanner, but it uses a different offset-tracking path, so it is left for a follow-up.
- **Partitioned tables are not supported.** They are detected and rejected at startup.
- **A primary key with a `FLOAT`, `DOUBLE` or `TIME(4)` to `TIME(9)` column is rejected at startup.** Fluss keeps a separate row for each of `NaN`, `Infinity` and `-Infinity`, which JSON numbers cannot hold, and for each of `0.0` and `-0.0`, which most consumers read as equal. A consumer could not tell which of these rows a change is for. `TIME` is read in milliseconds only, and a key column cannot be left out of `columns`.
- **Keys that differ only beyond their declared type arrive as one key.** Fluss can keep a row for each key value that is longer or finer than its column declares, but its changelog cuts such values. It drops the bytes after the first `n` in a `BINARY(n)` key, the digits below a second in a `TIME(0)`, `TIMESTAMP(0)` or `TIMESTAMP_LTZ(0)` key, and the digits below a microsecond in a `TIMESTAMP` or `TIMESTAMP_LTZ` key of precision 4 to 6.
  The connector cannot tell such rows apart. Write only values that fit the declared type of the column.
- **Only the `ARROW` log format is read.** `fluss-rs` 1.0 cannot scan a table with another `table.log.format`, such as `COMPACTED`, and the connector fails at startup.
- **Do not set `exactly_once` for this source.** The runtime's [exactly-once mode](../../runtime/README.md#exactly-once-sources) needs the same messages from the same state, but after a restart the first poll from the saved offsets can return other rows than the batch in flight. A batch with another row count can land twice. On a table with several buckets, one with the same count passes as a duplicate, so its rows are dropped while the offsets move past them.
- **Rows that cannot be converted are skipped.** A value the JSON mapping cannot hold, such as a date beyond what `chrono` represents, fails the same way on every read. Such a row is dropped and logged at error level with its bucket and offset, the offsets move past it, and the number of skipped rows is logged when the connector closes.
  In a primary-key table that drops the whole change, except for an update whose previous row alone cannot be converted. After a dropped update or delete the consumer still holds the row from before it.
- **Rows in remote storage on S3 may not arrive.** `fluss-rs` 1.0 does not send the session token that the cluster hands out, so a store that checks it, such as MinIO, refuses every read. AWS S3 also requires the token. The client also takes the region only from `AWS_REGION` or the AWS configuration of the host, not from the cluster.
  With any remote storage, a download that fails can keep its bucket from being read until the connector restarts, also the rows that are still on the tablet servers. Other buckets that need remote rows can stop with it. The status stays `running`.
- **A column nested too deep fails the start.** `fluss-rs` 1.0 reads the table metadata with a JSON parser that stops at 128 levels. It loads a column of up to 122 `ARRAY` or `MAP` levels, or 40 `ROW` levels, where one `ROW` level counts as three of the others. With a deeper column the connector fails at startup, even when `columns` leaves that column out.
  Such a column added after startup makes every reconnect fail, and the check that runs once per `request_timeout` warns that it could not read the table id and the end offsets. Polls can fail as soon as a row is written with the new column in the schema, and every poll fails after a bucket leader moves or a fetch request fails, while the status stays `running`.
- **A value in whole seconds far outside its range can read as another time.** `fluss-rs` 1.0 turns the seconds of a `TIME(0)`, `TIMESTAMP(0)` or `TIMESTAMP_LTZ(0)` value into milliseconds without an overflow check. A value far outside the range of its type then fails its row, or it is written as another time without an error.
  As a `MAP` key, such a value can read as another key, also one in range, and one entry replaces the other. A column that `columns` selects is rejected at startup when it holds a `MAP` keyed by `TIMESTAMP(0)` or `TIMESTAMP_LTZ(0)`. A `MAP` keyed by `TIME(0)`, the default `TIME`, is read, since a time of day never reaches the overflow.
- **A stop right after starting from `latest` can miss rows.** The resolved start offsets stay in memory until the batch that carries them alone is acknowledged. That batch is the first poll, sent before anything is read. If the connector crashes or is stopped in that window, the next start resolves `latest` again and misses the rows written in between.
- **A state file that cannot be written keeps that window open.** That batch carries no rows, so rejected rows cannot hold it back. A failed state save does: the runtime rejects the batch, and after five rejections in a row it stops the source with the start offsets still unsaved.
- **An unreadable saved state stops the connector at startup.** Starting over from `starting_offset` could skip rows that were never delivered, `latest` above all, so the connector refuses to open until the saved state is removed (the `source_<key>.state` file under the runtime's state path with the default file storage). A saved state that names no table, holds no offsets or holds a negative offset is refused the same way.
  An empty state file is not refused: the file storage reads it as no state, so the connector starts from `starting_offset` again, and from `latest` it skips what was not delivered yet.
- **A saved state only fits the table it was read from.** The state records the table name, its id and when it was created. The connector refuses to open over a state saved for another table, for a table dropped and created again under the same name, or for a table of that name on another cluster, until that state is removed.
- **When the connector fails to open, only the runtime log gives the reason.** The runtime reports a generic initialization error in `last_error`. The SDK logs the cause at error level, as `Failed to open source connector with ID: <id>. <error>`, or as `Failed to parse configuration for source connector with ID: <id>. <error>` when a required setting is missing or a value does not fit the type of its setting, such as `batch_size = -1`.
- **A cluster outage does not show in the connector status.** While the servers refuse connections, the `fluss-rs` client retries inside each poll and returns no rows, so the source stays `running` and counts no error. Only warnings in the runtime log show the outage. Reading resumes from the same offsets once the cluster is back.
- **A server that stops answering is noticed only after `request_timeout`.** `fluss-rs` 1.0 puts no deadline on a request, so a connection that stays open without answering would leave the scanner waiting on it. The check runs between polls, so it can take `poll_timeout` plus `poll_interval` plus twice `request_timeout` until the connector reports an error. It then connects again from the last acknowledged offsets, after the wait below.
- **The wait before connecting again grows.** It is `poll_interval` or at least `1s` at first and doubles with each further attempt that fails or gets no answer, up to `5m`, or `poll_interval` if that is longer. An answered request for the end offsets starts it over. The buckets of a silent server can lag its return by up to that wait and one more poll.
- **Reading goes on while the connector waits to connect again.** It keeps polling the client it has, so the buckets whose servers answer keep delivering. The read after an attempt or a check that fails polls that client before anything is tried again, so these buckets are read between attempts even when `poll_interval` is as long as the wait.
  An attempt itself holds every bucket for up to twice `request_timeout` while a server is still silent: once for the connection, and once for the end offsets that the new client is asked for before it is read. A check at the cap below holds every bucket for up to `request_timeout`, or three times that while buckets are set aside. A check that gets only errors back holds them for up to half of `request_timeout` more, while it looks up the bootstrap servers again.
- **Connecting again keeps what the connector opened with.** The new client reads the same table with the same columns. If the table was dropped and created again, or one of those columns was dropped, renamed or changed type, polls fail without connecting, and the status stays `running`. A restart reads the columns as they are now, but it refuses the saved state of a table that was created again until you remove that state.
- **A table created again is noticed at the next check.** `fluss-rs` 1.0 ignores the error a scanner gets for a dropped table and returns no rows, so with the end offsets the connector also asks which table goes by the name. The check runs once per `request_timeout`, but not while the connector waits to connect again, and the new client is refused then. Once it is another table, polls fail without connecting, as above.
- **A replaced client is not released while its server stays silent.** `fluss-rs` 1.0 neither cancels the fetch requests of a dropped client nor puts a deadline on them. The client stays in memory with its connections, its buffered fetch responses (up to about 1 MiB per bucket) and its `fluss-remote-logs*` directory, until the server closes them or the runtime stops.
  Once three replaced clients are still waiting, a reconnect that is due checks the client in place instead, and the next attempt follows the next wait, so a long silence holds at most three clients. That check also updates the leaders the client knows, so a bucket whose leader moved to another server is read again. A bucket whose leader stays silent is not read until one of the replaced clients lets go.
  Each check leaves one or two small requests waiting on each server that does not answer, so these requests grow by up to two per silent server for each wait. The wait grows to `5m`, or to `poll_interval` if that is longer. All connectors of the runtime share its file descriptors.
- **An offset outside a bucket's range is not reset.** A `starting_offset`, or an offset restored from the state after retention removed its rows, can fall outside what a bucket still holds. A poll fails on it, one for each such bucket.
  Unless it waits to connect again, the connector asks the cluster what every bucket holds, names the ones outside in the error and sets them aside: it stops fetching them, reads the others on and logs an error for them once per `request_timeout`. The status stays `running`.
- **A bucket set aside is read again when it holds its offset.** That happens when a table grows up to a `starting_offset` past its end. The connector looks once per `request_timeout`, and not while it waits to connect again. The connector sets a bucket aside because `fluss-rs` 1.0 ends a poll at the first fetch that fails and drops the rows it had collected from other buckets, so a bucket that fails every fetch could keep the rows of the others from ever arriving.
- **Writes that change nothing can leave a saved offset behind.** In a primary-key table such a write batch still takes one offset, for example a delete of missing keys or a repeated key under the `first_row` merge engine. `fluss-rs` 1.0 does not report that offset, so the connector cannot save it.
  When a bucket gets only such writes until `table.log.ttl` removes the segment of the saved offset, a restart or a failed poll finds that offset out of range and sets the bucket aside. No change is lost by then.
- **A reconnect fetches a bucket set aside once more.** The new client starts with every bucket, so a poll fails again for each bucket out of range before it is set aside again.
- **Any other fetch error that repeats on one bucket can hold every bucket back.** Only an offset out of range sets a bucket aside. A bucket whose fetch keeps failing for another reason, such as a corrupt batch, a denied read or a `MAP` with a null key, fails poll after poll, and with `fluss-rs` 1.0 the rows collected from other buckets in such a poll are dropped and read again.
  The Fluss Java client writes a null key without an error, and `fluss-rs` 1.0 cannot decode the batch that holds it, even when `columns` leaves that column out. The only way past it is a new start after that batch, as the next point describes.
- **No setting changes a saved offset.** The connector does not move to the earliest or latest offset on its own. To get past an offset out of range, stop the connector, remove the saved state if one was written, and start again with a `starting_offset` that the table holds. Every bucket then starts from it: `earliest` sends again what was already delivered, and `latest` skips what was not read yet.

## Build and test

```bash
cargo build --release -p iggy_connector_fluss_source
cargo nextest run -p iggy_connector_fluss_source --lib
```

The integration tests need Docker. Testcontainers starts Apache Fluss 1.0.0, and each test starts the `iggy-server` that `./scripts/build-test-server.sh` builds.

```bash
cargo build -p iggy-connectors -p iggy_connector_fluss_source
cargo nextest run -p iggy_connector_fluss_source --test fluss
```
