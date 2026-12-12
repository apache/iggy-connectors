# Redis Streams Source Connector

The Redis source reads entries from one Redis stream with `XREAD` and sends
each entry to an Iggy topic as a JSON message. It saves the ID of the last
entry Iggy accepted and resumes after it on restart.

## Features

- **Blocking reads**: `XREAD COUNT batch_size BLOCK block_time`, so an idle
  stream costs one request per `block_time`.
- **At-least-once delivery**: the position moves only after the batch reaches
  Iggy and its checkpoint is saved. A failed batch is sent again
  from memory.
- **Restart recovery**: the checkpoint holds the Redis server and database
  (host, port and database number, without credentials), the stream name and
  the last entry ID. State for another server, database or stream, or an ID
  `XREAD` would reject, starts from the oldest entry with a warning. A saved
  ID ahead of the stream, or a missing stream, fails the start: delete the
  state to reread it.
- **Traceable messages**: the message ID is built from the Redis entry ID,
  and every message carries the `redis.stream` and `redis.entry_id` headers,
  so consumers can drop duplicates.
- **Startup checks**: the configuration is validated before connecting, and
  a key that is not a stream fails startup.

## Configuration

Use the broker credentials and main runtime configuration from the
[source guide](https://iggy.apache.org/docs/connectors/sources/source/#configuration).
Build from the root of this repository:

```bash
cargo build --release -p iggy_connector_redis_source
```

Save one connector entry in the runtime's connector directory. The runtime
creates the destination stream and topic when they do not exist. An existing
topic must use `durability = "persisted"`.

```toml
type = "source"
key = "redis"
enabled = true
version = 0
name = "Redis source"
path = "target/release/libiggy_connector_redis_source"
plugin_config_format = "json"

[[streams]]
stream = "orders_stream"
topic = "orders"
schema = "json"
batch_length = 100
linger_time = "5ms"

[plugin_config]
connection_string = "redis://127.0.0.1:6379"
stream_name = "orders"
block_time = "1s"
batch_size = 100
```

| Option | Type | Default | Description |
| ------ | ---- | ------- | ----------- |
| `connection_string` | string | required | Redis URL, for example `redis://user:password@host:6379/0`. Use `rediss://` for TLS |
| `stream_name` | string | required | Redis stream to read, 1 to 255 bytes |
| `block_time` | string | `"1s"` | How long one `XREAD` waits for new entries, at least 1 ms |
| `batch_size` | integer | `100` | The most entries one `XREAD` returns, greater than zero |

`connection_string` can hold a password. Supply it through
`IGGY_CONNECTORS_SOURCE_REDIS_PLUGIN_CONFIG_CONNECTION_STRING` instead of
committing it. The connector never logs it.

A private certificate authority is trusted through `SSL_CERT_FILE` in the
runtime's environment. It applies to the whole runtime process.

## Messages

Each entry becomes one message whose payload is a JSON object of the entry's
fields. Every value is a JSON string: `XADD orders * item book qty 1` arrives
as `{"item":"book","qty":"1"}`. Field order is not preserved. Redis allows the same field name twice in one
entry. The message keeps only one value for that name. The message ID
is the entry ID as one number (milliseconds in the upper 64 bits, sequence in
the lower 64), so an entry read again keeps its ID.

An entry with a field value that is not valid UTF-8 is skipped with a warning
naming the entry ID and field. A field name that is not valid UTF-8 fails
every read until that entry is removed from Redis.

## Limitations

- One stream per connector instance, no consumer groups (`XREADGROUP`).
- A first run reads the stream from its oldest entry.
- Entries trimmed (`MAXLEN`, `XTRIM`) while the connector is stopped are not
  read, and the gap is not reported. The same holds after the SDK stops the
  connector on repeated `Nack` results, which drops the batch held in memory.

The [Redis source page](https://iggy.apache.org/docs/connectors/sources/redis/)
covers polling, delivery and state in detail.

## Testing

The unit tests need nothing else:

```bash
cargo nextest run -p iggy_connector_redis_source --lib
```

The integration tests start Redis in Docker and run the runtime with the
plugin. Build the test server once per core pin, then the binaries:

```bash
./scripts/build-test-server.sh
cargo build -p iggy-connectors -p iggy_connector_redis_source
cargo nextest run -p iggy_connector_redis_source --test redis
```
