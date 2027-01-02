# Apache Iggy S3 Sink Connector

Writes messages from Iggy streams to Amazon S3 and S3-compatible object stores (MinIO, Cloudflare R2, DigitalOcean Spaces, Backblaze B2).

## Features

- Buffered uploads with configurable file rotation (by size or message count)
- Multiple output formats: JSON Lines, JSON Array, Raw
- Optional gzip or zstd compression for every output format
- Configurable path templates with variables for stream, topic, date, hour, partition
- S3 keys include offset ranges for human-readable object naming
- Optional metadata and header inclusion in output
- Support for custom endpoints (MinIO, R2) and path-style addressing
- Retry with exponential backoff and jitter on transient upload failures
- At-least-once delivery with the runtime's `[delivery]` table

## Configuration

### Connector Runtime Config

Start the broker. Then build and start the connector runtime from the root of this repository. Use the [sink guide](https://iggy.apache.org/docs/connectors/sinks/sink/) for broker credentials and the main runtime configuration. Save the following connector entry in its configured connector directory and append one `[plugin_config]` table. Create the bucket separately before startup.

```toml
type = "sink"
key = "s3"
enabled = true
version = 0
name = "S3 sink"
path = "target/release/libiggy_connector_s3_sink"
verbose = false
plugin_config_format = "toml"

[[streams]]
stream = "application_logs"
topics = ["api_requests", "errors"]
schema = "json"
batch_length = 1000
consumer_group = "s3_sink"
```

### Plugin Configuration

```toml
[plugin_config]
bucket = "my-data-lake"
prefix = "iggy/raw"
region = "us-east-1"
# endpoint = "http://localhost:9000"       # for MinIO / S3-compatible stores
# access_key_id = "AKIA..."               # omit to use env vars / instance profile
# secret_access_key = "..."               # omit to use env vars / instance profile
path_template = "{stream}/{topic}/{date}/{hour}"
file_rotation = "size"
max_file_size = "8MiB"
output_format = "json_lines"
compression = "none"                     # none | gzip | zstd
include_metadata = true
include_headers = true
max_attempts = 3
retry_delay = "1s"
```

### Options Reference

| Option | Type | Default | Description |
| ------ | ---- | ------- | ----------- |
| `bucket` | String | **required** | S3 bucket name |
| `region` | String | **required** | AWS region (e.g. `us-east-1`) |
| `prefix` | String | `None` | Prefix for data objects and loss markers; outer slashes are removed |
| `endpoint` | String | `None` | Custom S3 endpoint for MinIO, R2, etc. |
| `access_key_id` | String | `None` | AWS access key; omit for env/instance profile |
| `secret_access_key` | String | `None` | AWS secret key; omit for env/instance profile |
| `path_template` | String | `{stream}/{topic}/{date}/{hour}` | Template for S3 key directory structure |
| `file_rotation` | String | `size` | Rotation strategy: `size` or `messages` |
| `max_file_size` | String | `8MiB` | Size rotation threshold, positive and at most `5GiB`; validated in both modes |
| `max_messages_per_file` | Integer | `None` | Positive count required in `messages` mode; ignored by size rotation |
| `output_format` | String | `json_lines` | Output format: `json_lines`, `json_array`, or `raw` |
| `compression` | String | `none` | File compression: `none`, `gzip`, or `zstd` |
| `include_metadata` | Boolean | `true` | Include stream/topic/partition/offset/timestamp in JSON output |
| `include_headers` | Boolean | `false` | Include available headers in JSON output, independently of metadata |
| `max_attempts` | Integer | `3` | Upload attempts of the sink; `0` and `1` both allow one (alias: `max_retries`) |
| `retry_delay` | String | `1s` | Base exponential delay (humantime format); zero allowed, invalid values reject startup |
| `path_style` | Boolean | auto | Force path-style S3 addressing; auto-enabled when `endpoint` is set |

Each stream/topic/partition has its own buffer across polls. Rotation checks run after appending a record. Size mode counts formatted record bytes without JSON delimiters/brackets, so the threshold is not a hard object-size limit. Message-count mode does not also enforce the size threshold.

At most once there is no timer flush: partial buffers wait for the threshold or close. At least once the runtime's flushes upload them, see [At least once](#at-least-once). Uploads use one `PutObject`, not multipart upload, and must fit the destination's single-upload limit.

Format names are case-insensitive; `jsonl` and `jsonlines` alias `json_lines`.

### Compression

Set `compression = "gzip"` or `compression = "zstd"` to compress each finalized file before upload.
The setting applies to JSON Lines, JSON Array, and Raw output, including partial files uploaded by a flush or on close.
Values are lowercase; unsupported values prevent the connector from opening.
Omitting the setting or using `none` preserves uncompressed output and its existing object keys.

| Compression | Object extensions |
| ----------- | ----------------- |
| `none` | `.jsonl`, `.json`, `.bin` |
| `gzip` | `.jsonl.gz`, `.json.gz`, `.bin.gz` |
| `zstd` | `.jsonl.zst`, `.json.zst`, `.bin.zst` |

The extension names the codec. The sink sets no `Content-Encoding` header, so HTTP clients download the compressed bytes unchanged.
Rotation thresholds still count uncompressed formatted record bytes or messages.
Compression uses the libraries' default levels, runs once per file, and reuses the same compressed bytes on retries.
zstd frames include a content checksum and the decompressed size.
Small or incompressible files can grow. Readers must support the selected codec.
Loss markers remain uncompressed text, even though their keys follow the data object's suffix,
for example `.jsonl.gz.lost`.

Compression runs inside the `consume`, `flush` or `close` call that uploads the file and temporarily holds both the finalized and encoded bytes.
Choose file sizes that fit your CPU and memory budget and leave room for format and compression overhead within
the single-upload limit. Changing compression changes object keys; replaying the same offsets after a change
can create additional objects.

### Path Template Variables

| Variable | Description | Example |
| -------- | ----------- | ------- |
| `{stream}` | Iggy stream name | `application_logs` |
| `{topic}` | Iggy topic name | `api_requests` |
| `{partition}` | Partition ID | `1` |
| `{date}` | UTC date from first message in buffer | `2026-03-16` |
| `{hour}` | UTC hour from first message in buffer | `14` |
| `{timestamp}` | Epoch millis derived from first message timestamp in buffer (deterministic) | `1773669600000` |

**Note:** `{timestamp}`, `{date}`, and `{hour}` are all derived from the first message timestamp in each buffer. They are deterministic across retries within the same process. However, a process restart resets in-memory buffers, so batch boundaries (and therefore timestamps in the key) may differ after recovery.

Stream/topic substitutions keep ASCII letters, digits, `.`, `_` and `-`, replacing other characters with `_`. Ensure names remain distinct after sanitization and keep stream/topic separation in the template. Different inputs can otherwise overwrite the same object key.
The filename includes partition ID (at least five digits) and first/last offsets (twenty digits each), with `.jsonl`, `.json` or `.bin` extension, followed by `.gz` or `.zst` when compression is set. Bucket versioning can retain overwritten versions; offset naming is not a global deduplication guarantee.

### Credentials

The pinned `aws-creds` chain tries these sources in order:

1. **Explicit config**: both `access_key_id` and `secret_access_key`, or neither. This path has no session-token option.
2. **Environment**: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN` / `AWS_SECURITY_TOKEN`.
3. **Credentials file**: `AWS_SHARED_CREDENTIALS_FILE` or `~/.aws/credentials`, using `[default]`. The plugin does not select `AWS_PROFILE`.
4. **STS web identity**: `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`.
5. **ECS relative-URI credentials**: `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`.
6. **EC2 instance metadata**: IMDSv2, then v1.

For temporary key pairs, supply the token through the environment or shared credentials file. This is not the AWS SDK credential chain.

Startup initiates a multipart upload at `<prefix>/.iggy-sink-probe` (bucket root when the prefix is empty) and aborts it before consuming messages. No parts are uploaded and no object is published or deleted. Both steps must succeed: missing buckets, denied writes or failed cleanup prevent startup. The credentials need `s3:PutObject` and `s3:AbortMultipartUpload` on the probe key, plus `s3:PutObject` on data and loss-marker keys. Neither `ListBucket` nor `DeleteObject` is required.

Each probe step uses `max_attempts` and `retry_delay` for HTTP 408, 429 and 5xx failures. Abort also retries transport failures. Initiation does not retry an ambiguous transport failure because the upload ID may be lost. A crash or lost response can leave an incomplete upload, so configure an `AbortIncompleteMultipartUpload` lifecycle rule. Failed aborts report the upload ID for cleanup.

A probe that fails leaves the sink in status `error`, also when S3 was only unreachable for a moment. The runtime does not open it again by itself, so restart the sink once S3 answers, for example with `POST /sinks/{key}/restart`.

## Output Example

With `output_format = "json_lines"` and `include_metadata = true`, writing `api_requests` messages produces:

```text
s3://my-data-lake/iggy/raw/application_logs/api_requests/2026-03-16/14/00001-00000000000000000000-00000000000000000999.jsonl
```

Each line:

```json
{"offset":42,"timestamp":"2026-03-16T14:02:31Z","stream":"application_logs","topic":"api_requests","partition_id":1,"payload":{"method":"GET","path":"/api/users","status":200}}
```

Both JSON formats wrap the payload under `payload`, including when metadata is disabled. JSON values retain their shape; text variants become strings, and Proto variants become the JSON document they hold when the text parses as JSON (the descriptor-less `proto_convert` fallback) or a string otherwise. Valid JSON raw bytes are parsed; other raw bytes, Avro and FlatBuffer variants become base64 strings without an encoding tag.
Metadata timestamps use UTC second precision; IDs, checksums and origin timestamps are omitted. Headers are independent of metadata: strings remain strings, raw values become base64, booleans remain booleans, supported numeric values become JSON numbers, and other values use strings. A string value that is not valid UTF-8 is written with replacement characters.

A string header key keeps its own name. A string key that starts with `~` becomes `~string:<key>`, a string key that is not valid UTF-8 becomes `~string_b64:<base64url>`, and a key of any other kind becomes `~<kind>:<value>`, for example `~int32:1` or `~raw:AQI`. Earlier versions wrote every non-string key as `""`, so that only the last one survived. Generated names in base64url can differ only by case, so readers that fold case, such as Athena, can merge them.

Raw output concatenates payload bytes without delimiters and ignores both inclusion flags. Use `schema = "raw"` without payload-changing transforms to preserve original bytes; JSON decoding followed by raw output can reserialize the payload.

## S3-Compatible Stores

Replace the earlier `[plugin_config]` table with one of these examples. Supply an existing bucket and credentials with the required permissions. The [website walkthrough](https://iggy.apache.org/docs/connectors/sinks/s3/) includes local MinIO setup and Iggy CLI commands.

### MinIO

```toml
[plugin_config]
bucket = "my-bucket"
region = "us-east-1"
endpoint = "http://localhost:9000"
access_key_id = "minioadmin"
secret_access_key = "minioadmin"
```

### Cloudflare R2

```toml
[plugin_config]
bucket = "my-bucket"
region = "auto"
endpoint = "https://<account-id>.r2.cloudflarestorage.com"
access_key_id = "..."
secret_access_key = "..."
```

## Delivery Semantics

The sink delivers at most once by default, and at least once when the connector asks for it.

In both modes the sink retries HTTP 408, 429 and 5xx responses, plus rust-s3 request errors, using exponential backoff with jitter capped at 60 seconds.
At least once it also retries the HTTP 400 that carries the code `RequestTimeout`, which S3 sends when a request body stalls, or `ExpiredToken`, which the next attempt gets past when the credentials come from a source that refreshes them. At least once a 400 whose response body does not arrive whole is retried in the same way. At most once neither 400 is retried.
At least once it also retries the HTTP 307 that carries the code `Redirect` or `TemporaryRedirect`, which S3 sends while the DNS record of a bucket is updated. The sink sends the upload to the same address again and does not follow the redirect. At least once a 307 whose response body does not arrive whole is retried in the same way. At most once no 307 is retried.
Other HTTP statuses stop that upload, and the error names the S3 error code, `no error code` when the response has none, or `incomplete response body` when its body did not arrive whole. `Retry-After` is not parsed.

`max_attempts` limits the sink's upload attempts, each a `PutObject` with a 60-second timeout, and is not a total time budget. Within an attempt the HTTP client can send the request again when a reused connection closed before the request went out, or over HTTP/2 when the server refuses it. An upload follows no redirect: apart from the 307 that at-least-once delivery retries, a 3xx answer stops that upload like any other status that a retry cannot fix.

### At most once

The runtime auto-commits while polling, logs/counts a failed plugin callback, and continues without replaying that batch. A successful callback may only mean that messages were buffered; processed counts do not establish S3 delivery. A crash loses unflushed buffers.

### At least once

A `[delivery]` table with `guarantee = "at_least_once"` makes the runtime store an offset only after the file that holds the message is in S3. See the runtime's [sink delivery guarantees](../../runtime/README.md#sink-delivery-guarantees).

```toml
[delivery]
guarantee = "at_least_once"
flush_interval = "1m"
flush_max_messages = 100000
```

- **The delivery settings size the files.** Every flush uploads what each partition holds, before the file reaches its rotation size. Without `flush_interval` the runtime flushes after every batch, so the sink writes at least one object for every batch that delivers a message. Set `flush_interval` and `flush_max_messages` to the file size you want.
- **Rotation uploads full files, and the flush uploads the remainder.** Rotation uploads every file that fills up before a flush is due, also in the middle of a batch: a batch that crosses the rotation threshold several times writes one full file each time, and the flush uploads only the remainder.
- **Larger files mean more redelivery.** Messages since the last flush are delivered again after a failure or a crash.
- **A file must upload within 60 seconds.** A larger file times out on every attempt and is built again from the same messages, so the topic does not advance. Keep `max_file_size` and the delivery settings below what your uplink sends in that time.
- **A flush uploads its partitions one after another.** The topic waits for it, so a flush after every batch costs one upload per partition with new messages.
- **A redelivery can write an overlapping object.** When the process stops after an upload and before the offset is stored, or an upload succeeds and its response is lost, the sink writes those messages again. The same happens when another upload since the last flush fails, including one of another partition in the same flush. The new file starts at the same offset and can end at another one, so its key differs and both objects stay.
- **Only records with metadata can be deduplicated.** With `include_metadata = true` each record carries its `offset` and `partition_id`, so a reader can drop the copies. With `include_metadata = false` or `output_format = "raw"`, which never writes metadata, a reader cannot tell them apart, and the sink logs a warning at startup.
- **A failed upload loses nothing.** The sink returns the error, writes no `.lost` marker, and the runtime hands the messages over again after its own backoff. That happens after the sink's `max_attempts`, so `max_attempts = 1` leaves the waiting to the runtime, whose backoff stops at once on shutdown.
- **A refused upload or a message the sink cannot write stops the topic.** A status that a retry cannot fix, such as 403 or 404, is a permanent failure, and so is a message that does not serialize or whose timestamp is out of range. The runtime stops the delivery of that topic with an error.
- **A restart helps once the bucket accepts the upload.** It delivers the messages again. A message the sink cannot write stops the topic again at the same place, until its offset is stored for the consumer group of the sink. The server accepts that offset only from a member of the consumer group, so stop the runtime, join the group with a client SDK, store the offset, and start the runtime again. The sink's error names the offset.
- **Storing an offset skips everything before it.** Messages before that offset that no flush covered may not be in S3 yet, and storing the offset skips them too. Deliver them first, for example with a restart without `flush_interval` and with `batch_length = 1`, which uploads each message before the next one. Remove `min_count` for that restart or set it to 1 as well: the sink does not start with a `min_count` above `batch_length`.
- **That restart can write again what rotation already uploaded.** Rotation uploads a file before its offsets are stored. When rotation wrote offsets 0 and 1 as one object and the flush then fails at offset 2, the restart with `batch_length = 1` writes one object for offset 0 and one for offset 1 next to the object that holds both.
- **A transient failure is delivered again until it succeeds,** or until `retry_max_attempts` stops the topic when it is set.
- **A timestamp out of range stops the topic only in the first message of a file.** The key of a file takes its `{date}`, `{hour}` and `{timestamp}` from the first message of the file, so a later message with such a timestamp is written, and the error names the partition and the first offset of that file.
- **Close uploads nothing.** The runtime flushes before it closes the sink. What no flush covered is delivered again at the next start.
- **A partition that moves away and back can leave stale records in a file.** When a rebalance gives a partition to another runtime and back before a flush, the sink still holds the messages it buffered before the move, and the other runtime delivered them meanwhile. The next file then starts with those copies, and its key takes its first offset, `{date}`, `{hour}` and `{timestamp}` from them, so new messages can land under an older path. Nothing is lost.
- **Such a file can lack offsets that its key names.** The key names the first and last offset of the file, and the offsets missing between them are in the other runtime's file.
- **The closing log counts redeliveries.** `received` counts a message again each time the runtime delivers it, and `uploaded` each time the sink uploads it, so neither is the number of distinct messages in S3.

## Known Limitations

Limitations 1 to 4 apply to at-most-once delivery. Limitation 5 applies to both modes.

1. **No runtime replay**: Auto-commit happens while polling, before the plugin finishes delivery. Callback failures are counted, but the runtime continues polling. There is no end-to-end delivery or deduplication guarantee.

2. **In-memory buffering only**: There is no write-ahead log or timer flush. A crash loses unflushed buffers. Buffers are cleared before upload; a failed upload loses that file's messages and skips the remainder of the current poll.

3. **Loss markers are best effort**: After an upload failure the sink tries to write `<object-key>.lost` with offset range, message count and error. The marker has no message payload, is not a dead-letter queue, and can also fail. Its upload uses the same retry policy.

4. **Close does not report flush failures**: Graceful close attempts remaining uploads, logs errors and returns success. Shutdown success does not establish that every message was stored.

5. **A re-created topic can replace earlier objects**: The key of an object holds only the rendered path, the partition and the offsets. A topic that is deleted and created again under the same name starts at offset 0, so its files can replace the earlier ones without a warning. Use a new `prefix` for it, or turn on bucket versioning.

## Building

```bash
cargo build --release -p iggy_connector_s3_sink
```

The Linux plugin is `target/release/libiggy_connector_s3_sink.so`. The runtime configuration uses the extensionless path shown above.
