# Apache Iggy MSSQL Source Connector (`iggy_connector_mssql_source`)

The **MSSQL source connector** streams row changes from Microsoft SQL Server into Apache Iggy. It reads SQL Server
[change data capture (CDC)](https://learn.microsoft.com/sql/relational-databases/track-changes/about-change-data-capture-sql-server)
change tables with the [`tiberius`](https://crates.io/crates/tiberius) driver, merges every configured table into one
stream in commit order, and emits one JSON event per insert, update or delete.

---

## Architecture Overview

```text
  [ Applications ] ── INSERT / UPDATE / DELETE ──► [ SQL Server tables ]
                                                          │
                                                          │ transaction log
                                                          ▼
                                     [ CDC capture job (SQL Server Agent) ]
                                                          │
                                                          ▼
                                     [ cdc.<capture_instance>_CT change tables ]
                                                          │
                                                          │ SELECT from the change table
                                                          ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                     IGGY CONNECTORS RUNTIME PROCESS                      │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  MSSQL source plugin (libiggy_connector_mssql_source)              │  │
│  │  • Reads change keys from every table, cuts one batch in commit    │  │
│  │    order, then reads only the rows inside the batch                │  │
│  │  • Pairs update before and after images into one event             │  │
│  │  • Stages its checkpoint and commits it only after Iggy ACKs       │  │
│  └─────────────────────────────────┬──────────────────────────────────┘  │
│                                    │ C-ABI FFI boundary                  │
│  ┌─────────────────────────────────▼──────────────────────────────────┐  │
│  │  Runtime core: transforms, state storage, Iggy producer            │  │
│  └─────────────────────────────────┬──────────────────────────────────┘  │
└────────────────────────────────────┼─────────────────────────────────────┘
                                     ▼
                     [ Iggy stream / topic, one partition ]
```

The connector never writes to SQL Server. It does not enable CDC, create capture instances or run cleanup.

### Availability groups

Availability group replicas share one recovery fork and one LSN sequence, so after a failover the connector resumes
on the new primary without a state reset. Point `Server=` at the listener. CDC jobs live in `msdb` and do not fail
over: run `sys.sp_cdc_add_job` for `capture` and `cleanup` on every replica that can become primary. Without a capture
job the connector stays `Running` but sees no new changes. The integration tests do not cover availability groups.

---

## Features

- **Commit order across tables.** Changes from all configured tables are merged by commit LSN, then by command id.
  A transaction that touches two tables arrives in the order SQL Server applied it.
- **Replay-safe order inside a transaction.** An update that SQL Server logs as deletes and inserts, such as swapping
  a unique value between two rows, arrives with every delete before the insert that reuses its value. Applying the
  events one by one does not break a unique constraint.
- **At-least-once delivery with stable ids.** The checkpoint advances only after Iggy accepts a batch. Every event
  carries a deterministic message id, so a batch read again after a failure has the same ids.
- **Bounded batches.** `batch_size` is the target number of change rows per poll, and `max_batch_bytes` is the
  target size of a batch in bytes. A large transaction is split across batches without loss.
- **Update pairing.** The before and after images of an update become one event. A primary key update stays a
  delete plus an insert, as SQL Server records it.
- **Honest before images.** Values that SQL Server did not record are listed in `unavailable_columns` instead of
  being reported as `null`.
- **Loss detection.** The connector stops instead of skipping changes when CDC cleanup has deleted rows it has not
  read, when a capture instance disappears, or when the database was restored or re-created.
- **Capture instance rotation.** A second capture instance created for a schema change is picked up at restart
  without loss, if the order under [Capture Instance Rotation](#capture-instance-rotation) is followed.

---

## CDC Setup and Permissions

A DBA enables CDC before the connector starts. The connector checks the setup at startup and fails with a message
that names the problem.

```sql
USE shop;
EXEC sys.sp_cdc_enable_db;
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'users',
    @role_name     = NULL;   -- or a gating role, see below
```

SQL Server Agent must be running. Without it the capture job never runs and the change tables stay empty. In the
official container image, set `MSSQL_AGENT_ENABLED=true`.

The connector login needs no server-level permission, and none beyond these in the database. This script creates
one. Fill in the placeholders and repeat the per-table and per-role lines as needed:

```sql
USE master;
CREATE LOGIN [<user>] WITH PASSWORD = '<password>';

USE [<database>];
CREATE USER [<user>] FOR LOGIN [<user>];
GRANT SELECT ON SCHEMA::cdc TO [<user>];
-- For each source table. SELECT on every captured column also works, computed columns included.
GRANT SELECT ON [<schema>].[<table>] TO [<user>];
-- For each capture instance enabled with @role_name. sp_cdc_enable_table creates the role.
ALTER ROLE [<gating_role>] ADD MEMBER [<user>];
```

| Grant | Needed by | Without it |
| --- | --- | --- |
| `SELECT` on schema `cdc` | `cdc.change_tables`, `cdc.captured_columns`, the change tables `cdc.<instance>_CT` and their column types in `sys.columns` | `server error 229` (permission denied) |
| `SELECT` on the source table, or on every captured column, computed ones included | `OBJECT_ID` when resolving `tables`, and `sys.fn_cdc_get_min_lsn` | `table <table> does not exist, or the login has no permission on it`, or the gating role row below |
| Gating role membership, when `@role_name` was set | `sys.fn_cdc_get_min_lsn`, which returns zero for a caller it does not authorize | `no capture instance of <table> …` on a first start, `the login can no longer read the change data of capture instance …` on a restart, and `capture instance … no longer exists, or the login can no longer read its change data` while running. Each names `SELECT on every captured column of the table and membership in the instance's gating role, if one was set` |

`VIEW DEFINITION` on a table is not enough: it resolves the table, but the minimum LSN stays zero. The connector reads
the change tables directly, so the gating role does not grant it access to the changes, but `sys.fn_cdc_get_min_lsn`
still checks the role.

The restore check reads `sys.database_recovery_status` and `sys.databases` for the connected database only. SQL
Server shows a login those rows without any grant, also when `public` lacks `VIEW ANY DATABASE` or the login is
denied it. This was tested on SQL Server 2022.

The capture and cleanup jobs run under SQL Server Agent, not under this login.

The integration tests run the connector as a login with these grants, denied `VIEW ANY DATABASE`. Some start it with
every grant of the script, and some without the gating role membership, to cover what the connector reports when that
is missing.

---

## Configuration Options (`[plugin_config]`)

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `connection_string` | string | required | ADO.NET connection string. It must name the server with `Server=` (or `Data Source=`) and the database with `Database=` (or `Initial Catalog=`). Never logged, but the runtime's HTTP API returns it in plain text (`GET /sources/{key}/configs/plugin`), so set the runtime's `api_key`. |
| `tables` | array of strings | required | Unquoted `schema.table` names, for example `["dbo.users", "sales.order items"]`. |
| `poll_interval` | duration | `"1s"` | Delay between polls. Also the reconnect backoff. |
| `batch_size` | integer | `1000` | Target change rows per batch. A batch can exceed it to finish its last position, so `batch_size = 1` still reads both rows of an update. |
| `max_batch_bytes` | integer | `33554432` (32 MiB) | Target size of one batch, in bytes. A batch can exceed it to hold its first change. See [Batch size in bytes](#batch-size-in-bytes). |
| `query_timeout` | duration | `"30s"` | Upper bound for connecting and for each query. The connection is dropped when it expires. |
| `start_position` | `"earliest"` or `"latest"` | `"earliest"` | Where to start when there is no saved checkpoint. |
| `verbose_logging` | boolean | `false` | Logs every batch at `info` instead of `debug`. |

The connection string must name the server with `Server=` or `Data Source=`. If both are set, `Server` is used. The
driver reads no other alias, such as `Address`, `Addr` or `Network Address`, and without a server it would connect to
`localhost`. Startup rejects a connection string that names no server.

Without a port the connection uses 1433. A named instance (`Server=host\instance`) needs its port, as in
`Server=tcp:host,port`. Without one it needs a SQL Browser lookup, which is not supported, so startup rejects it.

`tables` must not use brackets. Names are resolved by SQL Server, so `dbo.Users` and `dbo.users` are the same table
under a case-insensitive collation, and listing both fails startup.

`start_position = "earliest"` reads every change still retained by CDC. `"latest"` skips the changes CDC has captured
before the first start and reads everything after the capture job's position at that moment
(`sys.fn_cdc_get_max_lsn`). Changes committed shortly before the start that the capture job has not read yet still
arrive, so the cutoff trails the start by the capture lag. Both apply only when no checkpoint is saved.

A table read for the first time starts on the oldest capture instance that holds every change after the checkpoint,
or else on the instance with the oldest retained change. With `earliest` and no checkpoint, that is the oldest
instance.

The login may be unable to read the older of two instances, for example because it lacks that instance's gating
role. The older instance can then hold changes that the newer one does not, and a first read on the newer one would
skip them. Startup fails instead, with `the login cannot read the change data of capture instance …, which can hold
changes that … does not`. There are three ways out:

- Grant the login access to the older instance and restart.
- Wait until CDC cleanup has removed everything the older instance holds from before the newer instance's start,
  then restart. With the default retention that takes three to four days. This gives up the changes only the older
  instance holds, as nothing reads them before cleanup deletes them.
- Drop the older instance and restart. This gives up the same changes.

The same refusal applies to an unreadable newer instance, if a manual cleanup of the older one left the newer one
with changes the older one no longer holds. The two instances then swap roles in the three ways above and in the
exception below.

The check runs only on a table's first read, never for a table that already has saved state. It also does not apply
when the readable instance holds every change after the checkpoint. With `start_position = "latest"` and no saved
checkpoint, that is the case once the capture job has passed the readable instance's start, because each start takes
a new position. A saved checkpoint does not move while startup fails, so then only the three ways above help.

The `latest` position is saved before any change is read. If the connector stops before that save, the next start
picks a new `latest` position. No change from the old position was sent, and changes committed in between are skipped.

### Batch size in bytes

A request to Iggy holds up to `batch_length` messages of a batch (a `[[streams]]` setting, 1000 by default), so the
runtime sends a batch as one request unless `batch_length` is below `batch_size`. With `exactly_once = true` the
runtime sends the whole batch as one request, whatever `batch_length` is. The server rejects a request above its
`message_bus.max_message_size` (64 MiB by default). Changes that each fit can exceed that limit together, for example
1000 rows of 100 KB. Such a batch would be rejected on every attempt, so the connector ends a batch before the
position whose changes would take it past `max_batch_bytes`. The changes left out are read again by the next poll,
which starts without waiting. The connector sizes each read by the bytes per row of the last acknowledged batch that
held changes, so it fetches about as many rows as the budget holds at that size. From one such batch to the next, a
read can at most double in rows, and it shrinks in one step. A backlog that alternates narrow and wide rows therefore
does not swing between a full read and a single row. The cost is a slower climb: after one batch of wide rows, the
reads need several acknowledged batches to grow back to the size the budget holds, at most `batch_size`. Until a batch
with changes is acknowledged, a poll reads about `batch_size` rows. A poll whose rows are much wider than those of
that batch, for example rows of another table, reads the number of rows that was sized for the narrower ones, which
can be far more than the budget holds.

On a table enabled for CDC, SQL Server rejects a single `(max)` value above `max text repl size` (65,536 bytes by
default, error 7139). Rows much larger than that need several such columns or a raised setting.

The count covers the JSON the connector produces, its `mssql.commit_time` header and Iggy's fixed cost per message. It
does not cover a transform that makes messages larger. The default leaves half of the server's default limit for that.
If the server runs with a lower `message_bus.max_message_size`, set `max_batch_bytes` below it. A batch the server
still rejects is sent again on every attempt, and the failure shows late. The server closes the connection on such a
request, and the client first retries, so for a while the connector stays `Running` with no error counted and the
runtime log shows only `Failed to send a request` lines. After about one minute, or about two minutes with
`exactly_once = true`, the runtime logs `Failed to send <n> messages`, counts one error in `/stats` and sets the
connector to `Error`. Each further attempt counts another error. The times are from a test against a server with a 1
MiB limit.

A batch is cut between positions, and it always holds its first one, so one change above `max_batch_bytes` is sent
alone. A position is one change. If SQL Server ever records two changes at one position (start LSN, command id and
sequence value), they stay in one batch, because the checkpoint cannot stand between them. That did not happen on
SQL Server 2022: the delete and insert of a key update get different command ids.

---

## Configuration Examples

### 1. Basic configuration

```toml
type = "source"
key = "mssql"
enabled = true
version = 1
name = "MSSQL source"
path = "target/release/libiggy_connector_mssql_source"
plugin_config_format = "json"

[[streams]]
stream = "cdc"
topic = "mssql"
schema = "json"
partition_id = 0
batch_length = 1000
linger_time = "5ms"

[plugin_config]
connection_string = "Server=tcp:sql.example.com,1433;Database=shop;User Id=iggy_cdc;Password=replace-me;Encrypt=true"
tables = ["dbo.users", "dbo.orders"]
poll_interval = "1s"
batch_size = 1000
start_position = "earliest"
```

### 2. Skip retained history on the first start

```toml
[plugin_config]
connection_string = "Server=tcp:sql.example.com,1433;Database=shop;User Id=iggy_cdc;Password=replace-me;Encrypt=true"
tables = ["dbo.users"]
start_position = "latest"
```

### 3. Local development against a self-signed certificate

```toml
[plugin_config]
connection_string = "Server=tcp:localhost,1433;Database=shop;User Id=sa;Password=replace-me;TrustServerCertificate=true"
tables = ["dbo.users"]
poll_interval = "100ms"
```

---

## TLS

TLS is set in the connection string. `Encrypt=true` encrypts the connection, and so does a connection string without
`Encrypt`. `Encrypt=strict` uses TDS 8.0 strict encryption, which the build supports. `Encrypt=false` leaves the
session unencrypted.

The server certificate is verified whatever `Encrypt` is set to, also with `Encrypt=false`. SQL Server's
auto-generated certificate is rejected, so the server needs a certificate from a trusted authority.
`TrustServerCertificate=true` turns off certificate verification. Use it only for local development, never in
production.

The driver uses rustls and does not link OpenSSL. It reads the trusted roots from the operating system, and on macOS
that links `Security.framework`.

---

## Topic and Ordering

Events are in commit order only within **one partition**. Set `partition_id = 0` on the stream, or use a topic with
one partition. Without either, the runtime producer balances messages across the partitions of the topic, which
reorders events. A topic that the runtime creates has one partition. A topic you create yourself needs
`durability=persisted`: the runtime refuses to start the source without it, but it does not check the partition count.

---

## Event Format

Each message payload is one JSON object (`schema = "json"`):

```json
{
  "source": { "database": "shop", "schema": "dbo", "table": "users" },
  "op": "update",
  "lsn": "0x0000002C000002400003",
  "command_id": 1,
  "seqval": "0x0000002C000002400002",
  "commit_time": "2026-10-20T22:42:52.530+00:00",
  "before": { "id": 1, "balance": "10.50" },
  "after": { "id": 1, "balance": "11.00", "note": "vip" },
  "unavailable_columns": ["note"]
}
```

| Field | Meaning |
| --- | --- |
| `source` | Database from `DB_NAME()`, and the canonical schema and table names. |
| `op` | `insert`, `update` or `delete`. |
| `lsn` | Commit LSN. Every change in one transaction shares it. |
| `command_id` | Order of the change inside its transaction, across tables. |
| `seqval` | Log sequence of the change. The delete and insert of one row in a deferred update can share it. |
| `commit_time` | Commit time from `cdc.lsn_time_mapping`, with a UTC offset. See [Limitations](#limitations) for servers not running in UTC. `null` when that table has no row for the LSN. |
| `before` | Row before the change. `null` for inserts. |
| `after` | Row after the change. `null` for deletes. |
| `unavailable_columns` | Columns SQL Server did not record. They are left out of `before`. |

`unavailable_columns` lists:

- in an update's before image, every LOB column (`(max)` types, `xml`, `geography`, `geometry`, `text`, `ntext`,
  `image`) that the update did not change. SQL Server stores NULL for them.
- in every before image and every delete, `text`, `ntext` and `image` columns.

NULL column values are explicit in the images.

Each message carries one string header, `mssql.commit_time`, with the same text as the payload field `commit_time`,
unless that field is `null`. The message's origin timestamp is the time the runtime sent it, not the commit time.

The message id is a hash of the database name, its recovery fork, the table's `object_id`, commit LSN, command id,
sequence value and operation. Consumers can use it to drop duplicates after a redelivery. The recovery fork is
`sys.database_recovery_status.recovery_fork_guid`. It keeps a restored copy of a database from reusing the ids of the
original, since both can record different changes at the same LSN.

### Value mapping

| SQL Server type | JSON |
| --- | --- |
| `tinyint`, `smallint`, `int`, `bigint` | number |
| `bit` | boolean |
| `decimal`, `numeric`, `money`, `smallmoney` | string with full scale, for example `"10.50"` |
| `real`, `float` | number |
| `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`, `xml` | string, padding kept |
| `date` | `"2026-10-20"` |
| `time`, `datetime`, `datetime2`, `smalldatetime` | ISO 8601 without offset, up to 7 fraction digits |
| `datetimeoffset` | ISO 8601 with offset |
| `uniqueidentifier` | lowercase string |
| `binary`, `varbinary`, `image`, `rowversion` | base64 string |
| `geography`, `geometry`, `hierarchyid` | base64 string of the serialized value |

A column of an alias type or of `sysname` maps as its base type, which is the type its change table has.

Computed columns are left out, because CDC always records them as NULL. A captured column of any other type fails
startup with a message that names it. That includes `sql_variant`, because a string cast truncates long values and
loses float and datetime precision. Leave such columns out with `@captured_column_list`.

### Using `unwrap_envelope`

The `unwrap_envelope` transform with `field = "after"` gives a sink the flat row, but it drops `op`, and a delete
becomes a JSON `null` payload. A sink that must apply deletes needs the full event.

---

## Environment Variable Overrides

Every `[plugin_config]` option can be set through an environment variable. Use this for the connection string, so
the password stays out of configuration files:

```bash
export IGGY_CONNECTORS_SOURCE_MSSQL_PLUGIN_CONFIG_CONNECTION_STRING="Server=tcp:sql,1433;Database=shop;User Id=iggy_cdc;Password=secret"
export IGGY_CONNECTORS_SOURCE_MSSQL_PLUGIN_CONFIG_TABLES='[dbo.users,dbo.orders]'
export IGGY_CONNECTORS_SOURCE_MSSQL_PLUGIN_CONFIG_BATCH_SIZE=500
```

---

## Redelivery and Acknowledgment

1. After a start that changed the state, such as the first one, the first batch is empty and carries only that
   state. No change is read until it is acknowledged. After that, `poll()` reads one batch and stages a candidate
   checkpoint. It never commits it.
2. The runtime sends the batch to Iggy and saves the staged state.
3. On ACK the connector commits the candidate. On NACK it drops the candidate, and the next poll reads the same
   changes again with the same message ids.

The NACK limit is turned off. CDC rows stay in SQL Server until retention cleanup, so an Iggy outage only pauses the
connector. It resumes when Iggy is back, without a restart. The same applies to a transform or encode error that
fails every time: that batch is NACKed and read again forever, so watch the runtime's error count.

A state save can keep failing. What happens then depends on the state backend:

- With the file backend, the save is tried again with every batch, and the same batch reaches Iggy again on every
  attempt, as duplicates.
- With the HTTP backend, a failure that can pass is retried without limit: a timeout, a connection failure, or a
  `408`, `425`, `429` or `5xx` response. While a save is unresolved the runtime sends nothing, and it tries the save
  again before each batch. When the save goes through, the batch is sent again, so each save that fails after its
  batch was sent can add one more copy.
  The connector shows `Error` during that time and returns to `Running` when a batch with changes is acknowledged or
  when a state save succeeds for an empty batch.
- With the HTTP backend, a `409` or `412` for a save is not taken as a conflict at once when an earlier attempt of
  that save reached the state server without a final answer, such as a timeout or a `5xx` response, because that
  attempt may have stored the state or may still run. The runtime reads the stored state. If it still holds the
  version that the save expects, the save stays unresolved and is tried again like a failure that can pass. If it
  holds a new version with the bytes of the save, the save is done. Anything else is a version conflict.
- With the HTTP backend, any other save failure is not retried and latches the state provider. Examples are such a
  version conflict, a `409` or `412` for a save with no uncertain attempt, a lost authorization and a response
  without a strong `ETag`. The runtime logs `latched after a permanent save error` and rejects every later batch
  with `while resolving a pending checkpoint`. The connector shows `Error` and sends nothing until it is restarted.
  Fix the cause on the state server before the restart: a state load that fails at startup stops the whole runtime.
  After the restart the batch may be sent again, depending on what the state server holds.

Deduplicate by message id in every case.

While the save of the first, empty batch keeps failing, no change is sent.

When the connector is caught up, it moves its checkpoint to the newest LSN in the database, even with no changes for
its tables. This keeps the checkpoint ahead of retention cleanup on quiet tables.

Delivery is at least once. A transaction larger than `batch_size` or `max_batch_bytes` is split across batches, so
consumers can see part of a transaction before the rest. A restart resumes after the last saved checkpoint, which can
be inside a transaction. Changes that reached Iggy before their checkpoint was saved, for example because the runtime
crashed in between, are sent again with the same message ids.

Leave `exactly_once` off for this source, and deduplicate by message id instead. `exactly_once = true` does not
reliably remove these duplicates, and it can lose changes. The runtime does not reject the setting for this source.
After a crash, or after a state save that failed, the runtime polls the connector again and expects the batch whose
checkpoint was not saved. The Iggy server that this connector builds against recognizes that batch by its producer,
its sequence and its number of messages, not by its content:

- If the poll returns a different number of changes, for example because more were captured in between, the runtime
  moves to a new epoch and the unsaved batch can land twice. The runtime logs `moves to a new epoch`.
- If the poll returns different changes in the same number, Iggy takes the batch for the one it already holds and
  does not store it, and the checkpoint moves past it. The changes that only the second batch held are lost, and
  nothing is logged. This can happen after a change to `tables` between the crash and the restart, when the
  replayed batch happens to hold as many changes as the first one.

The integration tests do not run this source with `exactly_once`.

---

## Failure Modes

The source stops in two ways: `open()` fails at startup, or a running source stages a stop and the runtime shows the
connector in the `Error` state. The log names the cause.

| Failure | Result |
| --- | --- |
| Invalid configuration, login failure, CDC not enabled, table missing or not captured, unsupported column type, capture instance with only computed columns, two names for one table | Startup fails |
| Saved state cannot be decoded | Startup fails |
| CDC cleanup deleted changes the connector has not read | Startup fails, or a running source stops. Restart a stopped source before any reset: a running source checks only the capture instance it reads, and startup switches to another instance of the table that still holds the changes. If startup fails, see [Recovering from a stop](#recovering-from-a-stop) |
| Capture instance dropped | A running source stops. Restart it with its saved state before any reset: startup switches to another instance of the table that holds every change after the checkpoint, and a reset would skip those with `start_position = "latest"`. If startup fails, follow its error. It says to reset only when no instance can hold them. When it lists an instance with a zero minimum, the login cannot read that instance: grant access and restart |
| Login loses access to the capture instance it reads, for example its gating role | Startup fails, or a running source stops. The connector does not switch to a second instance, because the first still holds the changes. Restore access and restart |
| First read of a table with a capture instance that the login cannot read and that holds changes the readable one does not | Startup fails. Grant the login access to the unreadable instance, wait until CDC cleanup has removed what only it holds (three to four days with the default retention), or drop it. Waiting and dropping both give up the changes only it holds. Then restart |
| Captured column altered so that it is read differently, for example `money` to `decimal`, or `varchar(50)` to `varchar(max)` | A running source stops before it publishes a change read with the old type. A restart reads the column with its new type and resumes from the checkpoint. See [Limitations](#limitations) for changes captured before the alter. The check costs one metadata query in each poll that reads changes |
| Captured column altered to an unsupported type | A running source stops, and the restart fails, both with the unsupported type error. See [Recovering from a stop](#recovering-from-a-stop) |
| Captured column altered so that it is read the same way, for example `int` to `bigint`, a new precision, or `varchar` to `int` | A running source keeps reading. The JSON value follows the new type, so `varchar` to `int` turns a string into a number |
| Capture instance dropped and its name given to another table | As for a dropped instance: restart first and follow the startup error. No change of the other table is sent. If the table has no other instance, create one under a new name, reset the saved state and restart. If the other table is the configured table itself, re-created, the row "Table dropped and re-created under its name" applies |
| Capture instance re-created under the same name | A running source stops with the cleanup error, which says to restart first. Startup switches to another capture instance of the table if one still holds the changes. Otherwise it fails with an error that says what to do next. See [Recovering from a stop](#recovering-from-a-stop) |
| Database restored or re-created (new `recovery_fork_guid`, or checkpoint above the newest LSN) | Startup fails, or a running source stops. A `connection_string` that reaches another database, or an older copy of this one, gives the same error. Check the target before any reset. See [Recovering from a stop](#recovering-from-a-stop) |
| Database renamed | Startup fails with the same error. The saved state names the old database, so keeping the new name needs a state reset. Renaming the database back keeps the checkpoint |
| Table renamed | A running source keeps reading. The next startup fails until `tables` names the new name. The saved state moves to the new name, because the table keeps its `object_id`, and the source resumes from the checkpoint. From then on, `table` uses the new name. The message id does not change, so a change sent again after the rename keeps its id |
| A new table took the name of a renamed table that is still captured | Startup fails, because the renamed table can hold changes the connector has not sent. Add the renamed table's new name to `tables` to read them. To give them up, reset the saved state. Every configured table then starts over |
| A new table took the name of a table that CDC still lists but whose name the login cannot read, as after `ALTER SCHEMA ... TRANSFER`, which drops the grants made on the table itself | Startup fails with an error that names the table's `object_id` and capture instance. Restore access and restart. The error then names the table, and the row above applies. A dropped table reads the same until the capture job has processed the drop |
| Table dropped and re-created under its name, or CDC disabled on a renamed table whose name a new table took | Startup fails. Any change that table made after the last checkpoint is lost with its capture instance, and the source does not start past that. Reset the saved state and restart, after enabling CDC on the new table if it has no capture instance. Every configured table then starts over, which with `start_position = "latest"` skips their unread changes |
| Two configured tables swap names | A running source keeps reading both under their old names. At the next startup each table takes the saved state of its `object_id`, so both resume from the checkpoint under their new names. Message ids do not change |
| CDC disabled on the database | Startup fails, or a running source stops. Disabling CDC drops every capture instance and the `cdc` schema with its grants, so recovery needs CDC enabled again on the database and each table, and `SELECT` on schema `cdc` granted again. If CDC is enabled again before a running source notices, the source stops with the capture instance or cleanup error instead, or logs `server error 229` on every poll while the grant is missing |
| Connection lost, query timeout | Logged. The next poll reconnects after `poll_interval`. If timeouts keep repeating, raise `query_timeout` or lower `batch_size` |
| Deadlock, permission error, other server error | Logged. The next poll retries |
| A value cannot be converted or decoded, for example an unpaired UTF-16 surrogate in an `nvarchar` | Logged with the table and a start LSN: the change's own, or for a value that cannot be decoded, the LSN the read resumes at. Progress waits at that change, and the status stays `Running` |

### Recovering from a stop

A stop for a column altered to another supported type only needs a restart. The saved state stays valid.

A column altered to an unsupported type usually cannot be put back. SQL Server refuses to alter a `sql_variant` column
to another type, and a column dropped from the table keeps its type in the change table. Create a capture instance
without that column, drop the old one, reset the saved state and restart. Changes not yet delivered are lost.

After a table was dropped and re-created under its name, a start can first fail with an error that names the dropped
table's `object_id`, because CDC still lists its capture instance. SQL Server removes it only when the capture job reaches the drop in the log. This query
returns no row once it has, with the `object_id` from the error:

```sql
SELECT capture_instance FROM cdc.change_tables WHERE source_object_id = <object_id>;
```

From then on the start fails with the error that asks for a reset of the saved state, as the dropped table's
changes after the checkpoint are gone.

When a running source stops because changes were cleaned up, restart it with its saved state first. A running source
checks only the capture instance it reads. If cleanup ran on that instance alone, for example a manual
`sys.sp_cdc_cleanup_change_table`, another instance of the table can still hold every change after the checkpoint.
Startup then switches to it and nothing is lost. A reset would give those changes up with `start_position = "latest"`.
If startup fails instead, its error says what to do next. When it names a capture instance that the login cannot read,
for example one with another gating role, that instance may still hold the changes: grant the login access and
restart. When it says to reset, no other instance can close the gap.

A cleanup counts as a gap as soon as its low-water mark lies past the saved checkpoint, also when no change of the
table lay in between: the range it deleted can no longer be read, so the connector cannot tell. SQL Server's own
`cdc.fn_cdc_get_all_changes_<capture_instance>` rejects that range too, with error 313. The one exception is a mark at
the LSN right after the checkpoint (`sys.fn_cdc_increment_lsn`) when the source was caught up, which the `Saved
checkpoint` line shows as `command_id 2147483647 seqval 0xFFFFFFFFFFFFFFFFFFFF`. Nothing lies in between then. For a
manual `sys.sp_cdc_cleanup_change_table`, pass the `start_lsn` of the `Saved checkpoint` log line as
`@low_water_mark`, or the `start_lsn` of an earlier entry in `cdc.lsn_time_mapping`. SQL Server accepts no other LSN
as the mark. Steps 3 and 4 under [Capture Instance Rotation](#capture-instance-rotation) say how to get that line.
When several connectors read the table, the mark is the lowest `start_lsn` among their lines. A reader with saved
state and no line, for example after a failed start, has no safe mark yet either. If a line shows `none` or `not saved
yet`, there is no safe mark yet. In both cases enable that connector if it is disabled, or fix what made its start
fail, then start it, let it save a checkpoint and stop it again.

When the error says the database no longer matches the checkpoint, first check where `connection_string` points. A
wrong server or database name, or an older copy of the database, gives the same error as a restore. The saved
checkpoint is then still valid for the original database: point the connection back at it and restart. A reset would
give up the unread changes there with `start_position = "latest"`. Reset only when the database was restored,
re-created, renamed or rolled back, or when reading another database is intended. A renamed database keeps its
checkpoint if it is renamed back.

A gap that startup says to reset for, or a restored database, cannot be repaired in place. Reset the connector's saved
state and restart. With the file state backend, that means deleting `source_<key>.state` in the runtime state
directory. With `start_position = "earliest"`, the connector then reads all retained history again, so consumers see
changes they already have. After a restore that starts a new recovery fork (`RESTORE ... WITH RECOVERY`), those
changes carry new message ids, so consumers cannot drop them by id. The same holds after a reset that keeps a renamed
database or reads a copy under another name, because the message id includes the database name. A rollback that keeps
the fork, such as a storage or VM snapshot, is the opposite case: new changes can reuse ids that were already sent, so
do not deduplicate by message id across it.

### A change that cannot be converted

The connector reads it again at the first poll that comes 60 seconds or more after the last attempt, and logs it at
`error` each time. With a `poll_interval` above a minute, that is once per poll. The log line gives the age of the
change when SQL Server has a commit time for it, but never for a value that could not be decoded. Change-table rows
never change, so faster retries would not help. The status stays `Running`, so alert on that log line. The whole batch
that holds the bad change waits, not only that change. A change whose JSON is larger than Iggy's 64 MB message limit
is handled the same way, except that the changes ahead of it are still sent. That check covers the JSON the connector
produces, before any transforms. A transform that makes a payload larger is not covered. The deadline to fix it counts
from the saved checkpoint, the point where reading resumes, and not from the bad change. CDC cleanup (after three days
by default, set with `sys.sp_cdc_change_job @retention`) moves the minimum of a capture instance to a captured commit,
which can belong to any captured table. Once the minimum of an instance is past what its own table needs next, the
source stops with a gap, also when no unread change of its tables was deleted yet. The log line gives the lowest of
those points, which is the earliest a stop can come, and its age, as `The source stops with a gap once CDC retention
passes start_lsn ..., where reading resumes (committed ...s ago)`. For a value that could not be decoded it gives the
LSN without the age. The age is that of the checkpoint itself. The stop needs a captured commit after the checkpoint
to age past retention, so it can come later than that age suggests, never earlier. Fix the data or the connector
before retention reaches that point.

---

## Capture Instance Rotation

A schema change needs a new capture instance. SQL Server allows two per table. To switch without loss:

1. Create `_v2` with `sys.sp_cdc_enable_table @capture_instance = N'dbo_users_v2'`. The call waits for every open
   transaction that wrote to the table, so `_v2` holds every change made after it was created. This was tested on
   SQL Server 2022. While the call waits, it blocks new readers and writers of the table, and by default it waits
   without limit. Run `SET LOCK_TIMEOUT 5000` first, which applies to the session, and retry: a call that times
   out creates no capture instance and can be run again.
2. Commit at least one captured change in the database, and let every connector that reads the table read it. With
   a backlog this takes as long as the backlog does.
3. Stop every connector that reads the table. More than one can: several sources in this runtime, and sources in other
   runtimes that read the same database. Each keeps its own checkpoint, so one can be past `_v2`'s start while another
   still needs changes that only `_v1` holds. List the readers from the source configuration of each runtime: every
   MSSQL source on this database whose `tables` include the table, enabled or not. A running connector stops in the
   `Error` state when its instance is dropped. On a stop each source that had started logs `Closed MSSQL source
   connector with ID <id> on database <database> for tables [...] ... Saved checkpoint: start_lsn 0x...`. That
   checkpoint is the saved one, or the one before it if the stop cut off the last acknowledgment. Find that line for
   each reader in the latest stop of its runtime. The ID is counted per runtime and changes with each start, so match
   a line to its source through the runtime's own `Closed source connector with ID: <id> for plugin: <key>` line of
   that stop. A reader with saved state and no such line counts as a `wait`: it is disabled, or its last start failed.
   Enable it, or fix what made its start fail, then start it, let it save a checkpoint and stop it. A reader that has
   never run has no saved state and needs nothing from `_v1`. If a runtime was killed and wrote no such line, start
   it, stop it, and use the lines of that stop.
4. Run this query once for each of those lines, as the login of that line's connector and with its `start_lsn`
   in place of `<start_lsn>`:

   ```sql
   SELECT CASE WHEN v2.min_lsn <> 0x00000000000000000000 AND <start_lsn> >= v2.min_lsn
               THEN 'drop' ELSE 'wait' END
   FROM (SELECT COALESCE(sys.fn_cdc_get_min_lsn(capture_instance), start_lsn) AS min_lsn
         FROM cdc.change_tables WHERE capture_instance = N'dbo_users_v2') AS v2;
   ```

   On `wait`, `_v1` still holds changes that `_v2` does not for that connector. Start it, let it catch up, and repeat
   from step 3. If the answer is still `wait` once the connector has caught up, one of two things is wrong. The
   capture job is stopped or has not reached `_v2` yet, so check SQL Server Agent and the job. Or the login cannot
   read `_v2`, so give it `SELECT` on every captured column and membership in `_v2`'s gating role. No row means `_v2`
   does not exist. A checkpoint of `none` or `not saved yet` also means wait.
5. When the answer is `drop` for every one of those connectors, drop `_v1` with `sys.sp_cdc_disable_table`. One
   `wait` is enough to keep it.
6. Start the connectors. Each switches to `_v2` at startup and logs `switches <table> from capture instance ...`.

Dropping `_v1` before the query answers `drop` for every reader destroys the changes between that reader's checkpoint
and the start of `_v2`, and its startup then fails. An acknowledged batch is not enough: with a backlog it can hold
changes from before `_v2`. The connector switches instances only at startup, and only once the instance it reads no
longer holds every needed change: it was dropped, or CDC cleanup moved its minimum past the checkpoint. It does not
switch when the login only lost access to `_v1`, and startup fails instead. A restart while both instances exist keeps
reading `_v1`. Event shapes can change at the switch, because `_v2` can capture other columns. A connector first
started while both instances exist reads the oldest instance that holds its start position, normally `_v1`, until that
instance is dropped and the connector restarts. If the login cannot read `_v1`, for example because `_v2` has another
gating role, that first start fails while `_v1` holds changes that `_v2` does not. It does not fail when `_v2` holds
every change after the checkpoint, as described under [Configuration Options](#configuration-options-plugin_config).

---

## Limitations

- Columns outside `@captured_column_list`, and columns added after the capture instance was created, are not
  captured. A captured column dropped from the table reads as NULL from then on. A dropped `(max)` column is still
  listed in `unavailable_columns` of an update.
- After a captured column is altered, the changes captured before the alter and not yet read are read as the new
  type. For a column widened to `(max)`, an update from before the alter that left the column unchanged lists it in
  `unavailable_columns`, although its before image holds the value. For a column narrowed from `(max)`, such an
  update shows the column as NULL in `before` and does not list it.
- A table added to `tables` later starts at the current checkpoint. Its older retained history is skipped.
- SQL Server captures a `char`, `varchar` or `text` column wrongly when the column's collation uses another code
  page than the database's. Every character outside the database's code page is stored in the change table as `?`,
  for example Japanese text in a `Japanese_CI_AS` column of a database with a Latin collation. The source table is
  intact, but the connector reads the change table, so it sends the `?` and logs nothing. This was seen on SQL
  Server 2022. Use `nchar` and `nvarchar` columns, or a database collation with the same code page.
- SQL Server stores the commit time as local time without an offset. On SQL Server 2022 and later the connector
  attaches the offset of that local time. The hour that repeats when clocks go back is ambiguous: a change committed
  in the repeated hour after the switch gets the offset from before the switch, so its `commit_time` is early by the
  DST difference. The `mssql.commit_time` header has the same error. Run the server in UTC to avoid this. Messages
  arrive in commit order, so do not order changes by `commit_time`.
- On SQL Server 2019 and older, `commit_time` uses today's UTC offset for every change, so it is off by the DST
  difference for a change committed on the other side of a DST switch. Run such servers in UTC to avoid this.
- One database per connector. Use one connector per database.
- A schema or table name that contains a dot cannot be configured, because `tables` splits `schema.table` on the dot.
- A poll can hold `batch_size` full rows in memory, plus the rows that finish its last position, also when
  `max_batch_bytes` then sends fewer of them. The read is sized from the last acknowledged batch, so this happens
  before any batch with changes is acknowledged, and when rows are much wider than those of that batch. Lower
  `batch_size` for tables with wide `(max)` columns.
- No initial snapshot of existing rows. Only changes captured by CDC are streamed.
- Azure SQL Database redirects are not supported.
- A change table that still holds rows from before SQL Server 2012 has no `__$command_id` for them. The connector
  logs such a row as stuck and waits at it instead of guessing its order. The status stays `Running`.
