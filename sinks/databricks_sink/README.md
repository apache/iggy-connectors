# Databricks Sink Connector

The Databricks sink writes Iggy messages as JSON rows into a Unity Catalog managed Delta table through [Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-overview). Each batch goes out as one or more `InsertRecords` calls, each of which returns once its rows are durable. No SQL warehouse runs for the ingestion.

## Configuration

```toml
type = "sink"
key = "databricks"
enabled = true
version = 0
name = "Databricks sink"
path = "target/release/libiggy_connector_databricks_sink"

[[streams]]
stream = "example_stream"
topics = ["example_topic"]
schema = "json"
consumer_group = "databricks_sink_connector"

[delivery]
guarantee = "at_least_once"

[plugin_config]
workspace_url = "https://dbc-1234abcd-5678.cloud.databricks.com"
zerobus_endpoint = "https://1234567890123456.zerobus.us-east-2.cloud.databricks.com"
table = "main.iggy.events"
client_id = "00000000-0000-0000-0000-000000000000"
```

Both URLs must start with `https://`. Set the secret through `IGGY_CONNECTORS_SINK_DATABRICKS_PLUGIN_CONFIG_CLIENT_SECRET` rather than in the file. `DATABRICKS` is the connector `key` in upper case, and only the local configuration provider reads the variable.

The table must exist before the sink starts. The service principal needs the Workspace access entitlement, `USE CATALOG`, `USE SCHEMA`, and `MODIFY` and `SELECT` on the table. With `include_metadata = true` (the default) the table also needs the `iggy_*` columns, with exactly these lower-case names. The sink checks for them at startup. If Unity Catalog refuses to show the table, the sink logs a warning and starts without the check.

Without the `[delivery]` table the runtime delivers at most once and never hands a batch over again. The sink then skips a message that cannot become a row, writes the others and reports the batch as failed. It also goes on after a failed request, so other requests of the same batch can still succeed, and replaying the whole batch writes their rows a second time.

With `guarantee = "at_least_once"`, as above, the runtime hands a failed batch over again. The guarantee ends when Zerobus confirms the rows. If Zerobus cannot write confirmed rows to the table, it deletes them after 28 days. Zerobus itself writes at least once, so a retried call can write duplicate rows. Deduplicate downstream on `iggy_stream`, `iggy_topic`, `iggy_partition_id` and `iggy_offset`. The docs have the query.

At least once, a message that cannot become a row stops the delivery of its topic, for all partitions that this sink instance reads, after the rows in front of it are written. The other topics keep delivering. To get past the message, store its offset for the sink's consumer group, then restart the sink.

The [Databricks sink docs](https://iggy.apache.org/docs/connectors/sinks/databricks/) cover every option, the table layout, the limits of managed tables, deduplication and the failure handling.
