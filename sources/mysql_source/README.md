# MySQL Source Connector

The MySQL source connector fetches data from MySQL databases and streams it to Iggy topics. It supports incremental table polling with flexible payload extraction.

> **Note:** Only polling mode is available. Binlog CDC support is planned for a future release.

## Features

- **Table Polling**: Incrementally fetch data from MySQL tables using a tracking column
- **Flexible Payload Extraction**: Extract BLOB, TEXT, or JSON columns directly as payload
- **Custom Queries**: Use custom SQL queries with parameter substitution
- **Delete After Read**: Automatically delete rows after processing
- **Mark as Processed**: Mark rows as processed using a boolean column
- **Multiple Tables**: Monitor multiple tables, polled one after another each cycle
- **Batch Processing**: Fetch data in configurable batch sizes
- **Offset Tracking**: Resume incremental polling from the last processed tracking value (see [Delivery semantics](#delivery-semantics))

## Configuration

```toml
[plugin_config]
connection_string = "mysql://user:pass@localhost:3306/database"
tables = ["users", "orders"]
poll_interval = "1s"
batch_size = 1000
tracking_column = "id"
initial_offset = "0"
max_connections = 10
snake_case_columns = false
include_metadata = true

# Payload extraction (optional)
payload_column = "payload"
payload_format = "bytea"

# Delete/mark processed (optional)
delete_after_read = false
processed_column = "is_processed"
primary_key_column = "id"

# Custom query (optional)
custom_query = "SELECT * FROM $table WHERE id > $offset AND is_processed = FALSE ORDER BY id LIMIT $limit"
```

## Configuration Options

| Option | Type | Default | Description |
| ------ | ---- | ------- | ----------- |
| `connection_string` | string | required | MySQL connection string (`mysql://user:pass@host:3306/db`). A `timezone` parameter is ignored: sessions always use UTC, also for `NOW()` in a `custom_query` |
| `tables` | array | required | List of tables to monitor, each `table` or `database.table`. An empty name or part fails startup, and so does listing a table twice, also as `users` and `shop.users` when `shop` is the default database |
| `poll_interval` | string | `10s` | How often to poll (e.g., `1s`, `5m`). After a batch that fills `batch_size` on any table, the next poll starts at once, unless a cleanup is being retried |
| `batch_size` | u32 | `1000` | Max rows per poll; must be greater than 0, greater than 1 when `custom_query` filters on `$offset`, and at most 65535 when `delete_after_read` or `processed_column` is set (see [Ordering is checked on the rows](#ordering-is-checked-on-the-rows)) |
| `tracking_column` | string | required | Column for incremental polling; must be unique and monotonically increasing. The built-in query refuses to start without a single-column `PRIMARY KEY` or `UNIQUE` index on it (see [Tracking Column Requirements](#tracking-column-requirements)) |
| `initial_offset` | string | none | Starting value for tracking column when a table has no saved offset. The built-in query reads only rows above it. A `custom_query` compares `$offset` the way its SQL does, so `>= $offset` also reads the row at this value. Required with a `custom_query` that uses `$offset` while any table has no saved offset. An integer from an environment variable is read as its decimal string, so set a value with leading zeros or a decimal point in the config file |
| `max_connections` | u32 | `10` | Max database connections |
| `snake_case_columns` | bool | `false` | Convert column names to snake_case (see [Column names must stay distinct](#column-names-must-stay-distinct)) |
| `include_metadata` | bool | `true` | Wrap results with metadata envelope |
| `payload_column` | string | none | Column to extract directly as payload |
| `payload_format` | string | none | Format of payload_column: `bytea`, `text`, or `json_direct`. Required when `payload_column` is set |
| `delete_after_read` | bool | `false` | Delete rows after reading |
| `processed_column` | string | none | Boolean column to mark as processed; must exist on every table. A row where it is `NULL` is never read, so declare it `NOT NULL DEFAULT FALSE` |
| `primary_key_column` | string | tracking_column | Key for delete/mark operations; must back a single-column `PRIMARY KEY` or `UNIQUE` index (see [Delete After Read / Mark as Processed](#delete-after-read--mark-as-processed)) |
| `custom_query` | string | none | Custom SQL with parameter substitution; must be a read with an `ORDER BY`, and must either filter on `$offset` or consume its rows (see [What the query has to be](#what-the-query-has-to-be)) |
| `verbose_logging` | bool | `false` | Log at info level instead of debug |
| `max_retries` | u32 | `3` | Total attempts for transient errors, including the first. `0` still makes one attempt |
| `retry_delay` | string | `1s` | Base delay between retries (e.g., `500ms`, `2s`) |

## Tracking Column Requirements

Polling is **insert-only**. Each poll runs roughly `SELECT ... WHERE tracking_column > last_offset ORDER BY tracking_column ASC LIMIT batch_size` and stores the largest tracking value it saw as the next offset. The **`tracking_column` must be unique and monotonically increasing under the order MySQL sorts that column in**, and must meet the [commit-order visibility requirements](#commit-order-visibility-requirements). An auto-increment primary key is the canonical choice.

Which order that is depends on the type. Numeric columns sort by value; string columns sort by their collation, which is a different contract and an easy one to fail. See [Text columns sort by collation, not by value](#text-columns-sort-by-collation-not-by-value).

`tracking_column` is required. It is the single field that decides whether polling loses rows, and the connector cannot check the choice for you: on the built-in query it reads the column's type, nullability and unique index but not the schema's intent, and a `custom_query` is substituted as text and never parsed, so nothing can confirm that the column you named is the one the query orders by.

There is no default, because a wrong guess fails silently. A `CHAR(36)` column named `id` holding a UUIDv4 passes every startup check the connector can run and still drops most of the table, since v4 UUIDs are unordered and every row sorting below the stored cursor is never selected again.

The requirement is not cosmetic: when a batch ends inside a run of rows that share a tracking value, the next poll's `>` filter skips the rest of that run permanently. Two such rows at a batch boundary are enough. The same skip applies to `processed_column` and `delete_after_read`, because the tracking filter runs before those.

The built-in query therefore requires a single-column `PRIMARY KEY` or `UNIQUE` index on the tracking column. Without one, startup fails, and a table created later is disabled until restart before anything is read from it. A unique `primary_key_column` does not lift this, because the cursor alone decides which rows the next poll reads.

A composite index does not count, so a view, a partitioned table whose unique keys must include the partition column, or an `AUTO_INCREMENT` column inside a composite primary key needs a `custom_query`. Under a `custom_query` the connector only logs a warning, since the query may filter on more than the cursor.

For this reason a mutable, low-resolution column such as `updated_at` is **not** a safe tracking column: many rows commonly share the same second, and rows updated in place are never re-read. Capturing updates to existing rows is out of scope for polling.

Every row the connector publishes has to carry a usable value for that column, because the value is the cursor. Two ways that fails, both checked on every poll and against the rows themselves, so a `custom_query` is held to them just as the built-in query is:

- **The result set does not contain the column.** A query that never projects it, or projects it under another name — `SELECT id AS row_id` returns `row_id`, not `id` — leaves no row able to move the cursor, so the same result set would be published on every poll forever. The batch is rejected before anything is published and the table is **disabled until the connector restarts**: the query cannot start returning the column on its own. The error lists the columns the query did return.
- **A row's value is NULL or a zero date.** The batch is rejected the same way, but the table **stays enabled**, since an `UPDATE` can repair the row and the next poll will then pick it up. Until that happens the table publishes nothing and the error repeats every poll — it is a stall, not a transient. A boolean or JSON value from an aliased expression in a `custom_query` is a type of the query, not of the row, so it **disables the table until restart**, like the startup type gate below.

Neither of the two loses anything: nothing is published, no row is marked or deleted, and the stored offset does not move. A query that returns the column twice is refused too, see [Column names must stay distinct](#column-names-must-stay-distinct).

The name is matched the way MySQL matches identifiers, case-insensitively, so `tracking_column = "ID"` and a column declared `id` are the same column. An alias still is not. `primary_key_column` and `payload_column` are matched the same way.

At startup the connector also reads the column from `information_schema` and refuses to start on a type that cannot carry a cursor, whether or not a `custom_query` is set — a projection cannot change a column's type. Rejected types and why:

- `JSON` has no ordered scalar form, so no row would ever produce a cursor.
- `TINYINT` holds at most 256 distinct values, which cannot be unique per row, and at display width 1 MySQL spells the type `BOOLEAN`, whose `0` and `1` are published as `true`/`false`, which have no ordered scalar form. The whole family is refused rather than the `tinyint(1)` spelling alone, because MySQL 8.0.19 and later drop the display width for unsigned columns while MariaDB keeps it, so the declared type cannot be trusted to reveal which case it is.
- `BINARY`, `VARBINARY` and the `BLOB` family are carried as base64 text, which does not order the way the underlying bytes do. The cursor would be compared in one order while `ORDER BY` used another, and the base64 literal would be compared against raw bytes. `BINARY(16)` UUID keys are the common case here; track an auto-increment key or a `CHAR(36)` column instead.
- `ENUM` and `SET` are sorted by MySQL on declaration index, not on the label the connector sees, so the two disagree whenever the members are not declared in alphabetical order. A bounded set of labels cannot be unique per row either.
- `TIME` is either a time of day, which repeats every day, or a duration, which has no relation to insertion order, so neither is unique and monotonically increasing. Track a `DATETIME`, `TIMESTAMP` or auto-increment column instead.

A table that does not exist yet at startup gets the same checks on the first poll after it is created, before anything is read from it. A rejected type then disables that table until the connector restarts instead of stopping the connector.

A computed or aliased `custom_query` column has no `information_schema` row, so its type is checked from the result set before the cursor moves, and a rejected type disables the table the same way. That check cannot recognise `SET`, which the result set reports as `CHAR`.

A nullable column is refused only when the connector builds its own query. With a `custom_query` it is a warning instead, because a query moves nullability in both directions: a `LEFT JOIN` introduces NULLs into a `NOT NULL` column, `WHERE ts IS NOT NULL` removes them from a nullable one. The per-poll check above catches an actual NULL.

### Commit-order visibility requirements

An `AUTO_INCREMENT` id is assigned at insert, not at commit, so with concurrent writers an id can commit after a higher id has already advanced the cursor. That row is skipped silently:

```text
T1: INSERT -> id 10, not committed
T2: INSERT -> id 11, COMMIT
poll       -> sees 11, cursor = 11
T1: COMMIT -> id 10 is never read
```

`CURRENT_TIMESTAMP` columns have the same gap. Polling is lossless only when tracking values become visible in the order they are assigned, such as with a single writer or writers that serialize insert and commit. Otherwise use binlog-based CDC.

### Text columns sort by collation, not by value

A `CHAR`, `VARCHAR` or `TEXT` tracking column is ordered by its collation, and collation order is not numeric order. `'17'` sorts **below** `'9'`, so a column holding unpadded digit strings breaks the moment its values differ in length:

```text
values '1'..'16', batch_size = 4 -> the cursor walks '12', '16', '5', '9' and drains the table
insert '17' and '18'             -> both sort below '9', so WHERE col > '9' never returns them
```

Nothing reports it. Every batch was correctly ordered, and every poll after the drain is simply empty, so the connector stays healthy and idle forever. Dev, CI and early production all pass, because `'1'`..`'9'` order the same both ways; the break arrives with row 10.

Safe under collation: zero-padded numbers (`'000017'`) and any other value that strictly increases in commit order. Unsafe: unpadded numbers, any scheme whose width varies, and ULIDs or KSUIDs from an ordinary generator, which order IDs from the same millisecond or second by their random part, so a later row can sort below the cursor.

The collation decides uniqueness too. The default `utf8mb4_0900_ai_ci` is case- and accent-insensitive, so `'ORD-1a'` and `'ORD-1A'` compare **equal** and `> 'ORD-1a'` silently drops the other one. Declare text tracking columns with a `_bin` (or `_as_cs`) collation when the keys carry letters. A `_bin` column is still text: it is published and compared as text, not refused as binary.

The connector cannot tell a safe column from an unsafe one without reading the data, so it warns at startup for every `CHAR`, `VARCHAR` or `TEXT` tracking column, naming the table, the column and its type. `DATE`, `DATETIME` and `TIMESTAMP` columns are compared as text too but are not warned about: their rendering is fixed-width, so their text order is their chronological order whatever the collation is. `TIME` is not, and is refused (see above).

The warning is only raised for a column the connector can find in `information_schema`. A `custom_query` projecting a computed or aliased tracking column has no such row, so its comparison order is settled at poll time, from the prepared query or the first result set, and no startup warning is possible. Such a column cannot be combined with `delete_after_read` or `processed_column` (see [Delete After Read / Mark as Processed](#delete-after-read--mark-as-processed)).

## Output Modes

### JSON Mode (Default)

When `payload_column` is not set, each row is wrapped in a `DatabaseRecord` JSON structure:

```json
{
  "table_name": "users",
  "operation_type": "SELECT",
  "timestamp": "2024-01-15T10:30:00Z",
  "data": {
    "id": 123,
    "name": "John Doe",
    "email": "john@example.com"
  },
  "old_data": null
}
```

The stream config should use `schema = "json"`.

When `include_metadata = false`, the envelope is omitted and the row columns are serialized directly:

```json
{
  "id": 123,
  "name": "John Doe",
  "email": "john@example.com"
}
```

### Column names must stay distinct

Each column becomes a key of the JSON object, and `tracking_column`, `primary_key_column` and `payload_column` are read by name. A name that appears twice would drop a value or read the wrong column. That happens when:

- a join returns a bound column twice, such as the two `id` columns of `SELECT o.*, c.id`. These names are matched case-insensitively, like the options.
- `snake_case_columns` maps two columns to one key (`userId` and `user_id`).
- a query projects a name twice (`SELECT *, name`).

The batch is rejected before anything is published, and the table is **disabled until the connector restarts**, with an error naming the columns. Rename all but one with an alias, for example `c.id AS customer_id`. JSON keys are case-sensitive, so `Name` and `name` are two keys and both are published. With `payload_column` no column names are published, so only the first case applies.

### Payload Column Extraction

When `payload_column` is set, the connector extracts that column directly as the Iggy message payload. The built-in query then selects only the payload, `tracking_column` and `primary_key_column`, so other wide columns are not fetched. A table that lacks one of them is refused at startup, or when it is created. A `custom_query` selects what it projects, so list only the columns it needs. The `payload_format` option determines how the column is read:

| Format | Column Type | Schema | Description |
| ------ | ----------- | ------ | ----------- |
| `bytea` / `raw` | `BLOB`, `BINARY`, `VARBINARY` | `raw` | Raw bytes passthrough |
| `text` | `TEXT`, `VARCHAR` | `text` | UTF-8 text |
| `json_direct` / `jsonb` | `JSON` | `json` | JSON object serialized to bytes |

A `NULL` payload is published as an empty message under `bytea` and `text`, and as `null` under `json_direct`.

A row whose message exceeds Iggy's limit of 64,000,000 bytes stops its table, which retries each poll until the row is fixed. The other tables keep running.

The column must be present in every polled result set. If it is missing (a typo, a dropped column, or a `custom_query` that does not project it), the connector fails that table each cycle and logs the table and column instead of falling back to whole-row JSON, which would publish bytes contradicting the configured schema. The rows stay in MySQL and are picked up once the config is corrected.

## Payload Format Examples

### BLOB (Raw Bytes)

Extract raw bytes from a BLOB column:

```sql
CREATE TABLE message_queue (
    id INT AUTO_INCREMENT PRIMARY KEY,
    payload BLOB NOT NULL
);
```

```toml
[[streams]]
stream = "messages"
topic = "queue"
schema = "raw"
batch_length = 100

[plugin_config]
tables = ["message_queue"]
tracking_column = "id"
payload_column = "payload"
payload_format = "bytea"
```

### TEXT

Extract text from a TEXT column:

```sql
CREATE TABLE logs (
    id INT AUTO_INCREMENT PRIMARY KEY,
    message TEXT NOT NULL
);
```

```toml
[[streams]]
stream = "logs"
topic = "app_logs"
schema = "text"
batch_length = 100

[plugin_config]
tables = ["logs"]
tracking_column = "id"
payload_column = "message"
payload_format = "text"
```

### JSON (Direct)

Extract a JSON column directly as JSON payload (without `DatabaseRecord` wrapper):

```sql
CREATE TABLE events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    data JSON NOT NULL
);
```

```toml
[[streams]]
stream = "events"
topic = "user_events"
schema = "json"
batch_length = 100

[plugin_config]
tables = ["events"]
tracking_column = "id"
payload_column = "data"
payload_format = "json_direct"
```

## Custom Query Parameters

When using `custom_query`, these placeholders are available:

| Placeholder | Replaced With |
| ----------- | ------------- |
| `$table` | Current table name (required when more than one table is configured) |
| `$offset` | Last processed offset (or `initial_offset`, which is then required for a table with no saved offset) |
| `$limit` | `batch_size` value |
| `$now` | Current UTC timestamp (RFC3339) |
| `$now_unix` | Current Unix timestamp (seconds) |

The query runs once per entry in `tables`, so with more than one table configured it must contain `$table`. A static query would otherwise execute unchanged for every table and publish the same rows repeatedly, each copy carrying a different table's metadata, message ID, and tracking offset. The connector rejects that combination at startup.

A query that hardcodes its table still needs that table listed in `tables`. The list is what the connector polls — an empty list fails startup — and the name is also the offset key, the input to the deterministic message ID, and the `table_name` metadata field.

The query must also project `tracking_column` under exactly that name, with a non-null scalar value in every row. See [Tracking Column Requirements](#tracking-column-requirements) for what happens when it does not.

### What the query has to be

Three things are checked at startup, before the connector opens. Each refuses startup with `InvalidConfigValue`: the query is substituted as text and re-executed once per configured table on every poll for the life of the process, so a wrong shape does not fail, it repeats.

- **It has to be a read.** The first token, past any leading `--`, `#` or `/* */` comment, must be `SELECT`, `WITH`, `TABLE`, or the `(` of a parenthesized query. A `DELETE` or `UPDATE` typed into this field would re-run on every poll forever. Writes that pass this check, such as `WITH ... DELETE` or a `SELECT` calling a function that writes, are refused by MySQL because polls run read-only. The error is logged on every poll and no row changes. `SELECT ... FOR UPDATE` is refused too.
- **It needs an `ORDER BY`.** The next offset and the cleanup bound are both the tracking value of the last row returned, which is only the batch's maximum when the rows arrive ascending. Startup only checks that `ORDER BY` appears in the text. The order of the rows is checked on every batch.
- **Without `$offset`, it needs `delete_after_read`, or a `processed_column` the query filters on (`WHERE is_processed = FALSE`).** Otherwise the same rows are published again on every cycle. No offset is stored in this shape, and one saved earlier is dropped at startup, so switching to the built-in query or to `$offset` later starts from `initial_offset` instead of skipping rows the queue left behind. What makes the query terminate is the rows leaving its result set.

The `$offset` and no-`$offset` shapes are the two supported ones. A query that filters on `$offset` *and* consumes rows is fine as well.

Without `delete_after_read` or `processed_column`, a `>= $offset` filter returns the row at the saved offset again on every poll, and the connector skips it, since it was delivered. Rows sharing that value are skipped with it, so keep the tracking column unique.

`delete_after_read` deletes the rows, so a query cannot return them twice. `processed_column` only marks them: **the connector does not add `WHERE <processed_column> = FALSE` to a `custom_query`**, so the query has to carry that predicate itself. Startup only checks that the query text names the column, not that it filters on it.

### Ordering is checked on the rows

If the query uses `$offset`, it must return rows ordered ascending by the tracking column (`ORDER BY <tracking_column>`; MySQL sorts ascending by default, so `ASC` doesn't need to be spelled out). The connector takes the tracking value of the *last row returned* as the next `$offset`, which is only the maximum when the batch is ascending.

Startup only checks that an `ORDER BY` is there. The connector never parses your SQL, so it judges the
order on the rows instead. If a row's tracking value is lower than the previous row's, the poll for
that table is abandoned: nothing is published, no rows are marked or deleted, and the offset does not
move. The same query returns the same rows every cycle, so the table is **disabled until the
connector restarts**, and the error names the table, the tracking column and the two values. Other
tables keep running. A disabled table is skipped silently, so the set of disabled tables is logged
again every 60 polls for as long as any remain.

A batch that is ascending but reaches back behind its own cursor is logged and the cycle skipped,
and the table stays enabled, since that can come from the data and resolve on its own. This applies
only when the cursor limits the rows: the built-in query, or a `custom_query` that interpolates
`$offset`. From the third consecutive poll it is logged at error level. When the cause is the query,
such as an `$offset` filter on a column other than the tracking column, it repeats until the query
is fixed.

A one-row batch can only be judged against the cursor, so a descending `$offset` query at
`batch_size = 1` would walk the cursor to the table's maximum and skip every row in between. The
connector therefore refuses `batch_size = 1` with a `custom_query` that contains `$offset`. A query
that writes `LIMIT 1` itself has the same failure at any `batch_size` and is not detected, so
interpolate `$limit`. A query with no `LIMIT` is still read only up to `batch_size` rows, but MySQL
computes the whole result and the connection drains the rest, so `LIMIT $limit` stays the efficient
choice.

These all *look* ordered and are not:

```sql
-- ORDER BY inside a derived table; MySQL discards it when the outer query doesn't need it
SELECT * FROM (SELECT * FROM $table WHERE id > $offset ORDER BY id) t LIMIT $limit

-- ORDER BY confined to a CTE
WITH recent AS (SELECT * FROM $table ORDER BY id) SELECT * FROM recent LIMIT $limit

-- window ordering, which does not order the result set
SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM $table LIMIT $limit

-- ascending and explicit, but by the wrong column when tracking_column is `id`
SELECT * FROM $table WHERE id > $offset ORDER BY created_at ASC LIMIT $limit
```

The column you order by is your effective tracking column, so the same [Tracking Column Requirements](#tracking-column-requirements) apply: it must be unique and monotonically increasing, or rows sharing a value can be skipped across a batch boundary.

The tracking column's type decides the order. Numeric columns order by value (`9` before `10`),
string and temporal columns by collation (`"10"` before `"5"`). The type comes from
`information_schema` at startup. For a computed or aliased column, or a table created later, the
connector prepares the query before its first run to read the type, and failing that takes it from
the first result set. If that result set shows the `$offset` literal was written for the wrong type,
the batch is discarded and read again on the next poll with the corrected filter.

A collation-ordered column always gets a quoted literal, even when its values look numeric. MySQL
comparing a string column against a bare number converts both sides to a double, which filters
numerically while `ORDER BY` sorts by collation, and keeps the index from being used.

For a text column, a decrease is reported only when the connector can be sure of it:

- The collation is a `_bin`, `general_ci`, `general_cs`, `unicode_ci`, `unicode_520_ci`, `0900` or
  `uca1400` root collation. Locale collations reorder even ASCII (`utf8mb4_cs_0900_ai_ci` sorts `ch`
  after `h`), so under them, and for a computed or aliased text column, the order is not checked and
  a `custom_query` must get its `ORDER BY` right. The connector warns at startup about such a
  collation when it finds the column in `information_schema`.
- Both values are ASCII, and case-sensitive and case-insensitive comparison agree.
- The values first differ at a letter or a digit. Collations place punctuation differently
  (`utf8mb4_0900_ai_ci` sorts `_` before the digits), so `ORD-0002` then `ORD-0001` is reported,
  while `a_b` then `a1` is not.

Example, with `processed_column = "is_processed"`:

```sql
SELECT * FROM $table
WHERE is_processed = FALSE
  AND (scheduled_at IS NULL OR scheduled_at <= '$now')
ORDER BY id
LIMIT $limit
```

Do not combine `$offset` with a filter that a row can pass later, such as a schedule time. The
offset moves past the row and it is never read.

A `TIMESTAMP` cursor and primary-key binding are written as `YYYY-MM-DD HH:MM:SS.ffffff`, without the
`UTC` suffix the payload carries. MySQL reads that suffix with a warning in a `SELECT`, but under the
default `STRICT_TRANS_TABLES` it aborts the `DELETE` or `UPDATE` that
[delete_after_read / processed_column](#delete-after-read--mark-as-processed) issues. This matters
whenever `primary_key_column` is unset, since it then defaults to `tracking_column`.

## Delete After Read / Mark as Processed

### Delete After Read

Deletes rows from the source table once the runtime has delivered them to Iggy. At-least-once, see [Delivery semantics](#delivery-semantics) below.

```toml
[plugin_config]
delete_after_read = true
primary_key_column = "id"
```

### Mark as Processed

Updates a boolean column instead of deleting. At-least-once, see [Delivery semantics](#delivery-semantics) below.

```toml
[plugin_config]
processed_column = "is_processed"
primary_key_column = "id"
```

Your table needs the boolean column:

```sql
ALTER TABLE users ADD COLUMN is_processed BOOLEAN NOT NULL DEFAULT false;
```

Both options mark or delete with `WHERE primary_key_column IN (...)`, so that
column has to be unique on its own: a repeated value would also hit rows that
were never read. The connector checks for a single-column `PRIMARY KEY` or
`UNIQUE` index on it. A table that exists when the connector starts fails
`open()` without one. A table created later is checked the first time rows are
read from it, and is disabled until restart if the check fails, with nothing
published or deleted. A composite index does not count. A row whose key is `NULL`
stops its table until the row is fixed. `primary_key_column`
defaults to `tracking_column`, so set it explicitly when a `custom_query` tracks
a column that is not unique.

Both options are refused the same way when the cleanup would also delete or
change rows of a configured table, directly or through other tables:

- With `delete_after_read`, `ON DELETE CASCADE` and `ON DELETE SET NULL` are
  refused, also when a table references itself or a column set to `NULL` is
  passed on by `ON UPDATE CASCADE` or `ON UPDATE SET NULL`. Use
  `processed_column` instead.
- With `processed_column`, `ON UPDATE CASCADE` and `ON UPDATE SET NULL` are
  refused when the foreign key includes that column, or a column it changes in
  turn. A child row marked through its parent is never read.
- With `delete_after_read`, a `RESTRICT` or `NO ACTION` foreign key from another
  configured table, or from the table itself, is refused too. An unread child
  row would fail the delete, and the pending cleanup keeps that row from being
  read.
- MySQL hides foreign keys of tables the user cannot access, so grant access to
  the tables in between.
- The foreign keys are read again inside every mark or delete, before it
  commits. A foreign key added while the connector runs rolls the cleanup back,
  so it counts as a failed cleanup.

The checks are repeated at most once a minute while rows keep arriving, so a
unique index dropped while the connector runs is noticed within about a minute.
Until then, a mark or delete that hits more rows than the keys it was given is
rolled back and counts as a failed cleanup, so the connector stops after 3 in a
row.

To recover, remove the duplicates, restore the index and restart. The saved
cleanup then runs, so keep the row that was already delivered: an unread row left
under the same key is deleted or marked in its place.

Two cases are not caught before that check:

- A duplicate is hit while another row of the batch is already gone, so the
  counts still match.
- The table uses a non-transactional engine such as MyISAM, which ignores the
  rollback.

Mark/delete only touches rows up to the batch's highest tracking value, so a row
that reuses a delivered key (for example via `REPLACE INTO`) is never deleted or
marked before it is read.

With either option, a `custom_query` must select `primary_key_column` and
`tracking_column` unchanged and directly from the configured table. Otherwise
the table is disabled until restart, with nothing published:

- A column of a joined table, an expression, an alias of another column, a
  `UNION` or a view is refused.
- A CTE or subquery can be refused too, because MySQL does not always report the
  table behind it. Filter with `WHERE id IN (SELECT ...)` instead.
- In a self-join, take both columns from the copy whose rows you read. The
  connector cannot tell the copies apart.
- `ORDER BY` the tracking column itself, not a cast of it. The connector cannot
  detect a cast there, and the cleanup could then hit an unread row.

When `processed_column` is set, the connector adds a `WHERE is_processed = FALSE` filter to **the query it builds itself**, so only unprocessed rows are fetched. It cannot do that for a `custom_query`, which it substitutes as text without parsing: there, marking rows is all it does, and the query has to exclude them itself.

`processed_column` must exist on every table, also with a `custom_query`. A missing
column fails startup, or disables a table created later until restart, before any
row is published.

### Delivery semantics

The connector stages each batch instead of committing it during the poll. The
new tracking offsets and the rows to mark or delete are held back until the
runtime has sent the batch to Iggy and saved the connector state. Only then
does the connector take over the offsets and run the `DELETE` or `UPDATE`.

- **The send or the state save fails (Nack).** Nothing is committed and no row is
  touched. The next poll reads the same rows again.
- **The mark/delete fails after delivery.** The offsets are not taken over and no
  new rows are read. Each poll retries the cleanup, and the connector stops after
  3 consecutive Acks that leave cleanup unfinished, however many statements
  failed in each. The pending cleanup is saved with the batch's offsets, so
  a restart runs it before reading anything new. It refuses to start if
  `delete_after_read`, `processed_column` or `primary_key_column` changed in the
  meantime, if `tables` no longer lists the table, or if the tracking column's
  type changed between number and text, also under a `custom_query`. The type is
  read again inside every retry, so a change while the connector runs rolls the
  cleanup back and counts as a failed cleanup. A change between an integer or
  `DECIMAL` and `FLOAT` or `DOUBLE` is not detected. Cleanup of a table that no longer
  exists is dropped with a warning. Its saved offset is kept, so if a table
  recreated under that name can reuse values at or below it, remove the state
  before starting. MySQL hides a table the
  user lost access to the same way, so a table that cannot be read refuses
  startup instead: grant access again, or remove the state.
- **The connector crashes after the send but before the state is saved.** The
  batch is read and sent again on restart.
- **`tracking_column` changes, or the saved state cannot be decoded.** The
  connector refuses to start. Restore it, or remove the state to re-read from
  `initial_offset`.
- **The server or database changes.** The state records `@@server_uuid` and the
  default database. On a mismatch the connector refuses to start, and a running
  one stops reading and cleaning up. A failover to a replica counts as a change.
  Remove the state to re-read from `initial_offset`.
- **A dump is restored into the same server and database.** The connector cannot
  detect this. Its saved offsets can skip restored rows, and its pending cleanup
  can delete or mark them. Stop it before the restore and remove its state, which
  holds both, before starting it again.

Delivery is therefore at-least-once for selected rows with every option,
including plain offset tracking. A row that a transform filters out is not
published, but it is still deleted or marked. A row that commits below the cursor is never
selected (see
[Commit-order visibility requirements](#commit-order-visibility-requirements)).
Replays carry the same message ids (see
[Message IDs and Idempotent Replay](#message-ids-and-idempotent-replay)), so
downstream can drop them.

Do not set `exactly_once = true` on this source. A retry reads the table again and can
return different rows, so Iggy can drop rows it never stored and the cleanup then
deletes or marks them. Use the message id for deduplication instead.

Only one mutation runs per row: with `delete_after_read = true` the row is
deleted, otherwise (`processed_column` set) it is marked processed.
`delete_after_read` wins if both are configured.

There is one narrow window to know about. If the connector crashes after the
cleanup ran but before the next poll saved the state without it, a restart runs
the same `DELETE`/`UPDATE` again. That is harmless unless a new row has reused
one of those key values in between, which an `AUTO_INCREMENT` key never does.

## Supported Column Types

The connector handles these MySQL types in JSON mode:

| MySQL Type | JSON Output |
| ---------- | ----------- |
| `BOOLEAN` (`TINYINT(1)`) | boolean for `0` and `1`, number for any other stored value |
| `TINYINT` | number (i8 → i64) |
| `SMALLINT` | number (i16 → i64) |
| `MEDIUMINT`, `INT` | number (i32 → i64) |
| `BIGINT` | number (i64) |
| `TINYINT UNSIGNED` | number (u8 → u64) |
| `SMALLINT UNSIGNED` | number (u16 → u64) |
| `MEDIUMINT UNSIGNED`, `INT UNSIGNED` | number (u32 → u64) |
| `BIGINT UNSIGNED` | number (u64) |
| `FLOAT` | number (f32 → f64) |
| `DOUBLE` | number (f64) |
| `DECIMAL` | string (exact value preserved) |
| `BIT` | number (u64) |
| `YEAR` | number (u16 → u64) |
| `DATE` | string (YYYY-MM-DD) |
| `TIME` | string ([-]H:MM:SS[.ffffff], a signed interval with hours up to 838) |
| `DATETIME` | string (YYYY-MM-DD HH:MM:SS[.ffffff]) |
| `TIMESTAMP` | string (YYYY-MM-DD HH:MM:SS[.ffffff] UTC) |
| `CHAR`, `VARCHAR`, `TINYTEXT`, `TEXT`, `MEDIUMTEXT`, `LONGTEXT` | string |
| `ENUM`, `SET` | string |
| `BINARY`, `VARBINARY`, `TINYBLOB`, `BLOB`, `MEDIUMBLOB`, `LONGBLOB` | base64 string |
| `JSON` | object |
| `NULL` | null |
| Zero date in `DATE`, `DATETIME` or `TIMESTAMP` | string of zeros in the format of its type (`0000-00-00`) |
| Unknown | string (text fallback), or base64 string (binary fallback). A non-null value that decodes as neither (e.g. `GEOMETRY`) fails the batch and stalls the table until the value is cleared or the column is left out of a `custom_query` |

> **TIMESTAMP suffix:** `TIMESTAMP` is the only type that reaches the payload with a zone suffix, because it is the only one that arrives as a zoned value rather than a naive one. The cursor and the primary-key binding are written without it (see [Tracking Column Requirements](#tracking-column-requirements)); the suffix is the payload's alone.
>
> **DECIMAL precision:** MySQL `DECIMAL` is an arbitrary-precision decimal type. The connector emits it as a JSON string verbatim (e.g. `"99999999999999999"`), preserving the exact value. Parse it as a decimal in the consumer if you need to do arithmetic; do not assume it arrives as a JSON number.

## Reliability Features

### Automatic Retries

The connector automatically retries transient database errors with linear backoff (`retry_delay * attempt_number`). Transient errors include:

| MySQL Error | Meaning |
| ----------- | ------- |
| `1213` | Deadlock, retry candidate |
| `1205` | Lock wait timeout |
| `1053` | Server shutdown in progress |
| `1152` | Connection aborted |
| `1080` | Forced connection close |
| `1158` | Network read error |
| `1159` | Network read interrupted |
| `1160` | Network write error |
| `1161` | Network write interrupted |
| `1040` | Too many connections |
| `1041` | Out of memory |

These are server-side error codes carried in the MySQL error packet. A dropped or lost connection (server gone away, connection reset) surfaces as an I/O error rather than one of these codes, and is retried as well.

Non-transient errors (syntax errors, constraint violations, missing tables) fail immediately without retry.

Configure with `max_retries` (default: `3`) and `retry_delay` (default: `1s`).

### Undecodable Rows

If a row cannot be decoded — invalid UTF-8 under `text`, non-JSON under `json_direct`, or a column value that doesn't fit its declared type — the connector does **not** skip it. That table's poll fails for the cycle, its offset does not advance, and the same rows are retried on the next poll. Other tables are unaffected and keep flowing.

This is deliberate. Skipping the row would advance the offset past it and drop it permanently with no way to recover, so the connector stalls the one table rather than silently lose data. The trade-off is that a single undecodable row blocks every row behind it in that table until an operator fixes or removes it.

The per-cycle error log identifies the table, the resume offset, the offending column, the primary-key value (best effort), and the underlying reason, so the row can be located and corrected. Once fixed, the table resumes from where it stalled with nothing lost.

### Message IDs and Idempotent Replay

Each message id is deterministic: a UUID v5 derived from the server's `@@server_uuid`, the default database, the full table name, the row's primary key and its tracking value. When `primary_key_column` is the tracking column, the value is used once. The same source row therefore always produces the same message id.

The tracking value is part of the id so that a row reusing a delivered key gets a new one. After `delete_after_read`, or with `REPLACE INTO`, a new row can carry the key of a row already published. Its tracking value is new, so its id is new too, and an id-deduplicating sink does not drop its payload as a replay.

The server and database are part of the id so that two sources sharing a table name and key do not drop each other's rows. After a failover to a replica the `@@server_uuid` is new, so rows re-read after removing the state get new ids and are not recognized as replays.

This matters because offset tracking narrows but does not fully close the duplicate window: if the connector crashes after a batch reaches Iggy but before its offset is persisted, those rows are re-polled and re-emitted on restart. Because the replayed messages carry the *same* ids as the originals, a downstream consumer or an idempotent sink can recognize and drop them. A random id per message would make those replays indistinguishable from new data.

Idempotent replay therefore depends on the row having a stable key, which the [unique, monotonic tracking column](#tracking-column-requirements) already guarantees. A row with no extractable key falls back to a random id and logs a warning; under the tracking-column contract that does not happen.

### SQL Injection Protection

In the connector-built query, all table names and column names are quoted with MySQL backtick syntax, and NUL bytes in identifiers are rejected. The `$offset` value is escaped the same way whether it's substituted into the `built_polling_query` or into a `custom_query` (single quotes doubled, backslashes escaped, NUL bytes escaped as `\0`).

Every connection removes `NO_BACKSLASH_ESCAPES` from its session `sql_mode`, so that escaping means the same thing whatever the server's global mode is. Placeholders are substituted in a single pass, so text a substituted value happens to contain, such as a cursor holding `$limit`, is never substituted again.

`custom_query` itself is raw, operator-supplied SQL — the connector only escapes the values it substitutes in (`$offset`), not the query text itself.

## Example Configs

### Basic Polling (JSON Mode)

```toml
[[streams]]
stream = "user_events"
topic = "users"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "mysql://user:pass@localhost:3306/mydb"
tables = ["users"]
poll_interval = "1s"
tracking_column = "id"
```

### Raw Payload Passthrough

```toml
[[streams]]
stream = "messages"
topic = "queue"
schema = "raw"
batch_length = 100

[plugin_config]
connection_string = "mysql://user:pass@localhost:3306/mydb"
tables = ["message_queue"]
poll_interval = "100ms"
tracking_column = "id"
payload_column = "payload"
payload_format = "bytea"
delete_after_read = true
```

### JSON Direct Extraction

```toml
[[streams]]
stream = "events"
topic = "user_events"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "mysql://user:pass@localhost:3306/mydb"
tables = ["events"]
poll_interval = "1s"
tracking_column = "id"
payload_column = "data"
payload_format = "json_direct"
```

### Multiple Tables

```toml
[[streams]]
stream = "audit"
topic = "changes"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "mysql://user:pass@localhost:3306/mydb"
tables = ["users", "orders", "products"]
poll_interval = "5s"
tracking_column = "id"
initial_offset = "0"
include_metadata = true
```

### Flat-Schema Sinks (Iceberg, Delta)

In the default JSON mode, each row is wrapped in a `DatabaseRecord` envelope. Sinks like Iceberg and Delta expect flat JSON matching the target schema, so the envelope must be unwrapped.

**Option A — use the `unwrap_envelope` transform** on the sink side to extract the `data` field:

```toml
[transforms.unwrap_envelope]
enabled = true
field = "data"
```

**Option B — bypass the envelope** by setting `include_metadata = false` on the source, which serializes columns directly without the wrapper.
