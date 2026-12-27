# Oracle Source

The Oracle Source connector streams committed row changes (`INSERT`, `UPDATE`, `DELETE`) from Oracle Database into Apache Iggy through **XStream Out**. An outbound server inside the database captures changes from the redo log, assembles whole transactions and delivers them in commit order. The connector is the client of that outbound server.

> **Licence.** Per Oracle documentation, the XStream APIs are available with the Oracle GoldenGate product. Every user of this connector needs it. The Oracle client library is loaded at run time and is never redistributed with Iggy.

Target: Oracle 19c Enterprise Edition and later, multitenant (CDB) and non-CDB. On a non-CDB, the table checks at open do not run, so a named table with an unsupported column is not refused at open.

## Support and verification

XStream needs an Oracle licence, so this project cannot run the Oracle tests in its own CI. The connector is tested, not benchmarked, and what was tested is limited:

- **Tested:** the whole `tests/oracle` suite, on Oracle Database 19.3.0.0 Enterprise Edition, multitenant (CDB) with two PDBs, in Docker. The image is `container-registry.oracle.com/database/enterprise:19.3.0.0`. The tag can move, and the tested digest was `sha256:2df7530ac81566f8659e13d41fda029e5c08a983147e5b372b173476a74ab62e`.
  All 26 tests passed, and the 4 live statement tests of `src/oci/statement.rs` passed in the same run. The 26 include the cancellation test `given_open_cancelled_during_attach_when_closing_should_detach_the_attached_session`.
  They also include the wallet login test, which skips without `ORACLE_XSTREAM_WALLET_CONNECT` and ran in a separate run with a wallet. The pull request that added the suite names the tested commit and has the run log. The Oracle client was Instant Client Basic 19.33 for Linux x86_64. Other client versions, for example 23.x, were not tested.
- **Not tested:** the newest 19c release, a non-CDB database, Oracle 21c and later, Standard Edition 2, RAC, Data Guard and managed cloud databases. The setup scripts were written for a CDB and a non-CDB, but only the CDB path was run.
- **Not measured:** this project publishes no performance figures for the connector.
- **Not run in PR CI.** The [`Oracle XStream suite`](../../.github/workflows/oracle-xstream-suite.yml) workflow has never run on GitHub and runs only when started by hand. See [Tests](#tests) for how to turn it on.

Before you use the connector for an application, test it against your own licensed Oracle with your own tables, row sizes, transaction sizes and failure cases. Run the suite in `tests/oracle` against your database first. The suite needs a CDB, because it switches containers with `ALTER SESSION SET CONTAINER`. After a DBA runs `xstream_setup_19c.sql`, and `create_second_pdb.sql` for the tests of several PDBs, the suite needs no more SQL, if the PDB meets these conditions:

- It has a `USERS` tablespace. The setup script does not create one.
- The national character set of the database is AL16UTF16, which the test of national character columns needs.
- The password of the administrator has no `"`, `&` or line break. `ORACLE_XSTREAM_CONNECT`, `ORACLE_XSTREAM_USER` and `ORACLE_XSTREAM_PASSWORD` must stay strings when the runtime parses them from the environment, so none of them may read as a number, `true`, `false` or a JSON list. The suite checks this at start and names the variable, not its value.
- `ORACLE_XSTREAM_USER`, `ORACLE_XSTREAM_PDB` and `ORACLE_XSTREAM_PDB2` hold only letters, digits, `_`, `#` and `$`. The tests check these values before they run SQL.

## Requirements

- An outbound server created by a DBA (see [Database setup](#database-setup)). The connector never runs DDL.
- Oracle Instant Client (Basic) on the host that runs the connectors runtime, and `libaio` on Linux. `oci_library_path` points at `libclntsh`; the platform default name is used when it is absent.
- `DIAG_SIGHANDLER_ENABLED=FALSE` in the client's `sqlnet.ora` (found through `TNS_ADMIN` or the client's `network/admin` directory). Without it the first OCI call installs signal handlers for `SIGINT`, `SIGQUIT`, `SIGILL`, `SIGTRAP`, `SIGABRT`, `SIGFPE`, `SIGXCPU`, `SIGXFSZ` and `SIGSYS` in the runtime process.
- Character conversion does not depend on `NLS_LANG`: the connector asks the client for AL32UTF8.

## Configuration

- `connect_string`: Easy Connect string of the CDB root service, for example `dbhost:1521/ORCLCDB`.
- `username`, `password`: the connect user of the outbound server, which is the user that ran `CREATE_OUTBOUND` unless `connect_user` was set. The password is a secret and is not logged. Both are required unless `external_auth` is `true`.
- `external_auth`: defaults to `false`. When `true`, the connector logs in with the identity that the Oracle client takes from its wallet (`OCI_CRED_EXT`), and `username` and `password` must be absent or empty. It is a separate field so that a forgotten password cannot become an external login.
- Wallet and TLS settings for `external_auth` come from the connect string (for example `tcps://dbhost:1522/ORCLCDB?wallet_location="/path"`, not tested) or from `sqlnet.ora`, which the client finds through `TNS_ADMIN` in the environment of the runtime process.
- Tested on 19c: the secure external password store over plain TCP, with `WALLET_LOCATION` and `SQLNET.WALLET_OVERRIDE = TRUE` in `sqlnet.ora` and a wallet entry made with `mkstore -createCredential`. A wrong stored password gives ORA-01017 and a missing wallet gives ORA-12578, and both stop the connector at once.
- ORA-12578 also stops a running connector that has lost its session and reattaches, so a wallet that is replaced while the connector runs can stop it. Restart it then. Not tested: TCPS, TLS client certificates, and other wallet errors, which are retried like any other attach error.
- `outbound_server`: the outbound server name, at most 30 bytes.
- `oci_library_path`: optional path of `libclntsh`.
- `tables`: optional list of `OWNER.TABLE` names or `OWNER.*`, which also covers tables created later. Write bare names: an entry with a quote is rejected. Names match without regard to case, so a table created with a quoted mixed-case name, such as `APP."Orders"`, and `APP.ORDERS` are not told apart. Absent or empty forwards every table the outbound server captures.
- `poll_interval`: pause after a poll that returned no changes. A poll that returned changes is followed by the next one at once. Defaults to `"100ms"`.
- `poll_budget`: time a poll may spend collecting a batch when the stream is busy, including time spent skipping rows of tables that are not captured. Defaults to `"500ms"`.
  A poll waits for its receive for at most `poll_budget` plus 30 seconds, see [Performance](#performance).
- `max_batch_events`: changes (rows and schema changes) per batch. Defaults to `1000`.
- `reattach_backoff`, `max_reattach_attempts`: pause and attempt limit for re-attaching after a stale session, a database or outbound server that is down or restarting, or any other attach error. Default `"5s"` and `5`. When the attempts are used up the connector stops instead of trying again on the next poll.
- A rejected login (wrong password, locked or expired account, or a wallet that cannot be opened, ORA-12578) stops the connector at once, because retrying could lock the account. A receive that fails `max_reattach_attempts` times in a row stops it too, but only after those attempts.
- `verbose_logging`: log every batch.
- `allow_position_reset`: defaults to `false`. When the saved position is below the outbound server's processed low position (`ORA-21560`), the connector stops with an error. Set it to `true` to attach from the server's own position instead, which skips every change in between. The saved position stays until the next acknowledged commit replaces it, so a restart before then resets again, from the same server position.

```toml
[plugin_config]
connect_string = "dbhost:1521/ORCLCDB"
username = "c##xstrmadmin"
password = "change-me"
outbound_server = "IGGY_XOUT"
tables = ["APP.ORDERS"]
```

## Database setup

Run as a DBA, once. [`scripts/oracle/xstream_setup_19c.sql`](scripts/oracle/xstream_setup_19c.sql) does steps 1 to 3 on a CDB and on a non-CDB. The database must already be in `ARCHIVELOG` mode.

```bash
printf "DEFINE 1 = '%s'\nDEFINE 2 = '%s'\n@scripts/oracle/xstream_setup_19c.sql\n" c##xstrmadmin '<password>' | sqlplus -S / as sysdba
```

The arguments go in on standard input, so that the process list does not show the password.

1. Turn on `ENABLE_GOLDENGATE_REPLICATION`, set `streams_pool_size` (300M is a start) and add minimal supplemental logging. Oracle requires `ENABLE_GOLDENGATE_REPLICATION` to be `TRUE` for the XStream APIs.
2. Create the XStream administrator (`c##xstrmadmin` on a CDB) with a default tablespace and quota.
3. Grant it the capture privilege: `DBMS_XSTREAM_AUTH.GRANT_ADMIN_PRIVILEGE(grantee => 'C##XSTRMADMIN', privilege_type => 'CAPTURE', grant_select_privileges => TRUE, container => 'ALL')`. This is the 19c form.
4. As the administrator, with no long transaction open (`CREATE_OUTBOUND` waits for them), create the outbound server:

```sql
BEGIN
  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => 'IGGY_XOUT', source_database => 'PDB1', schema_names => 'APP', include_ddl => TRUE);
END;
/
```

The database must be in `ARCHIVELOG` mode, and the captured tables need supplemental logging (`ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS` for full before images on updates). With it, `before` and `after` of an update hold every column, as tested on 19c. Without it, Oracle can log only the changed columns and the key, and `after` then omits the others. A schema rule is required for new tables to be captured: a table rule misses `CREATE TABLE` of new tables and stops following a renamed table.

`include_ddl => TRUE` creates the DDL rule that the `ddl` messages below depend on. On the 19.3 database we tested, the rule also exists when the argument is left out, but set it anyway so that the setup does not depend on the default. To check, run `SELECT rule_type FROM dba_xstream_rules WHERE streams_name = 'IGGY_XOUT'`: both `DML` and `DDL` must appear.

### Login user other than the administrator

`open` reads `DBA_XSTREAM_OUTBOUND`, `CDB_XSTREAM_OUT_SUPPORT_MODE`, `CDB_TAB_COLUMNS` and `CDB_PDBS`. The administrator of step 3 reads them. A login user must also be the connect user of the outbound server. For another common user, run `GRANT SELECT ON sys.<view> TO <user> CONTAINER = ALL` for each of the four views, and `ALTER USER <user> SET CONTAINER_DATA = ALL CONTAINER = CURRENT`. Without `CONTAINER_DATA`, the CDB views return no row for the PDBs, and the table checks only warn.

Tested on 19.3: a common user with these grants and `CONTAINER_DATA = ALL` reads all four views, and without `CONTAINER_DATA` it sees no PDB. A full connector run with such a user was not tested.

### Several PDBs

One connector reads one PDB. For a CDB with several PDBs, create one outbound server per PDB (`source_database` names the PDB) and run one connector per outbound server. Each connector reports its own PDB in `source_database`.

A new PDB needs a `USERS` tablespace. Without it the PDB opens restricted (`ORA-959`), because the common administrator cannot synchronize. [`scripts/oracle/create_second_pdb.sql`](scripts/oracle/create_second_pdb.sql) shows the steps.

One outbound server can carry two PDBs (`DBMS_XSTREAM_ADM.ADD_TABLE_RULES` or `ADD_SCHEMA_RULES` with `source_database` set to the second PDB, for the capture and for the outbound server). The connector does not read such a server yet. It delivers the changes of the PDB that the outbound server reports as its source database, and stops at the first change of another one, with an error that names both. A saved state keeps its PDB.

## Checks at open

At `open` the connector refuses a setup that cannot work and does not retry it. The error names the fix.

- On Linux, when `oci_library_path` is a path with a directory part, the connector refuses an Oracle client installation that would crash the whole process at the first OCI call: an Instant Client whose data library (`libociei.so`, or `libociicus.so` for Basic Light) the loader does not find through `LD_LIBRARY_PATH` or the loader cache, or a database home without `ORACLE_HOME`, `nls/data` or `oracore/zoneinfo` (a file where a directory belongs, or the reverse, counts as missing).
  This was measured on 19c. A layout that was not seen failing passes.
- The outbound server must exist, must not be `ABORTED`, and must have the login user as its connect user.
- Every `tables` entry is checked in the PDB that the outbound server captures. A table that an entry names is refused when its support mode in `CDB_XSTREAM_OUT_SUPPORT_MODE` is not `FULL` (`NONE` or `ID KEY`). The error names the table and the mode.
- A table that only an `OWNER.*` entry matches is not refused. A warning that starts with `UNSUPPORTED TABLES` names it with its mode, because that entry also covers tables created later, which no check can see. Changes of a `NONE` table are not retrieved. What XStream sends for an `ID KEY` table was not tested.
- A table that an entry names is also refused when it has a column of a type that is not listed under [Limits](#limits). The error names the table, the column and the type. For a table that only an `OWNER.*` entry matches, a warning that starts with `UNSUPPORTED COLUMN TYPES` names the columns, which are not retrieved. If a captured row carries such a column, the connector delivers the commits before it and then stops with an error that names the column.
  To keep a table whose unsupported column is always NULL on a first start, use an `OWNER.*` entry: it only warns. That entry also sends every other captured table of the schema to the same topic, so use it only when you want all of them.
- When the state holds a saved position, a table that an entry names is not refused for either reason. The same warnings name it, because the saved position can lie before the change that made the table unsupported, and the commits before that change must still be delivered. A row that carries such a column stops the connector at that row, as described under [Limits](#limits).
- The wildcard warnings can name a table or a column of a table whose rows never arrive, because the outbound server may capture only some of the tables. List tables by name in `tables` to avoid the warning, and keep that list non-empty, because an empty list forwards every captured table.
- An entry that matches no table passes with a warning, because the table may be created later. A table created later, or a column added later, is not checked, and a row with such a column still stops the connector as described under [Limits](#limits). The checks compare owner and table name in upper case, as the table filter of the connector does, so an entry also covers a table with a quoted mixed-case name.
- The table checks need the captured database to be a PDB that `CDB_PDBS` lists. On a database without PDBs, an entry finds no table and only gives a warning. The checks are also skipped, with a warning, when the outbound server reports no source database and no state is saved.
- The login user reads `DBA_XSTREAM_OUTBOUND`, `CDB_XSTREAM_OUT_SUPPORT_MODE`, `CDB_TAB_COLUMNS` and `CDB_PDBS` from the CDB root. Tested on 19.3: the administrator that `xstream_setup_19c.sql` creates reads them. For another login user, see [Login user other than the administrator](#login-user-other-than-the-administrator). Without the grant, `open` fails with the name of the view.
- With no `tables`, only the outbound server is checked.

## Delivery

- The runtime requires `persisted` durability on the destination topic. It creates a missing topic that way and refuses to start with a topic created with another durability, so create a topic ahead of time with `persisted`.
- Order follows the commit order of Oracle only within one partition. Set `partition_id = 0` on the stream (see the example config), or use a topic with one partition. Without it the runtime spreads messages over the partitions of an existing topic, and the commit order is lost. One Iggy message is produced per row change, with the payload:

```json
{
  "table": "APP.ORDERS",
  "source_database": "PDB1",
  "op": "update",
  "position": "00000000001934F7...",
  "xid": "10.25.831",
  "source_time": "2026-11-25T10:11:12",
  "before": {"ID": 7, "STATUS": "NEW"},
  "after": {"ID": 7, "STATUS": "SHIPPED"}
}
```

- Headers `table` and `op` carry the table name and the operation (`insert`, `update`, `delete` or `ddl`). `source_database` names the database that wrote the change. The `table` header and the `tables` filter do not carry it, so capture one PDB per outbound server. If the server sends a change from a second database, the commits read before it are delivered and acknowledged, then the connector stops with an error that names both databases.
- Column values: `NUMBER` is a JSON number when it is an integer that fits 64 bits, or when its decimal text survives a round trip through a double, and otherwise a string with the exact decimal text, so a 38 digit value is never rounded. A JSON number beyond 2^53 is exact in the payload, but `JSON.parse` in JavaScript rounds it, so a consumer must use a lossless JSON parser or read such values as text.
- Other column values: character columns are strings. `DATE` is an ISO 8601 string without fractions. `TIMESTAMP` has nine fraction digits, and `TIMESTAMP WITH TIME ZONE` also carries its offset. `RAW` is base64. `BINARY_FLOAT` and `BINARY_DOUBLE` are numbers, except `NaN` and infinities, which are strings. A NULL is `null`.
- A DDL statement on a captured table never stops the connector. `COMMENT`, `CREATE INDEX` and `GRANT OBJECT` are skipped. Everything else is forwarded in stream order as one message with `op` `ddl`, the Oracle `command` and the `statement` text, and without `before` or `after`. This covers `ALTER TABLE` (add, modify, rename or drop column), `CREATE TABLE`, `TRUNCATE TABLE`, `DROP TABLE` and `RENAME`.
- Row messages carry exactly the columns of their LCR, so apply a schema change to the target when its message arrives. Stopping on DDL is not offered because Oracle replays the DDL record after a restart.
- Delivery is at least once. A batch is staged until the runtime acknowledges it. On acknowledgement the connector commits its checkpoint and tells Oracle the processed low position, which lets the database purge redo it no longer needs. On a negative acknowledgement the same batch is sent again from memory without detaching from the outbound server.
- The message id is derived from the position of the change, which Oracle makes unique per change and keeps identical on every replay. A replay carries the same ids, also when `tables` or the outbound rules have changed in between.
- Each message carries the headers `table` (`OWNER.TABLE`) and `op`. A header value is limited to 255 bytes, so a table name that long loses only its header, and the payload still names the table.
- A batch that fills in the middle of a transaction ends there. Acknowledging it does not move the low position into the open transaction, so a crash replays that whole transaction.
- Unacknowledged transactions are replayed in full after a restart, a killed runtime or a lost session.
- Order is guaranteed for the first delivery only. After a negative acknowledgement that follows publication, a restart or a lost session, the connector sends commits again that may already be in the topic, behind later commits. The replayed messages carry the same message ids, so a consumer must deduplicate by message id and must not rely on arrival order for replayed changes.
- Do not set `exactly_once = true` on this source. The runtime then expects the plugin to reproduce the same messages from its saved state, and a replay of the connector can cut its batches differently, for example after a restart with another `max_batch_events`, `poll_budget` or `tables`. Use the message id for deduplication instead.
- If Oracle reports that the saved position is below its processed low position (`ORA-21560`), the changes in between are no longer available. The connector stops, unless `allow_position_reset` is `true`: it then attaches without a position, the outbound server picks its own start, and the changes in between are not replayed.
- The runtime stops a source after 5 consecutive negative acknowledgements (the SDK default). Nothing is lost, because the position only moves on acknowledgement, so a restart replays the unacknowledged transactions.

## State

The checkpoint holds a version, the outbound server name, the opaque position of the last acknowledged commit, the source database that the outbound server reports at open and a counter.

A change from another database ends the stream with an error, also after a reconnect.

The database name is compared byte for byte with the name that the outbound server reported at the first open (or with the name of the first change, when the server reported none).

This was checked only on 19.3, where both names are the same.

A saved checkpoint is not compared with the database that the outbound server reports now.

A checkpoint of another database fails at the first change of the stream, not at `open`. A checkpoint written for another outbound server fails `open`, and so does one with the same layout and another version number. A checkpoint that cannot be decoded also fails the start, unless `allow_position_reset` is `true`: the connector then starts from the outbound server's own position, which replays everything after its processed low position.

## Retention and recovery

Redo retention is set by the capture process of the outbound server, not by the connector. The connector moves the processed low position only on acknowledgement, so it stays put while the captured tables are quiet, and while the connector is stopped.

- Monitor `DBA_CAPTURE.REQUIRED_CHECKPOINT_SCN`, `FIRST_SCN` and `APPLIED_SCN`, and the free space of the archive log destination. A stopped or lagging connector lets the archived logs from `REQUIRED_CHECKPOINT_SCN` onward pile up. On the test database, RMAN refused to delete such logs with `RMAN-08137` ("needed for standby or upstream capture process").
- On Oracle 19c, with quiet tables, the database kept every archived log from `FIRST_SCN` onward and followed the low position only after minutes (`APPLIED_SCN` lagged it). No extra retention from a stale low position was seen, but runs past `checkpoint_retention_time` (default 60 days) were not tested. Monitor `DBA_CAPTURE.REQUIRED_CHECKPOINT_SCN` and set `checkpoint_retention_time` to the retention you need.
- The connector never runs DDL. It does not create, alter or drop the outbound server or the capture process.

What happens in each situation:

- The connection or the session is lost: the connector attaches again after `reattach_backoff`, up to `max_reattach_attempts` times in a row, and resumes after the last acknowledged position. After the last attempt it stops with the Oracle error. A login that Oracle rejects, including ORA-12578 for a wallet that cannot be opened, is not retried.
- The saved position is below the processed low position: the changes in between are gone, so the connector stops, unless `allow_position_reset` is `true`. Then the outbound server picks its own start and the changes in between are not replayed.
- The saved checkpoint belongs to another outbound server: `open` fails. A checkpoint that cannot be decoded fails the start, unless `allow_position_reset` is `true`.
- The saved checkpoint belongs to another database: when the attach succeeds, the connector fails at the first change of the stream, not at `open`, see [State](#state). Oracle can reject the position at the attach first, as in the saved position case above.
- The outbound server is missing, aborted or has another connect user: `open` fails with a message that names the problem.

To decommission a connector, stop it and have the DBA drop the outbound server, for example with `DBMS_XSTREAM_ADM.DROP_OUTBOUND` (the teardown script in `scripts/oracle/xstream_teardown.sql` does this for the test setup). Until then the database keeps the archived logs that the capture process needs.

### High availability

The connector does not detect a failover or a switchover. It sees a lost session and attaches again to the same connect string. The connector does not manage the capture process. After a switchover, the outbound server, its capture process and its position must exist at the new primary, and that depends on your setup. If the position of the saved checkpoint is below the low position there, the connector stops as described above.

Not tested: RAC, Data Guard, Standard Edition 2 and managed cloud databases. Test them against your own database before you rely on them.

## Limits

- `NUMBER`, `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `DATE`, `TIMESTAMP` and `TIMESTAMP WITH TIME ZONE`, `RAW`, `BINARY_FLOAT`, `BINARY_DOUBLE` and `FLOAT` are forwarded. Oracle stores `FLOAT` as `NUMBER`, so it is decoded like `NUMBER`, and the live type test checks `FLOAT` and `FLOAT(10)`.
  A forwarded row with any other column type (LOB, `LONG`, `XMLType`, `INTERVAL`, `ROWID`, `TIMESTAMP WITH LOCAL TIME ZONE`) ends the poll there (a table named in `tables` with such a column is refused at `open`, and a wildcard entry only draws a warning, see [Checks at open](#checks-at-open)).
  The commits read before it are delivered and acknowledged, then the connector stops.
- The same applies to a text column whose bytes are not valid UTF-8: the error says `invalid UTF-8` and names the table and column.
- The error that names the table and column is written to the connector log. The runtime reports only a generic stop reason.
- Oracle replays the stopped transaction from its redo, with the column still in it, so the connector cannot get past it by itself. The `tables` setting skips every change of an excluded table, so an unsupported column or command in a table that you leave out does not stop the connector: list the tables you want without the offending one, then restart. This holds for rows of the same PDB only: a row from a second PDB stops the connector before the table filter runs.
- A row LCR with a command other than `INSERT`, `UPDATE`, `DELETE` or `COMMIT` (for example `LOB WRITE`) is handled the same way. When a transaction spans several batches, the earlier batches have already been delivered.
- There is no initial snapshot: the stream starts at the outbound server's position.
- On shutdown the connector waits up to 30 seconds for a receive in progress. A poll waits `poll_budget` plus 30 seconds for its receive, see [Performance](#performance).
  Oracle applies a 10 second call timeout (`OCI_ATTR_CALL_TIMEOUT`) to each round trip to the database, so a receive on a connection that died without a reset (the database host vanished) fails with `ORA-03156` and the connector attaches again. The timeout is set after the login, so a connect to a host that does not answer is limited only by the network timeouts of the connector host.
  The queries of the checks at `open` run under the same limit for each round trip. A query whose single round trip runs longer fails with `ORA-03156` and is retried like any other attach error. A query that needs several round trips has no deadline for the whole. No query was measured above the limit, and a very large dictionary was not tested.
  If a receive still does not end, close returns without detaching, and that receive detaches its session when it ends.
- An excluded row can carry LOB data. Oracle requires all pending chunks of an LCR before the next LCR, so the connector reads them first, and a very large excluded LOB can keep the drain past `poll_budget` until the chunks end. Commits read before it are held back for that time.
- Retention and high availability: see [Retention and recovery](#retention-and-recovery).

## Known issues

These are planned for later PRs.

- One connector reads one PDB. One outbound server over two PDBs delivers the PDB that the server reports as its source database, and stops the connector at the first change of the other PDB, with an error that names both. See [Several PDBs](#several-pdbs).
- Messages carry the `table` and `op` headers only. A sink that deduplicates has to read `xid` and `position` from the payload. Headers for both are planned.
- The payload has no commit SCN, only the opaque `position` of each row and the `xid`. A decoded `commit_scn` field is planned.
- The connector cannot route a change to a partition by table or primary key, because a produced message has no key or partition field in the connector SDK. Commit order holds only within one partition, so use `partition_id = 0`. Key routing needs an SDK change and is planned as a separate PR.
- SDK: when `open` fails, the SDK returns only a status code and drops the error, so the runtime logs a generic "Plugin initialization failed". The Oracle source logs the cause itself before it returns. A fix belongs in the connector SDK and affects every connector.
- Runtime: the plugin `open` and `close` calls run directly on a Tokio worker, so the Oracle login and retries on open and the up to 30 second wait on close hold that worker. A fix belongs in the runtime (`spawn_blocking`) and affects every connector.
- The runtime does not tell the plugin that `exactly_once` is on, so the Oracle source cannot refuse it. Do not set `exactly_once = true` on this source.
- An excluded row with LOB data is read through before the next row, which can run a drain past `poll_budget`. Oracle requires all pending chunks of an LCR first, so the connector has no way around it.

## Performance

This project publishes no performance figures. The notes below describe how the connector behaves. Measure with your own data.

- The time from a commit to the message depends on Oracle's capture process. A poll keeps reading after a commit until the batch holds `max_batch_events` changes, the server has no record ready, `poll_budget` is spent or a record is not supported. The budget ends a batch between transactions, so a batch can hold several transactions, and the budget never cuts a transaction whose rows the connector forwards.
  One exception exists: a record that the table filter skips can end the batch inside a transaction when the budget is spent.
  The limit `max_batch_events` can also end a batch inside a transaction.
  In both cases the saved position stays at the last commit, and the rest of that transaction arrives in the batches that follow, and one transaction can span several of them.
- A poll with no changes lasts as long as the idle receive of Oracle, and each round trip to the database has a 10 second call timeout. `OCI_ATTR_XSTREAM_IDLE_TIMEOUT` defaults to 1 second and a larger value only lengthens the wait, so the connector does not set it. A poll waits for its receive for at most `poll_budget` plus 30 seconds.
  After that the poll fails and the failure counts toward `max_reattach_attempts`, but the receive keeps running. Each later poll waits up to 30 seconds for that receive and fails the same way until it ends, so a stalled receive stops the connector after `max_reattach_attempts` polls in a row.
  If the receive ends first, its rows arrive in a later poll. If the connector stops first, no row is lost: the saved position did not move, and a restart replays the rows. The 30 seconds is fixed. The wait for the receive lock and the attach retries are not part of this bound.
- A larger `max_batch_events` saves one acknowledgement per batch, and `poll_interval` only applies after a poll that returned nothing.
- Rows of tables that `tables` excludes are skipped before their columns are decoded, so a large excluded transaction costs little.

## Tests

`cargo nextest run -p iggy_connector_oracle_xstream_source --lib` needs no Oracle, and it is all that PR CI runs.

The live tests in `tests/oracle/` and four tests of the statement layer in `src/oci/statement.rs` run against a real database and are ignored by default. The command below runs both sets. The unit tests of the `sqlplus` output parser and of the deadline helper need no database and run by default. Each test creates its own schema and outbound server, with names that start with `IGGYT_`, and removes them at the end. A test removes only what it created itself.
The suite never removes the objects of a run that died, because a name does not prove who owns an object. It refuses to start while objects named `IGGYT_<number>` exist, names them, and prints the `xstream_teardown.sql` command that removes each one. Run only one suite at a time on a database. A second suite would see the objects of the first as leftovers.
Run the live tests with `cargo test`, as below, and not with `cargo nextest`: nextest starts one process for each test, every process names its first fixture `IGGYT_0`, and the processes would see each other's objects as leftovers.

```bash
ORACLE_XSTREAM_CONNECT=localhost:15211/ORCLCDB ORACLE_XSTREAM_USER=c##xstrmadmin ORACLE_XSTREAM_PASSWORD=... \
ORACLE_XSTREAM_LIBRARY=/opt/oracle/instantclient/libclntsh.so ORACLE_XSTREAM_PDB=ORCLPDB1 \
ORACLE_XSTREAM_SQLPLUS="docker exec -i iggy-test-oracle-19c sqlplus" ORACLE_XSTREAM_SQLPLUS_CONNECT=localhost:1521/ORCLCDB \
ORACLE_XSTREAM_PDB2=ORCLPDB2 ORACLE_XSTREAM_REQUIRE_ALL=1 LD_LIBRARY_PATH=/opt/oracle/instantclient \
cargo test -p iggy_connector_oracle_xstream_source --lib --test oracle -- --ignored --test-threads=1 --show-output
```

The example uses the port that [`scripts/oracle/docker-compose.yml`](scripts/oracle/docker-compose.yml) publishes (15211, or the value of `ORACLE_PORT`). `sqlplus` runs inside the container, where the listener port is 1521, so it needs its own connect string. Install the client `sqlnet.ora` of [Requirements](#requirements) as well.

Run with one test thread: the tests share one database, and two of them at once would collide. `--show-output` prints the output of tests that pass, so that you can see which tests skipped.

- `ORACLE_XSTREAM_CONNECT`, `_USER`, `_PASSWORD`: the connection of the XStream administrator to the CDB root, as in the connector configuration.
- `ORACLE_XSTREAM_LIBRARY`: the path of `libclntsh`.
- `ORACLE_XSTREAM_PDB`: the PDB that holds the test schemas.
- `ORACLE_XSTREAM_SQLPLUS`: the command that starts `sqlplus` for the DBA session. The password goes to it on standard input.
- `ORACLE_XSTREAM_SQLPLUS_CONNECT`: the connect string that `sqlplus` uses for the XStream administrator. Defaults to `ORACLE_XSTREAM_CONNECT`. Set it when `sqlplus` runs inside the database container, where the listener port is 1521 and not the published port.
- `ORACLE_XSTREAM_DBA_LOGIN`: the login of that DBA session. Defaults to `/ as sysdba`.
- `ORACLE_XSTREAM_PDB2`: a second PDB with a `USERS` tablespace. Only the tests of several PDBs need it.
- `ORACLE_XSTREAM_WALLET_CONNECT`: optional. A connect string or alias whose login the client takes from a wallet, with `TNS_ADMIN` set for the test process. Only the wallet login test uses it, and that test skips without it, also under `ORACLE_XSTREAM_REQUIRE_ALL`.
- `ORACLE_XSTREAM_REQUIRE_ALL`: set it to `1` to make a test with a missing variable fail and name the variable. The workflow sets it.

Without `ORACLE_XSTREAM_REQUIRE_ALL=1`, a test whose variable is missing prints `skipped: set <name> ...` and passes, so read the output of a run for that line. The runtime test skips the same way.

**What the tests do not cover.** These cases are not tested yet, so test them against your own database if they matter to you:

- A restart in the middle of the 300,000-row transaction. The restart test uses 350 rows and passes the last checkpoint it saw, which is probably none, so it shows that Oracle replays the transaction with the same message ids. It does not show a restart from a saved checkpoint.
- A killed connector process. The kill test ends the session of the connector inside Oracle, and the same connector attaches again. The runtime test stops the source and starts it again through the runtime, which is an orderly stop and not a kill.
- A saved state of another database with a real second PDB. The saved-state test uses a made-up database name. The multi-PDB tests use the real second PDB, without a saved state.
- The order in which the changes of two PDBs arrive. The connector binds to the PDB that the outbound server reports, and the multi-PDB test shows that it stops at the change of the second one, but which change arrives first depends on the order of the changes.

**Running the suite in GitHub Actions.** The workflow [`oracle-xstream-suite.yml`](../../.github/workflows/oracle-xstream-suite.yml) starts the 19c Enterprise image, creates the XStream administrator and the second PDB, installs the Instant Client, builds the runtime and the plugin, and runs the suite. It has no schedule and starts only by hand. To turn it on, an owner of a licensed Oracle setup does this:

1. Accept the terms of the `database/enterprise` image on container-registry.oracle.com with an Oracle account.
2. Add the repository secrets `ORACLE_REGISTRY_USER` and `ORACLE_REGISTRY_PASSWORD` for that account.
3. Run the workflow from the Actions tab. Add a `schedule` trigger to run it regularly.

The workflow has not run on GitHub yet, so expect to fix small things on the first run.

[`scripts/oracle/docker-compose.yml`](scripts/oracle/docker-compose.yml) starts the 19c Enterprise image (log in to the Oracle container registry first). `xstream_teardown.sql` removes one object for each call, as SYSDBA in the CDB root:

```bash
sqlplus / as sysdba @scripts/oracle/xstream_teardown.sql server IGGYT_3
sqlplus / as sysdba @scripts/oracle/xstream_teardown.sql schema IGGYT_3 ORCLPDB1
```

A suite that finds leftovers prints these commands with the right names, servers first. The script drops only the object that you name, and only when its name has the form `IGGYT_<number>`. It never matches by pattern, so an object of another run, another PDB or another connector stays. The `schema` command drops the user with `CASCADE`, so the tables of the test go with it. Do not run it while a suite runs.
The script never drops the administrator, because the suite needs it to log in and other connectors may use it. To remove the setup, drop the account yourself with `DROP USER c##xstrmadmin CASCADE`, after the servers and schemas and after you have checked that nothing else uses it.

**Apple silicon.** The tests ran only with a Linux Instant Client, so run them in a Linux container on a Mac. The 19c image is x86_64 and runs under emulation, which is slow.

In the latest full run the suite took 3218 seconds (about 54 minutes).

Build the tests in a Linux container with [`scripts/oracle/runner/Dockerfile`](scripts/oracle/runner/Dockerfile). The image has no Oracle client. Download the Instant Client Basic for Linux, for the CPU of the container, from Oracle and mount it:

```bash
docker build -t iggy-oracle-test-runner sources/oracle_xstream_source/scripts/oracle/runner
mkdir -p /path/to/tns && echo "DIAG_SIGHANDLER_ENABLED=FALSE" > /path/to/tns/sqlnet.ora
docker run --rm --network container:iggy-test-oracle-19c --security-opt seccomp=unconfined \
  -v "$PWD":/work -w /work -v /var/run/docker.sock:/var/run/docker.sock \
  -v /path/to/instantclient_19_33:/ic:ro -v /path/to/tns:/tns:ro -e TNS_ADMIN=/tns -e LD_LIBRARY_PATH=/ic -e ORACLE_XSTREAM_LIBRARY=/ic/libclntsh.so \
  -e ORACLE_XSTREAM_CONNECT=localhost:1521/ORCLCDB -e ORACLE_XSTREAM_USER=c##xstrmadmin -e ORACLE_XSTREAM_PASSWORD=... \
  -e ORACLE_XSTREAM_PDB=ORCLPDB1 -e ORACLE_XSTREAM_PDB2=ORCLPDB2 \
  -e ORACLE_XSTREAM_SQLPLUS="docker exec -i iggy-test-oracle-19c sqlplus" \
  iggy-oracle-test-runner cargo test -p iggy_connector_oracle_xstream_source --lib --test oracle -- --ignored --test-threads=1 --show-output
```

The container shares the network of the database container, so the connect string is `localhost:1521`.

The runtime test starts `iggy-server` and `iggy-connectors` from `target/debug`. Build them first with `scripts/build-test-server.sh` and `cargo build -p iggy-connectors -p iggy_connector_oracle_xstream_source`. The runner image has the packages that build and run `iggy-server`, and Docker must not block io_uring: start the container with `--security-opt seccomp=unconfined`.

The `unsafe` OCI code in `src/oci/` is exercised only by these tests and by manual runs.
