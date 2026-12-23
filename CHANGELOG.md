# Changelog

All notable changes to Orkidea ADBC are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/). Before
1.0, a minor release may change the public API or a type mapping; such
changes are listed under "Behaviour changes".

Every entry names its owner by GitHub handle. The section for a version is
published as its GitHub release notes, so it is written before the tag is
pushed (see [docs/release.md](docs/release.md)).

## [Unreleased]

## [0.5.5] - 2026-12-23

Fixes from `oracledb`'s main branch, which now decodes rows through Oracle's
own row sink. The cost is more client CPU when fetching: about 0.2 s more
per 300,000 rows of 12 columns on Oracle Database 21c and 23ai, measured
against 0.5.4 ([oracle/rust-oracledb#85](https://github.com/oracle/rust-oracledb/issues/85)
asks for a way to win it back).

### Queries

- **LOB columns of a REF cursor are read** -- @hc12r. A PL/SQL block that
  returned a REF cursor with a CLOB, NCLOB, or BLOB column failed with
  "read integer of length 40 when expecting an integer of no more than
  length 4" ([oracle/rust-oracledb#113](https://github.com/oracle/rust-oracledb/issues/113)).
- **Out-of-range timestamps are refused** -- @hc12r. An Arrow timestamp
  outside Oracle's range was bound anyway, and stored a value that
  `TO_CHAR` then failed on with ORA-01877; it now gives an error
  ([oracle/rust-oracledb#99](https://github.com/oracle/rust-oracledb/issues/99)).

### Connections

- **One host that does not resolve no longer stops the others** -- @hc12r.
  In a connect descriptor with several addresses, a host name that failed
  to resolve ended the attempt, even when another address was reachable
  ([oracle/rust-oracledb#110](https://github.com/oracle/rust-oracledb/issues/110)).
- **Service names with hyphens in Easy Connect strings** -- @hc12r. An
  `oracle.connect_string` such as `host/my-service` connected to the
  service `my`. `oracle://` URIs were not affected
  ([oracle/rust-oracledb#115](https://github.com/oracle/rust-oracledb/issues/115)).
- **A wallet's CA certificates are trusted** -- @hc12r. With a wallet that
  holds a private key, the server's certificate is now also checked against
  the wallet's certificates, so a private CA works without a separate
  trust store ([oracle/rust-oracledb#25](https://github.com/oracle/rust-oracledb/issues/25)).

### Errors

- **New `oracledb` errors have ADBC statuses** -- @hc12r. No host resolved
  gives `IO`, an invalid collection or associative array index
  `INVALID_ARGUMENT`, and an internal error `INTERNAL`.

### Dependencies

- **Built on Oracle's row sink** -- @hc12r. `oracledb` now decodes fetched
  rows through an internal row sink, added for
  [oracle/rust-oracledb#85](https://github.com/oracle/rust-oracledb/issues/85).
  The driver's fork of it shrinks to a public fetch sink on that row sink
  and the JSON visitor, on oracledb's `main` branch (26.0.0-beta.8, not
  released yet). chrono now comes in only through Arrow.

## [0.5.4] - 2026-12-12

A fix for Boolean parameters on Oracle Database 21c and older, found by
running the DuckDB extension's tests against XE 21c.

### Queries

- **Boolean parameters bind in SQL on Oracle Database 21c and older** --
  @hc12r. They were bound as BOOLEAN, which SQL there does not have, so a
  query or DML statement with one failed with ORA-00932. In SQL they now
  bind as 1, 0, or NULL, as ingest loads them; PL/SQL still binds them as
  its own BOOLEAN.

## [0.5.3] - 2026-12-11

Orkidea 0.5.3 is fast on Oracle Database 21c and older, where large results
took up to ten times as long as with python-oracledb. It fixes queries with
LOB, JSON, or VECTOR columns that failed after their cursor was invalidated,
Boolean ingest before 23ai, and partitioned queries that end with a
semicolon. It is tested in Rust and Python against Oracle Database 23ai Free
and Oracle Database 21c XE.

### Queries

- **Large results from Oracle Database 21c and older are fast** --
  @hc12r. Before 26ai, Oracle does not mark where a response ends, so the
  client tries to decode it and asks for more packets when it runs out.
  oracledb then decoded the whole response again from its start, so a
  fetch took time in proportion to the square of its size. On Oracle
  Database 21c XE, 300,000 rows of 12 columns took 20.7 s, against 1.9 s
  with python-oracledb; they now take 1.8 s. oracledb now resumes from the
  last message it decoded (oracle/rust-oracledb#89), and the driver is
  built on that.
  Oracle Database 23ai and later were not affected.
- **Queries with LOB columns run again after their cursor is invalidated**
  -- @hc12r. When another session invalidated the cursor of a cached query
  with a `CLOB`, `BLOB`, `JSON`, or `VECTOR` column, for example by creating
  an index or gathering statistics on its table, every later run of the
  query on that connection failed with ORA-01002 until it reconnected.
  Fixed in oracledb (oracle/rust-oracledb#106).

### Bulk ingestion

- **Boolean columns load into Oracle Database 21c and older** -- @hc12r.
  Before 23ai, ingest creates a Boolean column as `NUMBER(1)`, but bound
  its values as BOOLEAN, which SQL there does not have, so every load
  failed with ORA-00932. They are now bound as 1, 0, or NULL.

### Partitioned reads

- **A query that ends with a semicolon partitions on 21c and older** --
  @hc12r. Oracle Database 23ai accepts a semicolon at the end of a
  statement; earlier releases do not. Partitioning removed it only from the
  partitions' SQL, and described the query with it, which failed with
  ORA-00933 before 23ai.

### Errors

- **Two new oracledb errors have ADBC statuses** -- @hc12r. Executing a
  statement with no SQL is `INVALID_ARGUMENT`, and a number that does not
  convert is `INVALID_DATA`, instead of `INTERNAL`.

### Documentation

- **Why some integers read as floats** -- @hc12r. Oracle reports no
  precision for a `NUMBER` column declared without one, or for expressions
  such as `COUNT(*)` and `LEVEL`, so they read as `Float64` (`1.0`), as with
  python-oracledb's `fetch_df_all()`. The README, the PyPI page, and
  [docs/type-support.md](docs/type-support.md) now say so and show the cast
  that reads them as integers.

### Testing

- **CI tests against Oracle Database XE 21c too** -- @hc12r. It ran only
  against 23ai, which missed the three bugs above that only older servers
  have. Tests of 23ai types are skipped there, and tests that read every
  type leave out BOOLEAN and VECTOR.

### Dependencies

- **Built on oracledb's main branch** -- @hc12r. It brings the two fixes
  above, and the others upstream has made since 26.0.0-beta.6, such as a
  lost connection always being reported as one. Arrow is 60.2.

## [0.5.2] - 2026-11-22

Orkidea 0.5.2 prepares statements on the client. DB-API cursors prepare
every query they run, and a query the connection had not run before took
two round trips to Oracle instead of one. It is tested in Rust and Python
against Oracle Database 23ai Free.

### Behaviour changes to read before upgrading

- **`prepare()` no longer reports SQL errors** -- @hc12r. It parsed the
  statement on the server, so a mistake in the SQL failed there; it now
  reads the bind names with oracledb's client-side parser, and the error
  comes from `execute()`, as with python-oracledb.

### Queries

- **No round trip to prepare a statement** -- @hc12r. DB-API cursors
  prepare each query they run (every new cursor, and every new SQL text),
  and the driver parsed it on the server first. A query the connection had
  not run before took two round trips: with 20 ms between the client and
  Oracle, 45 ms instead of 23 ms. A query it had run was not delayed, but
  the parse closed its cached cursor, so Oracle parsed it again on every
  run: 201 parses for 200 queries on new cursors, now 1. The DuckDB
  extension does not prepare statements and is not affected.

## [0.5.1] - 2026-11-15

Orkidea 0.5.1 brings in the fixes Oracle's rust-oracledb has made since
26.0.0-beta.6, on which the driver is built: a server that asks for Native
Network Encryption, or sends a packet the client does not know, now gives an
error instead of a panic. `execute_update()` on a PL/SQL block returns -1,
as Oracle does not report the rows it changes. The README and the PyPI page
now say what the driver is for, with pandas and polars examples. It is tested
in Rust and Python against Oracle Database 23ai Free.

### Behaviour changes to read before upgrading

- **`execute_update()` returns -1 for PL/SQL** -- @hc12r. It returned 1 for
  every block, whatever its statements changed, which is what Oracle reports
  for one; -1 is ADBC's and DB-API's value for a count that is not known.
  DML statements still return the rows they changed. See
  [docs/plsql.md](docs/plsql.md).

### Connections

- **Errors instead of panics while connecting** -- @hc12r. A server
  requiring Native Network Encryption or Data Integrity (NNE), a packet type
  the client does not know, or a refusal with a non-numeric error code made
  rust-oracledb panic; through ADBC, the panic was caught, but then every
  later call in the process failed. These now return an error, "Native
  Network Encryption and Data Integrity" not implemented for NNE, and the
  process carries on. Oracle fixed this upstream
  ([oracle/rust-oracledb#40](https://github.com/oracle/rust-oracledb/issues/40));
  the driver builds on a fork with that fix until a release includes it.

### Documentation

- **The README and the PyPI page start with what the driver does** --
  @hc12r: reading Oracle into Arrow, pandas, polars, and DuckDB without
  Oracle Instant Client, with an example, the benchmark against
  python-oracledb and ConnectorX, and pandas and polars usage. The package
  has more keywords, classifiers for Python 3.10 to 3.14, and links to the
  changelog and the DuckDB extension.

## [0.5.0] - 2026-11-14

Orkidea 0.5.0 reads the schemas of a schema's tables from the data
dictionary, with one query, for clients that list many tables, such as the
DuckDB extension's sidebar listings. A test checks that every table it
describes has the fields a query of it gives. It is tested in Rust and
Python against Oracle Database 23ai Free.

### Behaviour changes to read before upgrading

None: results, types, and errors are those of 0.4.1.

### Catalog metadata

- **`oracle.table_schemas` reads every table's schema in one query** --
  @hc12r. Set on a statement to a schema name, it makes `execute_schema`
  give one struct field per table, holding the fields a query of it gives,
  read from `ALL_TAB_COLS` instead of describing each table. Views are left
  out, and so are tables with a column the dictionary cannot describe
  exactly: a `VECTOR`, `XMLTYPE`, or object type, or a virtual column
  declared with a precision, which a query describes as its expression's
  type. A test checks, for every table in the test schema, that the fields
  equal those of `SELECT *`. See [docs/catalog.md](docs/catalog.md#table-schemas-from-the-dictionary).
- **Dictionary queries fetch 1,000 rows per round trip** -- @hc12r. They
  fetched oracledb's default of 100, so `get_objects` with columns took a
  round trip per 100 columns. The catalog tests take 16 s instead of 27 s.

## [0.4.1] - 2026-11-13

Orkidea 0.4.1 fixes one bug: a date or timestamp returned into a NULL
placeholder, by `RETURNING ... INTO` or a PL/SQL OUT parameter, was shifted
by the session's offset from UTC and lost its fractional seconds. The DuckDB
extension's tests found it, run outside UTC; a new test sets the session to
`+05:00`, so CI, which runs in UTC, covers it. It is tested in Rust and
Python against Oracle Database 23ai Free.

### Behaviour changes to read before upgrading

- **Date and timestamp OUT binds keep their value and their placeholder's
  type** -- @hc12r. A NULL `Date32`, `Date64`, or zone-less `Timestamp`
  placeholder was bound as `TIMESTAMP WITH TIME ZONE`, so Oracle converted
  the value returned into it (`RETURNING ... INTO`, or a PL/SQL OUT
  parameter) through the session time zone: with the session at `+02:00`,
  `DATE '2000-01-01'` came back as `1999-12-31 22:00:00 UTC`. Such
  placeholders are now bound as `DATE`, `TIMESTAMP`, or `TIMESTAMP WITH TIME
  ZONE` by their Arrow type, and a timestamp OUT bind is read in its
  placeholder's unit and zone, so fractional seconds are kept: the result
  is `timestamp[us]` `2000-01-01 00:00:00` for a `timestamp[us]`
  placeholder, where it was `timestamp[s, tz=UTC]`. Sessions in UTC, such
  as the CI's, saw only the type change.

## [0.4.0] - 2026-11-13

Orkidea 0.4.0 is built on `oracledb` 26.0.0-beta.6 and Arrow 60. Every
column type is now decoded straight into Arrow columns, and `JSON` reads in
about half the time. It is tested in Rust and Python against Oracle Database
23ai Free, with the database time zone at UTC and at `+05:00`.

### Behaviour changes to read before upgrading

- **Arrow 60** -- @hc12r. The Rust crate's API uses `arrow-array` and
  `arrow-schema` 60 (was 59), so a Rust program that passes Arrow data to it
  needs Arrow 60 too. The C driver and the Python package are unaffected:
  they exchange data through the Arrow C data interface.
- **`TIMESTAMP WITH LOCAL TIME ZONE` is read as a UTC instant** -- @hc12r.
  Its Arrow type is `Timestamp(unit, "UTC")`, as for `TIMESTAMP WITH TIME
  ZONE`, instead of a zone-less timestamp, and its values are UTC. Before,
  they were the database time zone's wall-clock time, so where `DBTIMEZONE`
  is `+00:00` only the type changes. A database whose time zone is a region
  name (`Europe/Paris`) rather than an offset cannot be read this way yet:
  such a query fails with an error that says so. This follows `oracledb`
  26.0.0-beta.6, and the docs no longer say that `oracle.time_zone` decides
  how these values are read; it still applies to SQL such as
  `CURRENT_TIMESTAMP`.

### Packaging

- **Built on `oracledb` 26.0.0-beta.6** -- @hc12r. The release brings Arrow
  60 and fixes for bugs the driver had worked around or reported: wide rows
  of an already-parsed statement (oracle/rust-oracledb#80), binds after a
  `VECTOR` or `JSON` bind (#79), `tnsnames.ora` aliases after a comment
  (#83), vector dimensions (#78), a call timeout that did not cover sends
  (#77), and TLS connections when several crypto providers are built in
  (#34). The Tnsor Labs fork now adds only row sinks (#85) and an OSON
  visitor on top of it.

### Errors

- **Error messages name their cause again** -- @hc12r. `oracledb` 26.0.0-beta.6
  no longer puts an error's cause in its message, so a refused connection
  read only "stream operation failed". The driver now adds the causes, such
  as "Connection refused (os error 111)".

### Queries and types

- **JSON is decoded straight to text** -- @hc12r. A `JSON` value was
  decoded into a tree of values (a hash map for each object), then written
  as text. Its binary form (OSON) is now written as text as it is decoded,
  with the same result. Reading 300,000 small documents takes 1.6 s instead
  of 2.9 s with 0.3.0, and 0.7 s of the client's CPU instead of 1.3 s.
- **Every column type is decoded straight into Arrow columns** -- @hc12r.
  `INTERVAL DAY TO SECOND`, `INTERVAL YEAR TO MONTH`, `ROWID`, `UROWID`,
  `JSON`, `VECTOR`, and `NCLOB` columns no longer make a query read row by
  row, so no type the driver reads does.

## [0.3.0] - 2026-11-10

Orkidea 0.3.0 reads results two to three times as fast: values go from the
network buffer straight into Arrow columns instead of through a row object
each. It reads the same batches as 0.2.1, which a new test checks type by
type, and is tested in Rust and Python against Oracle Database 23ai Free.

### Behaviour changes to read before upgrading

None: results, types, batch sizes, and errors are those of 0.2.1. If you
suspect the new reader, `oracle.columnar_fetch = false` reads results as
0.2.1 did.

### Queries and types

- **Results are decoded straight into Arrow columns** -- @hc12r. Query
  values were decoded into a row object each, then converted one by one,
  integers and decimals through their text. They are now decoded from the
  network buffer into column buffers, and `NUMBER` into integers and
  decimals from its bytes. Reading the lab's million-row, seven-column
  `ORDERS` table takes 1.2 s instead of 2.9 s, and 0.7 s of CPU instead of
  2.3 s. This covers numbers, text, `RAW`, `BOOLEAN`, binary floats, dates,
  timestamps, and LOBs; a query with any other column is read as before.
  Results are the same: a test reads every covered type both ways and
  compares the batches. `oracle.columnar_fetch = false` turns it off. It
  needs `oracledb`'s row sinks (`Cursor::fetch_into`), in the Tnsor Labs
  fork until an Oracle release has them.

## [0.2.1] - 2026-11-10

Orkidea 0.2.1 fixes one bug: a second DB-API cursor running a query with
parameters, after a first had read it to the end, failed with ORA-01008.
Only clients that prepare statements are affected; the DuckDB extension is
not. The lab of the DuckDB extension found it, and it is tested in Rust and
Python against Oracle Database 23ai Free.

### Behaviour changes to read before upgrading

None.

### Fixed

- **A second cursor can run the same query with parameters** -- @hc12r.
  Once a query with parameters had been fetched to the end, preparing the
  same SQL again on the connection, as every new DB-API cursor does, made
  its execution fail with "ORA-01008: value for bind variable placeholder
  was not provided". `oracledb` 26.0.0-beta.5 closes the cursor of a fully
  fetched query, and the prepare then parsed the cached statement without
  its binds; this is fixed in `oracledb` after beta.5. `prepare()` now
  parses outside the statement cache, so the statement that executes is
  never changed by it. Present since 0.1.0.

### Documentation

- **Positional binding is described as it works** -- @hc12r. The Python
  package's README and `dbapi` docstring said a sequence binds in order of
  each placeholder's first appearance. In SQL it takes one value per
  placeholder in the order they appear, so a repeated name takes a value for
  each use; in PL/SQL, one value per name.

## [0.2.0] - 2026-11-10

Orkidea 0.2.0 reads faster and fixes what the DuckDB extension built on it
found: wide rows that could break a connection, schemas described from a
stale cache, quoted names, `tnsnames.ora` aliases after a comment, and SQL
that binds a placeholder more than once. Two of the fixes are in `oracledb`
itself; until a release of it includes them, Orkidea builds with `oracledb`
26.0.0-beta.5 plus those fixes, from
[Tnsor-Labs/rust-oracledb](https://github.com/Tnsor-Labs/rust-oracledb),
pinned by commit.

It is tested as 0.1.0 was, against Oracle Database Free 23ai, with new live
tests for each fix, including a seeded test of 30 random wide tables.

### Behaviour changes to read before upgrading

- **Reads fetch a batch per round trip** -- @hc12r. Unless
  `oracle.fetch_array_size` is set, each round trip now fetches
  `oracle.batch_size` rows (at most 10000) instead of `oracledb`'s default of
  100. Reading 2 million rows takes 5.1 s instead of 7.9 s. Each round
  trip holds up to one batch of rows in memory; set
  `oracle.fetch_array_size` to fetch less at a time. Reading the option
  back returns the value in effect instead of `NOT_FOUND`.

### Queries and types

- **A re-created table is described as it is now** -- @hc12r.
  `execute_schema`, `prepare`, and `get_table_schema` reused the column
  metadata of a cached statement with the same SQL, so after a table was
  dropped and created again, or altered, they described its old columns.
  Describing now bypasses the statement cache; executing a query was not
  affected, because Oracle re-parses an invalidated cursor. Reported to
  `oracledb` as
  [oracle/rust-oracledb#84](https://github.com/oracle/rust-oracledb/issues/84).
- **Wide rows no longer corrupt the connection** -- @hc12r. Reading a row of
  more than eight columns whose values partly repeat the previous row's could
  fail with "unknown TTC message type", return an error naming the wrong
  type, or panic, and left the connection unusable. It happened after
  `prepare()` (which every DB-API `execute` calls), on a statement cache hit,
  and in about one table in four of a random sample. The cause was in
  `oracledb`, which sized the row's bit vector from the wrong column count
  ([oracle/rust-oracledb#80](https://github.com/oracle/rust-oracledb/issues/80),
  fixed upstream). A seeded test of 30 random wide tables now runs in CI.
- **Empty LOBs read as NULL** -- @hc12r. LOBs are fetched inline, which
  cannot tell `EMPTY_CLOB()` from NULL. This is not new; it is now
  documented in [docs/type-support.md](docs/type-support.md#empty-lobs).

### Ingestion and catalog

- **Quoted names target exact objects** -- @hc12r. A table, schema, or column
  name in double quotes (`"MyTable"`) is taken exactly by ingest and
  `get_table_schema`, as in Oracle SQL. Before, quoted names failed with
  "name has embedded quotes", so a mixed-case table whose name would also be
  valid unquoted could not be appended to. A quoted name is no longer split
  at a dot inside the quotes (`"a.b"`). Unquoted names are upper-cased, as
  before.

### Parameters and PL/SQL

- **A placeholder used twice in SQL binds by name** -- @hc12r. Bound by name
  (a DB-API `dict`, or `adbc.statement.bind_by_name`), SQL that used a
  placeholder more than once, as in `WHERE a = :v OR b = :v`, failed with
  "2 positional bind values are required but 1 were provided". In SQL each
  use is a bind of its own, and the driver supplied one value per name. It
  now binds the field to every use, for queries, DML, and `RETURNING`.
  Binding by position, and PL/SQL, are unchanged.

### Connections

- **`tnsnames.ora` aliases after a comment are found** -- @hc12r. An alias
  written on the line after a `#` comment, as in most `tnsnames.ora` files,
  failed with "unable to find" the alias: `oracledb`'s parser dropped the
  first character of the line after a comment
  ([oracle/rust-oracledb#83](https://github.com/oracle/rust-oracledb/issues/83)).
  A live test connects through an alias written that way.

### Known limitations

Unchanged from 0.1.0.

## [0.1.0] - 2026-11-09

The first release of Orkidea, an ADBC driver for Oracle Database written in
Rust. Query results arrive as Arrow record batches, streamed in bounded
batches. The driver speaks Oracle's network protocol directly, so it needs no
Oracle Instant Client, OCI, or ODBC. It is published for Linux, macOS, and
Windows on x86_64 and arm64, as release archives for any ADBC client and as
Python wheels on PyPI (`pip install "adbc-driver-orkidea[dbapi]"`).

The driver is tested against Oracle Database Free 23ai: the Rust suite, and
the Python suite with the oldest and newest supported Python dependencies.
Every release build is also loaded and tested on its own platform, and the
Linux builds on Rocky Linux 8, Debian 11, and Amazon Linux 2023.

### Behaviour changes to read before upgrading

None: this is the first release. Until 1.0, type mappings and options may
still change between minor releases; each change will be listed here.

### Queries and types

- **Streaming results** -- @hc12r. A query is read in batches of
  `oracle.batch_size` rows (default 8192) as the client consumes them, so a
  large result is never held in memory at once. Fetch round trips are tuned
  with `oracle.fetch_array_size` and `oracle.prefetch_rows`.
- **Exact type mapping** -- @hc12r. `NUMBER(p,s)` becomes the narrowest
  integer or an exact decimal; `TIMESTAMP WITH TIME ZONE` becomes a UTC
  instant; intervals, `JSON` (with the `arrow.json` extension), `VECTOR`,
  `BOOLEAN`, LOBs, and `ROWID` all have a mapping. Dates before 1582 and BC
  dates follow Oracle's own calendar, checked against the database's date
  arithmetic. Every column carries its declared Oracle type in field metadata
  (`oracle.type-name`). See [docs/type-support.md](docs/type-support.md).
- **Unconstrained `NUMBER`** -- @hc12r. `NUMBER` without a precision reads as
  `float64` by default, like python-oracledb, or as an exact `decimal` or as
  `string` with `oracle.unconstrained_number`. The decimal mode fails rather
  than round a value.
- **Unsupported types fail early** -- @hc12r. `XMLTYPE`, `BFILE`, object and
  collection types fail before any row is fetched, with a SQL workaround in
  the message.
- **Schema without execution** -- @hc12r. `execute_schema` reports exactly the
  schema `execute` would produce.

### Parameters and PL/SQL

- **Parameterized statements** -- @hc12r. A bound batch runs the statement
  once per row; DML runs as array DML in chunks. Parameters bind by name when
  every placeholder matches a field name, otherwise by position, and
  `adbc.statement.bind_by_name` makes the choice explicit.
- **PL/SQL outputs** -- @hc12r. OUT and IN OUT parameters come back as a
  result row, a REF CURSOR OUT parameter streams as the result set, and
  `RETURNING ... INTO` returns the affected rows. Field metadata
  `oracle.bind_type` gives a NULL OUT parameter its Oracle type. See
  [docs/plsql.md](docs/plsql.md).
- **Vectors** -- @hc12r. `VECTOR` parameters bind from Arrow lists, for
  similarity search and embedding loads.

### Bulk ingestion

- **All four ingest modes** -- @hc12r. `create`, `append`, `create_append`,
  and `replace`, from a batch or a stream that is read as rows are inserted.
- **All or nothing** -- @hc12r. A failed ingest rolls back every row it
  inserted and names the failing row range. A failed `create` drops the table
  it created, and `replace` swaps the new table in only after a complete
  load, leaving the original untouched on failure.
- **Temporary tables** -- @hc12r. Temporary ingests use global temporary
  tables, or private temporary tables for `ORA$PTT_` names.

### Catalog metadata

- **`get_objects` at every depth** -- @hc12r. Schemas, tables, views,
  materialized views, and temporary tables; columns with ODBC-style metadata
  (sizes, defaults, comments, identity and virtual columns); and primary key,
  unique, foreign key, and check constraints. See
  [docs/catalog.md](docs/catalog.md).
- **`get_statistics`** -- @hc12r, from Oracle optimizer statistics: row count,
  distinct count, null count, and average width.
- **`get_info`, `get_table_schema`, and `get_table_types`** -- @hc12r,
  including the server version and the connected container as the current
  catalog.

### Partitioned reads

- **`execute_partitions`** -- @hc12r. A query splits into up to 4096 hash
  partitions on a chosen column, and any connection, thread, process, or
  machine can read a partition. With `oracle.partition.consistent`, every
  partition reads one snapshot through Flashback Query. See
  [docs/partitions.md](docs/partitions.md).

### Connections and options

- **Connecting** -- @hc12r. `oracle://` and `oracle+tcps://` URIs, Easy
  Connect strings, TNS descriptors and `tnsnames.ora` aliases, PEM wallets
  for TLS and mutual TLS, DRCP connection classes, privileged connections
  (`sysdba` and others), and password change on connect.
- **Session and tracing** -- @hc12r. Session time zone, edition, client
  identity in `V$SESSION`, end-to-end tracing attributes that can change at
  any time, call and connect timeouts, transactions with autocommit,
  read-only connections, and isolation levels. See
  [docs/options.md](docs/options.md).
- **Secrets stay secret** -- @hc12r. Passwords are write-only options, and
  reading `uri` back masks its password.

### Python

- **`adbc-driver-orkidea` on PyPI** -- @hc12r. A DB-API 2.0 interface
  (`adbc_driver_orkidea.dbapi`, with Oracle's `:name` placeholders) and the
  low-level `connect()`, with the driver bundled in the wheel. Option enums
  cover every driver option. One wheel per platform works with any Python
  3.10 or newer. The DB-API needs adbc-driver-manager 1.8 and pyarrow 16 or
  newer. See [python/README.md](python/README.md).

### Packaging and supply chain

- **Six platforms** -- @hc12r. Linux (glibc 2.28 and newer), macOS 11 and
  newer (ad-hoc signed), and Windows, each on x86_64 and arm64, built on
  native runners.
- **Installers** -- @hc12r. `install.sh` and `install.ps1` download a
  release, verify it, and register driver `orkidea` with the ADBC driver
  manager.
- **Verifiable releases** -- @hc12r. `SHA256SUMS` is signed keylessly with
  Sigstore, every asset has a GitHub build-provenance attestation and a
  CycloneDX SBOM, and the wheels carry PEP 740 attestations from PyPI.
  Archives and wheels include the license and notice files of every crate
  compiled into the driver. Debug symbols ship as separate archives.

### Known limitations

- The driver is built on the `oracledb` crate 26.0.0-beta.5, a beta.
- Statement cancellation and Substrait are not implemented; use
  `oracle.call_timeout_ms` to bound a call.
- Proxy authentication is unavailable because of an upstream logon bug
  ([oracle/rust-oracledb#56](https://github.com/oracle/rust-oracledb/issues/56)).
  Token, IAM, Kerberos, and external authentication, `cwallet.sso` wallets,
  and Easy Connect `?key=value` parameters are not supported by `oracledb`
  yet.
- A `VECTOR` parameter must follow every other placeholder unless it is small
  enough to send as text, because of an upstream bind bug
  ([oracle/rust-oracledb#79](https://github.com/oracle/rust-oracledb/issues/79)).
  Ingest orders vector columns itself.
- macOS libraries are not notarized. Installs through the installers or pip
  are not affected; a library downloaded with a browser may be blocked by
  Gatekeeper.
- pyarrow publishes no Windows arm64 wheels, so there the Python DB-API needs
  a pyarrow built from source. The low-level API works without it.

[Unreleased]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.5.5...HEAD
[0.5.5]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.5.4...v0.5.5
[0.5.4]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/Tnsor-Labs/orkidea-adbc/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Tnsor-Labs/orkidea-adbc/releases/tag/v0.1.0
