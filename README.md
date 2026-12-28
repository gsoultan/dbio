# dbio

Database drivers for Rust, written from the wire protocols up, built to
spend as little CPU and memory per statement as the protocol allows. It is
the Rust port of [caduceus](https://github.com/gsoultan/caduceus), the Go
driver family, and it is measured against caduceus on caduceus's own
benchmarks.

| crate | what |
| :--- | :--- |
| [`dbio-postgres`](crates/dbio-postgres) | PostgreSQL |
| [`dbio-mysql`](crates/dbio-mysql) | MySQL and MariaDB |
| [`dbio-mssql`](crates/dbio-mssql) | SQL Server and Azure SQL |
| [`dbio-core`](crates/dbio-core) | what every driver shares: encoding buffers, a statement-cache hasher, connection pools, the transports (std sockets and kinetio) and their TLS |
| [`dbio`](crates/dbio) | every driver, each behind a feature ([below](#one-crate-or-one-per-driver)) |

The other drivers are Redis, Oracle, ClickHouse, MongoDB, Cassandra and the
rest of caduceus's databases, listed in [ROADMAP.md](ROADMAP.md). Each is a
crate of its own under [`crates/`](crates), and its README, beside its
code, says what it supports, how it measures against caduceus and what is
still to come.

```rust
use dbio_postgres::Conn;

let mut conn = Conn::connect("postgres://app:secret@db:5432/app?sslmode=verify-full")?;
let name: String = conn.query_scalar("SELECT name FROM users WHERE id = $1", &(42i64,))?;

let mut rows = conn.query("SELECT id, name FROM users WHERE team = $1", &("core",))?;
while let Some(row) = rows.next()? {
    let id: i64 = row.get(0)?;
    let name: &str = row.get("name")?; // points into the read buffer: no copy
}

let mut tx = conn.transaction()?;      // BEGIN rides with the first statement
tx.execute("UPDATE accounts SET balance = balance - $1 WHERE id = $2", &(100i64, 1i64))?;
tx.commit()?;
```

## One crate or one per driver

`dbio` has all 20 drivers, each behind a feature. Only `postgres` is on by
default, and a driver that is not named is not compiled:

```toml
dbio = { version = "0.1", features = ["redis", "clickhouse"] }                         # and PostgreSQL
dbio = { version = "0.1", default-features = false, features = ["redis", "kinetio"] }  # Redis alone
```

A driver is then a module of its feature's name, the same as its crate:
`dbio::redis::Conn` is `dbio_redis::Conn`. The drivers are `arangodb`,
`cassandra`, `clickhouse`, `cockroach`, `druid`, `elastic`, `gremlin`,
`hive`, `milvus`, `mongo`, `mssql`, `mysql`, `nebula`, `neo4j`, `oracle`,
`postgres`, `qdrant`, `redis`, `trino` and `weaviate`.

The other features apply to every enabled driver that has them, and enable no
driver: `kinetio` (the async API, on by default), `tls`, `gssapi`
(Kerberos), `always-encrypted` (SQL Server), `csfle` and `csfle-gcp`
(MongoDB) and `socket2` (ScyllaDB's shard-aware port on the blocking API).

## Blocking or async, one protocol implementation

Each driver's protocol is written once, as async code generic over its
transport. Two front ends run it, with the same methods:

- **Blocking** (`dbio_postgres::Conn`, `dbio_mysql::Conn`, `dbio_mssql::Conn`): std sockets,
  each call runs to completion on the calling thread.
- **Async on [kinetio](https://github.com/gsoultan/kinetio)** (feature
  `kinetio`, on by default; Linux, macOS and Windows): `dbio_postgres::kinetio::Conn`,
  `dbio_mysql::kinetio::Conn`, `dbio_mssql::kinetio::Conn`, and a per-core pool. kinetio is a
  thread-per-core runtime on io_uring (epoll where io_uring is not allowed),
  kqueue on macOS and I/O completion ports on Windows;
  sockets are read straight into the connection's buffers, with no copy and
  no allocation per statement.

```rust
use dbio_postgres::kinetio::Conn;

kinetio::block_on(async {
    let mut conn = Conn::connect("postgres://app:secret@db/app").await?;
    let n: i64 = conn.query_scalar("SELECT count(*) FROM users WHERE team = $1", &("core",)).await?;
    let mut rows = conn.query("SELECT id, name FROM users", &()).await?;
    while let Some(row) = rows.next().await? {
        let name: &str = row.get(1)?;
    }
    Ok::<_, dbio_postgres::Error>(())
})?;
```

The blocking API is always there. To build it alone, without the runtime,
turn the default features off: `dbio-postgres = { version = "0.1",
default-features = false }`.

A connection belongs to the kinetio core that opened it; give each core its
own pool (`dbio_postgres::kinetio::pool`). `Drop` cannot wait, so on the
async side unread rows and batch results are read before the next command,
and a transaction dropped unsettled sends its rollback at once. A future
dropped while it waits on the socket, as a timeout does, closes the
connection, since where its exchange stood is unknown.

## Dependencies

Only cryptography and TLS come from outside: `sha2`, `hmac`, `md-5`, `sha1`
and `rsa` for the login methods, `rustls` and `webpki-roots` behind the `tls`
feature, and on Windows `getrandom` for the operating system's random source.
Everything else is written here: base64, randomness (from `/dev/urandom` on
Unix), dates and times, UUIDs, the pool. The async runtime is
kinetio, which has no dependencies of its own.

## PostgreSQL

| | |
| :--- | :--- |
| **Connect** | URL or key=value strings, `PG*` environment variables, several hosts tried in order or shuffled (`load_balance_hosts`), `target_session_attrs` (`any`, `read-write`, `read-only`, `primary`, `standby`, `prefer-standby`) as libpq has it, protocol 3.0 or PostgreSQL 18's 3.2 (`max_protocol_version`, `min_protocol_version`, longer cancel keys), Unix sockets, connect and I/O timeouts. SCRAM-SHA-256 (the password run through SASLprep, the server's signature verified, its iteration count bounded) and SCRAM-SHA-256-PLUS over TLS (`channel_binding` `prefer`, the default, `require` or `disable`: bound to the server certificate, `tls-server-end-point`), MD5 and cleartext. Kerberos with the `gssapi` feature (GSSAPI through the system's Kerberos library, SSPI on Windows, by the `cross-krb5` crate): the ticket from the credential cache, `krbsrvname`; GSS encryption is not done (`gssencmode` `disable` or `prefer`), TLS is. TLS with the `tls` feature (rustls): `sslmode` `disable`, `prefer`, `require`, `verify-ca`, `verify-full`, `sslrootcert`, client certificates |
| **Statements** | `execute`, `query` (rows streamed from the socket, one at a time), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`; parameters as tuples (no dynamic dispatch) or `&[&dyn ToSql]`; always bound on the server. `batch_execute` for scripts. `query_stream` hands the connection to a `RowStream` for a result that is long or never ends: `next_timeout` bounds each wait, closing it ends the query |
| **Statement cache** | an LRU of server-side prepared statements keyed by SQL, 64 by default; a statement seen before is one round trip. A stale one (after `DISCARD ALL`, or a table change under `SELECT *`) is re-prepared and retried once when that cannot run anything twice. Capacity 0 keeps nothing on the server, for a pooler in transaction mode, and is still one round trip. `prepare` / `deallocate` for statements kept apart from the cache |
| **Transactions** | `transaction`, `transaction_with` (isolation, read-only, deferrable), savepoints for nested ones, `transaction_fn`. `BEGIN` is sent with the first statement in the same Sync, so it costs no round trip and a refused `BEGIN` takes the statement down with it. A dropped transaction is rolled back at once, never left idle holding locks |
| **Batch** | any number of statements in one write and one round trip, one implicit transaction: all or none. A batch of any size goes out in 32 KiB windows as its replies are read, so it never deadlocks on full socket buffers |
| **Pipeline** | `pipeline()`: a batch whose statements each run on their own, as caduceus's `SendPipeline`: a failure affects only its own statement. Inside a transaction they all belong to it |
| **Large objects** | in a transaction: `lo_create`, `lo_open` (read, write or both), `lo_unlink`; a `LargeObject` reads, writes, seeks, tells and truncates in statements of 1 MiB at most, and is `std::io::Read`, `Write` and `Seek` on the blocking API. Reads and writes allocate nothing |
| **COPY** | `copy_in_rows` (binary, values converted to the columns' types), `copy_in` with `write_row` or `write_raw` in any format, `copy_out` to any `Write`. The COPY statement travels with the first chunk of data |
| **Types** | bool, int2/4/8, oid, float4/8, numeric (as an exactly rounded `f64`, or exact text, sent in binary), text types, json/jsonb, bytea, uuid (as `Uuid` or `[u8; 16]`), timestamp/timestamptz/date (as PostgreSQL holds them, or `SystemTime`), time/timetz/interval (`Time`, `TimeTz`, `Interval`, or `Duration`), inet/cidr (`Inet`, or `IpAddr`), macaddr/macaddr8, the geometric types (`Point`, `Line`, `LineSegment`, `PgBox`, `Circle`; paths and polygons read in place as `Points`), the built-in ranges (`Range<T>`) and multiranges (`Multirange<T>` read in place, or `Vec<Range<T>>`), arrays of all of these, one-dimensional as `Vec<T>` or any dimensions as `Array<T>` read in place and `MultiArray` sent; `Option` for NULL. `String` reads any of them as PostgreSQL's own text output; any other type comes as its text. pgvector's `vector` and `halfvec` (`Vector`, or `VectorRef` read in place) and `sparsevec` (`SparseVector`, `SparseVectorRef`), and `hstore` (`HashMap` or `BTreeMap` of `String` to `Option<String>`, `Hstore` pairs sent without a map, `HstoreRef` read in place), whatever their OIDs in a database. Reading allocates nothing |
| **Change data capture** | logical replication through `pgoutput` on a `replication=database` connection: `identify_system`, `create_replication_slot` (temporary or not, idempotent), `drop_replication_slot`, `start_replication` from a slot's confirmed position or a saved LSN. A `ReplicationStream` yields `Begin`, `Relation`, `Change` (insert, update, delete, with the row before and after read in place, typed with `get` as a query's columns are; TOASTed values left unchanged are told apart from NULL), `Truncate`, logical messages and `Commit`, whose position is what to save and `ack`. Values come in binary on PostgreSQL 14 and later. Status is reported on an interval and on request; a server silent past the server timeout ends the stream. Once each table is seen, a change allocates nothing |
| **More** | `LISTEN`/`NOTIFY` with `wait_for_notification`, notices, `CancelToken`, `check_conn` (no round trip), a pool (`Pool`) whose borrow and return never allocate |
| **Errors** | `DbError` with the SQLSTATE and every field the server sends; a connection string that does not parse is never quoted, since it may hold a password |

### Performance

On the workloads of caduceus's `benchmarks/driver_test.go`, one connection,
one caller, PostgreSQL 16 on the same 4-core machine. Client CPU is the
process's own user and system time per operation: the driver's cost,
without the server's. Medians of three rounds, blocking and on kinetio;
details in [BENCHMARKS.md](BENCHMARKS.md).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 45.3 µs | **36.0 µs** | 40.0 µs | 28.7 µs | **14.2 µs** (−51%) | 16.2 µs | 1 / **0** |
| Rows100 | 114.9 µs | **99.5 µs** | 101.2 µs | 51.9 µs | **23.6 µs** (−55%) | 25.1 µs | 105 / **0** |
| Transaction | 99.7 µs | **85.3 µs** | 86.6 µs | 56.5 µs | **28.7 µs** (−49%) | 29.8 µs | 1 / **0** |
| TransactionBatch10 | 127.0 µs | **118.9 µs** | | 64.6 µs | **33.1 µs** (−49%) | | 2 / **0** |
| Batch10 | 62.4 µs | 54.5 µs | **54.0 µs** | 35.1 µs | 16.3 µs | **16.2 µs** (−54%) | 2 / **0** |
| Copy1000 | 1.38 ms | **1.32 ms** | | 158.5 µs | **62.0 µs** (−61%) | | 2 / **0** |
| Insert1000InTransaction | 2.21 ms | **2.10 ms** | | 381.1 µs | **140.9 µs** (−63%) | | 2 / **0** |

Throughput comes from sending many statements per round trip, since the
round trip, not the driver, is most of a single query's time. A hundred
`SELECT $1::int8 + 1` (`Pipeline100` in [BENCHMARKS.md](BENCHMARKS.md)):

| 100 queries | wall | client CPU | per query |
| :--- | ---: | ---: | ---: |
| caduceus, `QueryRow` one after another | 5.07 ms | 3.23 ms | 50.7 µs |
| pgx, `SendBatch` | 356.0 µs | 269.7 µs | 3.6 µs |
| caduceus, `SendBatch` | 195.5 µs | 73.4 µs | 2.0 µs |
| **dbio, `batch`** | **179.8 µs** | **26.2 µs** | **1.8 µs** |
| caduceus, `SendPipeline` | 1.39 ms | 944.7 µs | 13.9 µs |
| **dbio, `pipeline`** | 1.52 ms | **425.2 µs** | 15.2 µs |

A batch of a hundred costs 28 times less wall time per query than a hundred
queries one at a time with caduceus, and 120 times less client CPU. A
pipeline pays a ReadyForQuery, and a server flush, for every statement: that
is its price for keeping failures apart.

Once warm, every one of these operations allocates nothing: not the
statement, not its parameters, not its rows (`&str` and `&[u8]` borrow the
read buffer), not a transaction, a batch, a pipeline or a COPY. `tests/alloc.rs` holds
the driver to that with a counting allocator.

## MySQL and MariaDB

| | |
| :--- | :--- |
| **Connect** | `mysql://` URLs or Go-style DSNs (`user:pass@tcp(host:3306)/db?...`), TCP or Unix socket, connect and I/O timeouts. `caching_sha2_password` (fast and full login; without TLS, by the server's RSA key only when you give it or allow asking for it), `mysql_native_password`, `sha256_password`, `mysql_clear_password` (only when allowed, and only over TLS or a Unix socket), MariaDB's `client_ed25519` and `parsec`, auth switch. Connection attributes (`_client_name` and the rest, plus your own, such as `program_name`). The compressed protocol, zlib (`compress=true`) or zstd (`compress=zstd`, `compression-algorithms`, `zstd-compression-level`; MySQL 8.0.18 and newer, zlib elsewhere): the server's replies read into buffers kept between statements, both decoders written in `dbio-core`. TLS with the `tls` feature: `ssl-mode` `disabled`, `preferred`, `required`, `verify_ca`, `verify_identity`, `ssl-ca`, client certificates |
| **Statements** | the same API as PostgreSQL: `execute`, `query` (streamed), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, tuples or `&[&dyn ToSql]`. A statement with parameters is prepared once (on MariaDB, its result columns are sent again only when they change), cached by its SQL (LRU, 64 by default) and run with `COM_STMT_EXECUTE`, binary rows; one without goes as a text query. A statement the server lost is prepared again and retried once. `prepare` / `close_statement` for statements kept apart from the cache; on those, `send_long_data` streams a large parameter in pieces ahead of the execute (`LongData` in its place), and `open_cursor` / `fetch` read a result through a server-side cursor a batch at a time while the connection runs other statements. Payloads over 16 MiB are split and joined both ways |
| **Transactions** | `transaction`, `transaction_with` (isolation, read-only, consistent snapshot), savepoints, `transaction_fn`. `BEGIN` goes out in the same write as the first statement. A dropped transaction is rolled back at once |
| **Batch** | any number of statements in one write and one round trip; each runs on its own, so wrap them in a transaction to commit them together (`pipeline()` is the same, by PostgreSQL's name). A batch of any size goes out in 32 KiB windows as its replies are read, so it never deadlocks on full socket buffers |
| **Types** | integers signed and unsigned (checked narrowing), floats, `DECIMAL` (exact text or `f64`), strings, `JSON`, `ENUM`, `SET`, binary strings and BLOBs, `DATETIME`/`TIMESTAMP`/`DATE`/`TIME` (as MySQL holds them, zero dates included, or `SystemTime`/`Duration`), `BIT`, spatial values (`Geometry` read in place as SRID and WKB, `GeometryBuf`), `VECTOR` (MySQL 9, MariaDB 11.7: `Vector`, or `VectorRef` read in place), `Option` for NULL; both the text and the binary protocol |
| **Change data capture** | the binary log, read as a replica: `binlog_status`, then `binlog_stream` from now, a saved `file:offset`, a GTID set (MySQL's `uuid:1-5` or MariaDB's `0-1-100`) or the oldest log, blocking or ending at the end of the log. A `BinlogStream` yields `Begin`, `Table`, `Rows` (insert, update, delete, every row with its image before and after read in place, typed with `get` by name or place: integers signed and unsigned, `DECIMAL`, floats, strings, binary, dates and times, `ENUM`/`SET` with their labels, `BIT`, MySQL's binary `JSON` printed as text, geometry and vectors as bytes), `Query` (DDL) and `Commit`, whose position and GTID set are what to save. CRC32 checksums are checked; heartbeats keep an idle stream alive and a server silent past the server timeout ends it. Column names come from the log under `binlog_row_metadata = FULL`, else from `information_schema` once per table. Once each table is mapped, a change allocates nothing |
| **More** | `last_insert_id`, `affected_rows`, `warnings`, multiple result sets (`CALL`), `ping`, `reset` (`COM_RESET_CONNECTION`), `CancelToken` (`KILL QUERY`), `check_conn`, `load_data_local` (`LOAD DATA LOCAL INFILE` from any `Read`, whatever file the statement names; a server asking for a file at any other time gets nothing), a pool |

### Performance

On the workloads of caduceus's `benchmarks/mysql_test.go`, one connection,
one caller, MariaDB 10.11 on the same 4-core machine. Medians of three
rounds; details in [BENCHMARKS.md](BENCHMARKS.md).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 53.8 µs | 49.3 µs | **46.1 µs** | 28.7 µs | 15.0 µs | **14.4 µs** (−50%) | 2 / **1** (the caller's `String`) |
| Rows10 | 63.9 µs | **54.4 µs** | 57.7 µs | 33.4 µs | **14.7 µs** (−56%) | 16.5 µs | 11 / **0** |
| Rows1000Binary | 365.0 µs | 335.8 µs | **302.6 µs** | 143.3 µs | **76.6 µs** (−47%) | 79.8 µs | 1001 / **0** |
| Rows1000Text | 555.4 µs | 500.3 µs | **454.0 µs** | 177.2 µs | **89.6 µs** (−49%) | 90.7 µs | 1015 / **0** |
| Exec | 105.1 µs | 107.8 µs | **101.9 µs** | 34.8 µs | 16.4 µs | **16.3 µs** (−53%) | 1 / **0** |
| Transaction | 226.5 µs | 241.3 µs | **195.5 µs** | 105.5 µs | 54.6 µs | **47.1 µs** (−55%) | 4 / **0** |

## SQL Server and Azure SQL

| | |
| :--- | :--- |
| **Connect** | `sqlserver://` URLs or ADO.NET strings (`Server=tcp:host,1433;User ID=...;Initial Catalog=...`), named instances (`host\\instance`, `/instance` in a URL), whose port comes from the SQL Browser service (UDP 1434) when none is given, connect and I/O timeouts (a statement that outlasts the I/O timeout is cancelled with an ATTENTION and the connection kept; a transaction open then is rolled back), packet size. TDS 7.4, Azure SQL's gateway redirect followed (the routing ENVCHANGE at login), SQL Server login, Microsoft Entra ID (Azure AD) access tokens (`Config::access_token`, as ADO.NET's `SqlConnection.AccessToken`: FEDAUTHREQUIRED at PRELOGIN, the token in LOGIN7's FEDAUTH feature, over TLS only), and integrated security (Kerberos) with the `gssapi` feature: `Integrated Security=true` (or `Trusted_Connection`), the ticket from `kinit` or, on Windows, the logged-on user, `ServerSPN` (default `MSSQLSvc/host:port`). TLS with the `tls` feature: `encrypt=false` (the login alone, as ADO.NET), `true` or `strict` (everything, the certificate verified), `disable`; `TrustServerCertificate`, `certificate` |
| **Statements** | the same API as PostgreSQL and MySQL: `execute`, `query` (streamed), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, tuples or `&[&dyn ToSql]`, parameters `@p1`, `@p2`, ... A statement with parameters is prepared once with `sp_prepexec`, cached by its SQL and its parameters' types (LRU, 64 by default) and run with `sp_execute` on its handle; one without goes as a SQL batch. A handle the server lost is prepared again and retried once. Multiple result sets with `next_result` |
| **Transactions** | `transaction`, `transaction_with` (every isolation level, `SNAPSHOT` included, put back to `READ COMMITTED` after), savepoints for nested ones. `BEGIN TRANSACTION` rides at the head of the first statement when that is a SQL batch; a transaction committed before any statement ran sends nothing. A dropped transaction is rolled back at once; one the server rolled back on its own gives `TxAborted` |
| **Batch** | any number of statements as RPC calls in one request and one round trip, in 32 KiB windows; each runs on its own, so wrap them in a transaction to commit them together (`pipeline()` is the same). SQL Server reads one request at a time, so windows follow one another |
| **Types** | integers (checked narrowing), `bit`, `real`/`float`, `decimal`/`numeric`/`money` (exact `Decimal`, `f64`, or an integer), `char`/`varchar` (UTF-8 collations and the Windows code pages 874 and 1250–1258, read through fixed tables with no allocation), `nchar`/`nvarchar`/`ntext`/`xml` (UTF-16 converted to UTF-8 into a reused buffer, no allocation), `binary`/`varbinary`/`image`, `uniqueidentifier`, `date`, `time`, `datetime`/`smalldatetime`/`datetime2`, `datetimeoffset`, `sql_variant`, `(max)` values in chunks, `Option` for NULL; `geometry` and `geography` as `Spatial` (read in place; `write_wkt` gives the well-known text as `AsTextZM()` does, curves included) and `hierarchyid` as `HierarchyId` (`write_path`, `level`, `for_each_level`), other CLR types as bytes |
| **MARS** | `MultipleActiveResultSets=true` (or `Config::mars`): `conn.mars_session()` opens another session on the same connection, a `Conn` of its own, to run statements on while another session is in the middle of its rows; sessions can go to other threads. The Session Multiplexing Protocol (SMP) as ADO.NET speaks it: one frame per TDS packet, the server's window kept to and ours raised as replies are read; whichever session reads the socket hands the others their frames. Dropping a session sends its FIN; the socket closes with the last. Once warm, statements on sessions allocate nothing |
| **Always Encrypted** | the `always-encrypted` feature: `Config::key_store_provider(name, provider)` (or `Column Encryption Setting=Enabled` and a provider), with `ae::RsaKeyStore` for column master keys held as RSA keys (PEM, PKCS#8 or PKCS#1) or any `ae::KeyStoreProvider` of your own (a cloud key vault). Column encryption keys are unwrapped once per connection (RSA-OAEP, the signature checked); values are decrypted in place as rows are read (AEAD_AES_256_CBC_HMAC_SHA256, the tag checked in constant time) and parameters sealed as `sp_describe_parameter_encryption` says, once per statement and connection, deterministic or randomized. An encrypted column takes a parameter of its exact type only, as ADO.NET's `SqlParameter.Size` and `Precision`: `Typed::new(&v, "decimal(10,2)")`, with `.collation(c)` for `char` and `varchar`. A key that cannot be had fails the values read with it, and the connection stays usable. Once warm, encrypted statements allocate nothing |
| **Table-valued parameters** | `TableValue::new("dbo.LineType", &rows)` as a parameter, rows of tuples: one round trip for a whole table, declared `READONLY`. Each column is sent in its values' type (strings as `nvarchar(max)`, decimals at the rows' largest scale) and the server converts it to the table type's; an empty table goes as the parameter's default. Encoded in the statement's own buffers: no allocation once warm |
| **Bulk copy** | `bulk_insert(table, columns)` (`INSERT BULK`, as `SqlBulkCopy` and bcp): rows added with `send` go out in whole packets as they fill, so a load of any size holds a few packets; `finish` returns the rows copied, and a load dropped unfinished is abandoned with nothing kept. The table's columns are read first and each value written in its column's own type: integers into any numeric column they fit, decimals rounded to the column's scale, dates and times at its precision, text into its collation's code page. `BulkOptions`: `TABLOCK`, `CHECK_CONSTRAINTS`, `FIRE_TRIGGERS`, `KEEP_NULLS`. Once warm, a load allocates nothing |
| **Change data capture** | SQL Server's own CDC tables, read from the client: `cdc_stream` follows every capture instance in the database (or the ones named), from now, a saved LSN or the oldest change kept. A `CdcStream` yields `Change` (insert, update with its row before and after, delete, each read in place and typed with `get` as a query's columns are, with the table, its key columns, the LSN and the commit time), `Ddl` (from `cdc.ddl_history`) and `Commit`, whose LSN is what to save. Instances are merged in commit order and new ones are picked up as they appear. Between empty polls the client waits on the server (`WAITFOR DELAY`), so a poll costs one round trip and no timer; `next_timeout` bounds a wait. Needs CDC on the database and its tables (`sys.sp_cdc_enable_db`, `sys.sp_cdc_enable_table`) and SQL Server Agent running. Once warm, a change allocates nothing |
| **More** | `affected_rows`, `ping`, `reset` (the reset-connection flag, on an empty request), `CancelToken` (an ATTENTION from another thread on the blocking API, when what follows the login is not encrypted; the statement fails with `Error::Cancelled` and the connection stays usable), `check_conn`, server messages as `DbError` with number, state, class, procedure and line, a pool |

### Performance

On the workloads of caduceus's `benchmarks/mssql_test.go`, one connection,
one caller, SQL Server 2022 on the same 4-core machine. Medians of three
rounds; details in [BENCHMARKS.md](BENCHMARKS.md).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 162.9 µs | **147.0 µs** | 152.0 µs | 38.6 µs | **16.3 µs** (−58%) | 17.6 µs | 2 / **1** (the caller's `String`) |
| Rows10 | 148.5 µs | 149.0 µs | 149.2 µs | 35.4 µs | **17.2 µs** (−51%) | 18.4 µs | 11 / **0** |
| Rows1000Batch | 517.4 µs | **395.7 µs** | 408.4 µs | 155.5 µs | **117.1 µs** (−25%) | 117.8 µs | 1001 / **0** |
| Rows1000RPC | 714.4 µs | **387.0 µs** | 398.5 µs | 183.9 µs | **117.2 µs** (−36%) | 119.6 µs | 1001 / **0** |
| Exec | 380.1 µs | 382.4 µs | **330.9 µs** | 41.7 µs | 18.0 µs | **17.5 µs** (−58%) | 2 / **0** |
| Transaction | 1035.2 µs | 859.3 µs | **785.2 µs** | 170.2 µs | 66.7 µs | **65.2 µs** (−62%) | 6 / **0** |

## Safety

No `unsafe` code (`#![forbid(unsafe_code)]`). Every length the server sends
is checked before it is used, and no count it sends sizes an allocation the
bytes could not fill: a broken or hostile server gets an error, not a panic
or an out-of-memory. Messages are capped before login (1 MiB for
PostgreSQL, 64 KiB for MySQL and SQL Server) and at 1 GiB after, and the read buffer grows
as bytes arrive, not to the length a message claims.

Library code denies `unwrap`, `expect`, `panic!`, `unreachable!` and
unchecked indexing (`clippy::indexing_slicing`). Each driver's
`tests/fuzz.rs` runs it against a fake server that sends corrupted logins
and replies: bit flips, truncation, forged lengths, junk, silence. Every
case must end in an error, never a panic, within a bound. Connecting times
out after 10 seconds by default, and every other wait can be bounded with
an I/O timeout.

## Adding a driver

A driver touches nothing outside its own folder and its own CI workflow,
so driver pull requests merge in any order without conflicts:

- `crates/dbio-<name>/`: the crate (the workspace takes every crate under
  `crates/`), its `README.md` (what it supports, its benchmark, what is
  still to come), its tests (`live.rs`, `kinetio.rs`, `alloc.rs`,
  `fuzz.rs`) and its benchmark, `examples/bench.rs`, on the shared timing
  loop and counting allocator of `dbio-bench-harness` (`bench/harness`).
  Run it with `cargo run --release -p dbio-<name> --example bench`.
- `.github/workflows/<name>.yml`: its servers and its test runs, with the
  blocking API alone (`--no-default-features`) and with all features.
  `ci.yml` builds, lints and tests the whole workspace as well, where a
  driver's live tests skip without its URL.

`Cargo.lock`, the top-level documents and the `dbio` facade change in a
pull request of their own, once a driver has landed.

## Licence

MIT
