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
| [`dbio-redis`](crates/dbio-redis) | Redis and Valkey |
| [`dbio-core`](crates/dbio-core) | what every driver shares: encoding buffers, a statement-cache hasher, connection pools, the transports (std sockets and kinetio) and their TLS |
| [`dbio`](crates/dbio) | re-exports the drivers behind features |

More drivers follow caduceus's: SQL Server, Oracle, ClickHouse, MongoDB,
Cassandra and the rest. See [ROADMAP.md](ROADMAP.md).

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

## Blocking or async, one protocol implementation

Each driver's protocol is written once, as async code generic over its
transport. Two front ends run it, with the same methods:

- **Blocking** (`dbio_postgres::Conn`, `dbio_mysql::Conn`, `dbio_redis::Conn`): std sockets,
  each call runs to completion on the calling thread.
- **Async on [kinetio](https://github.com/gsoultan/kinetio)** (feature
  `kinetio`, on by default; Linux, macOS and Windows): `dbio_postgres::kinetio::Conn`,
  `dbio_mysql::kinetio::Conn`, `dbio_redis::kinetio::Conn`, and a per-core pool. kinetio is a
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
| **Connect** | URL or key=value strings, `PG*` environment variables, several hosts tried in order, Unix sockets, connect and I/O timeouts. SCRAM-SHA-256 (the server's signature verified, its iteration count bounded), MD5 and cleartext. TLS with the `tls` feature (rustls): `sslmode` `disable`, `prefer`, `require`, `verify-ca`, `verify-full`, `sslrootcert`, client certificates |
| **Statements** | `execute`, `query` (rows streamed from the socket, one at a time), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`; parameters as tuples (no dynamic dispatch) or `&[&dyn ToSql]`; always bound on the server. `batch_execute` for scripts |
| **Statement cache** | an LRU of server-side prepared statements keyed by SQL, 64 by default; a statement seen before is one round trip. A stale one (after `DISCARD ALL`, or a table change under `SELECT *`) is re-prepared and retried once when that cannot run anything twice. Capacity 0 keeps nothing on the server, for a pooler in transaction mode, and is still one round trip. `prepare` / `deallocate` for statements kept apart from the cache |
| **Transactions** | `transaction`, `transaction_with` (isolation, read-only, deferrable), savepoints for nested ones, `transaction_fn`. `BEGIN` is sent with the first statement in the same Sync, so it costs no round trip and a refused `BEGIN` takes the statement down with it. A dropped transaction is rolled back at once, never left idle holding locks |
| **Batch** | any number of statements in one write and one round trip, one implicit transaction: all or none. A batch of any size goes out in 32 KiB windows as its replies are read, so it never deadlocks on full socket buffers |
| **Pipeline** | `pipeline()`: a batch whose statements each run on their own, as caduceus's `SendPipeline`: a failure affects only its own statement. Inside a transaction they all belong to it |
| **COPY** | `copy_in_rows` (binary, values converted to the columns' types), `copy_in` with `write_row` or `write_raw` in any format, `copy_out` to any `Write`. The COPY statement travels with the first chunk of data |
| **Types** | bool, int2/4/8, oid, float4/8, numeric (as an exactly rounded `f64`, or exact text), text types, json/jsonb, bytea, uuid (as `Uuid` or `[u8; 16]`), timestamp/timestamptz/date (as PostgreSQL holds them, or `SystemTime`), one-dimensional arrays, `Option` for NULL; any other type as its text |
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
| **Connect** | `mysql://` URLs or Go-style DSNs (`user:pass@tcp(host:3306)/db?...`), TCP or Unix socket, connect and I/O timeouts. `caching_sha2_password` (fast and full login; without TLS, by the server's RSA key only when you give it or allow asking for it), `mysql_native_password`, `sha256_password`, `mysql_clear_password` (only when allowed, and only over TLS or a Unix socket), auth switch. TLS with the `tls` feature: `ssl-mode` `disabled`, `preferred`, `required`, `verify_ca`, `verify_identity`, `ssl-ca`, client certificates |
| **Statements** | the same API as PostgreSQL: `execute`, `query` (streamed), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, tuples or `&[&dyn ToSql]`. A statement with parameters is prepared once, cached by its SQL (LRU, 64 by default) and run with `COM_STMT_EXECUTE`, binary rows; one without goes as a text query. A statement the server lost is prepared again and retried once. `prepare` / `close_statement` for statements kept apart from the cache. Payloads over 16 MiB are split and joined both ways |
| **Transactions** | `transaction`, `transaction_with` (isolation, read-only, consistent snapshot), savepoints, `transaction_fn`. `BEGIN` goes out in the same write as the first statement. A dropped transaction is rolled back at once |
| **Batch** | any number of statements in one write and one round trip; each runs on its own, so wrap them in a transaction to commit them together (`pipeline()` is the same, by PostgreSQL's name). A batch of any size goes out in 32 KiB windows as its replies are read, so it never deadlocks on full socket buffers |
| **Types** | integers signed and unsigned (checked narrowing), floats, `DECIMAL` (exact text or `f64`), strings, `JSON`, `ENUM`, `SET`, binary strings and BLOBs, `DATETIME`/`TIMESTAMP`/`DATE`/`TIME` (as MySQL holds them, zero dates included, or `SystemTime`/`Duration`), `BIT`, `Option` for NULL; both the text and the binary protocol |
| **More** | `last_insert_id`, `affected_rows`, `warnings`, multiple result sets (`CALL`), `ping`, `reset` (`COM_RESET_CONNECTION`), `CancelToken` (`KILL QUERY`), `check_conn`, a pool |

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

## Redis and Valkey

| | |
| :--- | :--- |
| **Connect** | `redis://`, `rediss://` (TLS with the `tls` feature: verified, `tls=verify_ca` or `tls=insecure`, a CA file, client certificates) and `unix://` URLs; ACL user and password, database, client name, connect and I/O timeouts. RESP3 through `HELLO 3`, with the login and `SELECT` in one write; RESP2 on request or with a server older than Redis 6 |
| **Commands** | `cmd` runs any command: arguments as tuples, slices or `Vec`s of strings, bytes and numbers, with no dynamic dispatch (`("MGET", &keys[..])` expands the keys in place); the reply converted to what you ask for, `&str`, `&[u8]` and `Reply` borrowed from the read buffer, `String`, `Vec<T>`, `HashMap`, tuples, numbers and `Option` owned. `get`, `set`, `set_ex`, `del`, `exists`, `incr`, `expire`, `publish`, `ping` for the common ones. A value of 64 KiB or more is sent from where it lies, not copied |
| **Replies** | every RESP3 type (maps, sets, doubles, booleans, big numbers, verbatim strings, attributes, pushes) and RESP2's, read in place: `Reply` walks arrays and maps, `pairs()` reads RESP3 maps and RESP2's flat arrays alike |
| **Pipelines** | `pipeline()`: any number of commands in one write and one round trip, replies read in order, an error reply failing only its own command. `transaction()`: the same between `MULTI` and `EXEC`, all or none (`TxAborted` on a refused command or a changed `WATCH`ed key) |
| **Pub/sub** | `subscriber()`: `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` and their opposites, messages read in place, `recv_timeout` that leaves the connection as it was; dropped, it unsubscribes (RESP3) |
| **More** | `check_conn` (no round trip), a pool (`Pool`, and one per core on kinetio) that settles replies or a subscriber dropped half-way before lending a connection again |

### Performance

On the workloads of caduceus's `benchmarks/redis_test.go`, one connection,
one caller, RESP3, Redis 8.12 on the same 4-core machine. Medians of three
rounds, run alternately with caduceus; details in [BENCHMARKS.md](BENCHMARKS.md).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 74.9 µs | **68.0 µs** | 71.4 µs | 31.4 µs | **14.2 µs** (−55%) | 15.5 µs | 1 / **0** |
| Set | 82.2 µs | **68.1 µs** | 74.1 µs | 34.8 µs | **14.2 µs** (−59%) | 16.1 µs | 0 / **0** |
| Get16K | 78.3 µs | **66.2 µs** | 76.5 µs | 38.8 µs | **14.3 µs** (−63%) | 17.0 µs | 1 / **0** |
| Get256K | 211.1 µs | **172.1 µs** | 186.1 µs | 204.6 µs | **45.2 µs** (−78%) | 61.4 µs | 1 / **0** |
| Get1M | 684.7 µs | **533.9 µs** | 537.9 µs | 721.4 µs | **171.6 µs** (−76%) | 218.3 µs | 1 / **0** |
| Set256K | 177.9 µs | **130.4 µs** | 132.3 µs | 76.8 µs | **45.3 µs** (−41%) | 55.7 µs | 0 / **0** |
| Set1M | 566.4 µs | **520.7 µs** | 563.8 µs | 212.6 µs | **137.4 µs** (−35%) | 181.8 µs | 0 / **0** |
| Pipeline100 | 145.6 µs | **125.3 µs** | 135.6 µs | 53.7 µs | **22.4 µs** (−58%) | 25.7 µs | 1 / **0** |
| MGet100 | 119.5 µs | **88.8 µs** | 97.1 µs | 59.5 µs | **18.2 µs** (−69%) | 20.6 µs | 2 / **0** |
| HGetAll50 | 90.0 µs | 77.2 µs | **75.5 µs** | 45.7 µs | **17.4 µs** (−62%) | 17.7 µs | 5 / **0** |

## Safety

No `unsafe` code (`#![forbid(unsafe_code)]`). Every length the server sends
is checked before it is used, and no count it sends sizes an allocation the
bytes could not fill: a broken or hostile server gets an error, not a panic
or an out-of-memory. Messages are capped before login (1 MiB for
PostgreSQL, 64 KiB for MySQL) and at 1 GiB after, and the read buffer grows
as bytes arrive, not to the length a message claims.

Library code denies `unwrap`, `expect`, `panic!`, `unreachable!` and
unchecked indexing (`clippy::indexing_slicing`). Each driver's
`tests/fuzz.rs` runs it against a fake server that sends corrupted logins
and replies: bit flips, truncation, forged lengths, junk, silence. Every
case must end in an error, never a panic, within a bound. Redis replies are
held to RESP's own limits: 512 MiB strings, 2^24 elements, 64 levels of
nesting, 64 KiB lines, 1 GiB a reply by default. Connecting times
out after 10 seconds by default, and every other wait can be bounded with
an I/O timeout.

## Licence

MIT
