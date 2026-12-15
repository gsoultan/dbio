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
| [`dbio-core`](crates/dbio-core) | what every driver shares: encoding buffers, a statement-cache hasher, a connection pool, the socket and its TLS |
| [`dbio`](crates/dbio) | re-exports the drivers behind features |

More drivers follow caduceus's: SQL Server, ClickHouse, Redis, MongoDB,
Cassandra, Oracle and the rest. See [ROADMAP.md](ROADMAP.md).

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

## PostgreSQL

| | |
| :--- | :--- |
| **Connect** | URL or key=value strings, `PG*` environment variables, several hosts tried in order, Unix sockets, connect and I/O timeouts. SCRAM-SHA-256 (the server's signature verified, its iteration count bounded), MD5 and cleartext. TLS with the `tls` feature (rustls): `sslmode` `disable`, `prefer`, `require`, `verify-ca`, `verify-full`, `sslrootcert`, client certificates |
| **Statements** | `execute`, `query` (rows streamed from the socket, one at a time), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`; parameters as tuples (no dynamic dispatch) or `&[&dyn ToSql]`; always bound on the server. `batch_execute` for scripts |
| **Statement cache** | an LRU of server-side prepared statements keyed by SQL, 64 by default; a statement seen before is one round trip. A stale one (after `DISCARD ALL`, or a table change under `SELECT *`) is re-prepared and retried once when that cannot run anything twice. Capacity 0 keeps nothing on the server, for a pooler in transaction mode, and is still one round trip. `prepare` / `deallocate` for statements kept apart from the cache |
| **Transactions** | `transaction`, `transaction_with` (isolation, read-only, deferrable), savepoints for nested ones, `transaction_fn`. `BEGIN` is sent with the first statement in the same Sync, so it costs no round trip and a refused `BEGIN` takes the statement down with it. A dropped transaction is rolled back at once, never left idle holding locks |
| **Batch** | any number of statements in one write and one round trip, one implicit transaction: all or none |
| **COPY** | `copy_in_rows` (binary, values converted to the columns' types), `copy_in` with `write_row` or `write_raw` in any format, `copy_out` to any `Write`. The COPY statement travels with the first chunk of data |
| **Types** | bool, int2/4/8, oid, float4/8, numeric (as an exactly rounded `f64`, or exact text), text types, json/jsonb, bytea, uuid, timestamp/timestamptz/date (as PostgreSQL holds them, or `SystemTime`, or `chrono` with the feature), one-dimensional arrays, `Option` for NULL; any other type as its text |
| **More** | `LISTEN`/`NOTIFY` with `wait_for_notification`, notices, `CancelToken`, `check_conn` (no round trip), a pool (`Pool`) whose borrow and return never allocate |
| **Errors** | `DbError` with the SQLSTATE and every field the server sends; a connection string that does not parse is never quoted, since it may hold a password |

### Performance

On the workloads of caduceus's `benchmarks/driver_test.go`, one connection,
one caller, PostgreSQL 16 on the same 4-core machine. Client CPU is the
process's own user and system time per operation, from `getrusage`: the
driver's cost, without the server's. Medians of three runs; details in
[BENCHMARKS.md](BENCHMARKS.md).

| workload | caduceus wall | dbio wall | caduceus CPU | dbio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 41.9 µs | **40.2 µs** | 28.8 µs | **15.8 µs** | 1 / **0** |
| Rows100 | 118.0 µs | **109.9 µs** | 54.1 µs | **25.5 µs** | 105 / **0** |
| Transaction | 113.1 µs | **90.8 µs** | 70.8 µs | **30.3 µs** | 1 / **0** |
| TransactionBatch10 | 163.9 µs | **113.0 µs** | 94.3 µs | **31.5 µs** | 2 / **0** |
| Batch10 | 68.1 µs | **59.4 µs** | 39.8 µs | **16.8 µs** | 2 / **0** |
| Copy1000 | 1.40 ms | **1.30 ms** | 154.9 µs | **60.2 µs** | 2 / **0** |
| Insert1000InTransaction | 3.08 ms | **2.13 ms** | 418.9 µs | **136.7 µs** | 2 / **0** |



Once warm, every one of these operations allocates nothing: not the
statement, not its parameters, not its rows (`&str` and `&[u8]` borrow the
read buffer), not a transaction, a batch or a COPY. `tests/alloc.rs` holds
the driver to that with a counting allocator.

## MySQL and MariaDB

| | |
| :--- | :--- |
| **Connect** | `mysql://` URLs or Go-style DSNs (`user:pass@tcp(host:3306)/db?...`), TCP or Unix socket, connect and I/O timeouts. `caching_sha2_password` (fast and full login; without TLS, by the server's RSA key only when you give it or allow asking for it), `mysql_native_password`, `sha256_password`, `mysql_clear_password` (only when allowed, and only over TLS or a Unix socket), auth switch. TLS with the `tls` feature: `ssl-mode` `disabled`, `preferred`, `required`, `verify_ca`, `verify_identity`, `ssl-ca`, client certificates |
| **Statements** | the same API as PostgreSQL: `execute`, `query` (streamed), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, tuples or `&[&dyn ToSql]`. A statement with parameters is prepared once, cached by its SQL (LRU, 64 by default) and run with `COM_STMT_EXECUTE`, binary rows; one without goes as a text query. A statement the server lost is prepared again and retried once. `prepare` / `close_statement` for statements kept apart from the cache. Payloads over 16 MiB are split and joined both ways |
| **Transactions** | `transaction`, `transaction_with` (isolation, read-only, consistent snapshot), savepoints, `transaction_fn`. `BEGIN` goes out in the same write as the first statement. A dropped transaction is rolled back at once |
| **Batch** | any number of statements in one write and one round trip; each runs on its own, so wrap them in a transaction to commit them together |
| **Types** | integers signed and unsigned (checked narrowing), floats, `DECIMAL` (exact text or `f64`), strings, `JSON`, `ENUM`, `SET`, binary strings and BLOBs, `DATETIME`/`TIMESTAMP`/`DATE`/`TIME` (as MySQL holds them, zero dates included, or `SystemTime`/`Duration`, or `chrono`), `BIT`, `Option` for NULL; both the text and the binary protocol |
| **More** | `last_insert_id`, `affected_rows`, `warnings`, multiple result sets (`CALL`), `ping`, `reset` (`COM_RESET_CONNECTION`), `CancelToken` (`KILL QUERY`), `check_conn`, a pool |

### Performance

On the workloads of caduceus's `benchmarks/mysql_test.go`, one connection,
one caller, MariaDB 10.11 on the same 4-core machine. Medians of three
interleaved runs; details in [BENCHMARKS.md](BENCHMARKS.md).

| workload | caduceus wall | dbio wall | caduceus CPU | dbio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 64.8 µs | **55.2 µs** | 35.8 µs | **16.8 µs** | 2 / **1** (the caller's `String`) |
| Rows10 | 76.5 µs | **62.6 µs** | 39.5 µs | **17.0 µs** | 11 / **0** |
| Rows1000Binary | 607.7 µs | **436.2 µs** | 236.3 µs | **94.2 µs** | 1001 / **0** |
| Rows1000Text | 864.0 µs | **693.8 µs** | 272.4 µs | **124.1 µs** | 1015 / **0** |
| Exec | 145.2 µs | **119.3 µs** | 55.8 µs | **17.5 µs** | 1 / **0** |
| Transaction | 317.0 µs | **287.4 µs** | 145.2 µs | **59.2 µs** | 4 / **0** |

## Safety

No `unsafe` code (`#![forbid(unsafe_code)]`). Every length the server sends
is checked before it is used, and no count it sends sizes an allocation the
bytes could not fill: a broken or hostile server gets an error, not a panic
or an out-of-memory. Messages are capped before login (1 MiB for
PostgreSQL, 64 KiB for MySQL) and at 1 GiB after.

## Licence

MIT
