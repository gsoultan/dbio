# dbio-oracle

Oracle Database, with no Oracle client installed, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

| | |
| :--- | :--- |
| **Connect** | `oracle://user:pass@host:1521/service` URLs (`?sid=` for a SID), the listener's redirects followed, connect and I/O timeouts. O5LOGON with the 11g and 12c password verifiers, the password never sent in clear; `role=sysdba` or `sysoper`. Database Resident Connection Pooling: `server=pooled` (or `Config::drcp`), `pool_connection_class`, `pool_purity` (`new`, the default, or `self`); `release_session` hands the session back to the server's pool while the connection stays open (its cursors closed first), as the blocking pool does when a connection comes back, and closing ends it there. Native network encryption and checksums (`native_encryption`, `native_checksum`: `rejected`, `accepted` (the default), `requested`, `required`, as `SQLNET.ENCRYPTION_CLIENT` and `SQLNET.CRYPTO_CHECKSUM_CLIENT`): AES-256, -192 or -128 and a keyed SHA-256, -384 or -512 checksum on every packet, keyed by a Diffie-Hellman exchange; sealed in place, nothing allocated per packet. Kerberos logons with the `gssapi` feature (`auth=kerberos`, or `Config::kerberos`; no user or password in the URL): the ticket for the server's `service/host` principal comes from the credential cache, through the system's Kerberos library, the server's reply proves it in turn, and the user is the one `IDENTIFIED EXTERNALLY` as the client's principal. The session's time zone is UTC. TLS with the `tls` feature (`tls=verify`, `verify-ca`, `insecure`, `tls_ca`, `tls_server_name`) for a listener's TCPS port |
| **Statements** | the same API as the other drivers: `execute`, `query` (streamed, `prefetch_rows` at a time, 256 by default), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, tuples or `&[&dyn ToSql]` bound by position (`:1`, `:name`). A statement is parsed once and its cursor cached by its SQL and its parameters' types (LRU, 64 by default); after that a query runs again on its cursor with its first rows in the same round trip, and a change with its commit in the same request. A cursor the server lost, or whose table changed, is parsed again and the statement retried once. After an error other than a constraint's, the cursor is let go of and the next run parses the statement afresh. Cursors let go of are closed with the next request, not in a round trip of their own. PL/SQL blocks run with IN, OUT (`Out::<T>::new()`) and IN OUT binds: `call` returns the OUT and IN OUT values as a row, in bind order, with nothing allocated. A REF CURSOR OUT bind (`Out::<RefCursor>::new()`) and the implicit results of `DBMS_SQL.RETURN_RESULT` (`implicit_results`) are read with `cursor_rows`, streamed and fetched like any query; cursors not read are closed with the next request. `execute_many` runs a DML statement or block for many rows in one round trip (array DML), all or nothing outside a transaction; `execute_many_with_errors` runs every row and returns those that failed (batch errors) |
| **Transactions** | `transaction`, `transaction_with` (`SERIALIZABLE`, `READ ONLY`), savepoints, `transaction_fn`. Starting one sends nothing: outside a transaction each change commits in its own request, inside one nothing commits until `commit`. A dropped transaction is rolled back at once |
| **Types** | `NUMBER` as integers (checked narrowing), `f64`, `bool` or the exact `Number`; `BINARY_FLOAT`/`DOUBLE` (NaN and infinities too); `VARCHAR2`, `CHAR`, `NVARCHAR2`, `NCHAR`, `CLOB`, `NCLOB`, `LONG` as `&str` or `String` (database character sets AL32UTF8, UTF8, AL16UTF16, WE8MSWIN1252, WE8ISO8859P1, US7ASCII); `RAW`, `BLOB`, `LONG RAW` as bytes; `DATE`, `TIMESTAMP` as `Timestamp` or `SystemTime`, `TIMESTAMP WITH (LOCAL) TIME ZONE` as `TimestampTz`; `INTERVAL DAY TO SECOND` as `IntervalDs` or `Duration`, `INTERVAL YEAR TO MONTH`; `ROWID`, `UROWID`; native `JSON` (21c and later; its OSON image is written out as JSON text, read as `&str` or `String`), `BOOLEAN` and `VECTOR` (23ai; `Vector<Vec<f32 | f64 | i8>>`, `VectorRef` read in place, `Vector(&slice)` sent without a copy); `Option` for NULL. LOBs come whole, as values, in the same round trips as their rows; for LOBs larger than memory, `conn.lob(query, params)` keeps the locator of the first row's LOB and reads, writes and trims it a piece at a time (`len`, `chunk_size`, `read`, `write`, `write_str`, `trim`; offsets count bytes of a BLOB, characters of a CLOB or NCLOB; writes need the row locked, `SELECT ... FOR UPDATE` in a transaction). Object types and collections (`VARRAY`, nested tables) through `row.object(i)`: an `Object` with its attributes by name or its elements, nested objects and collections inside, every scalar type above, LOBs as their locators, `REF`s as bytes; `Display` writes it as JSON. Objects and collections bind as parameters too: `conn.object_type("name")` describes a type, `Object::new`, `Object::collection` and `Object::index_by` (PL/SQL associative arrays) build values of it, and `ObjectType::null()` binds NULL of it; an object read from a row binds back as it is. Each type is described once per connection from the data dictionary, with the types nested in it, the first statement that returns it running again once they are |
| **Change data capture** | `logminer_stream` reads committed changes with LogMiner a window of SCNs at a time (from now, an SCN, or a saved `restart:commit` position), every schema Oracle does not maintain or the `SCHEMA.TABLE` / `SCHEMA.*` named. Each transaction is handed on when it commits: `Change` (insert, update, delete, with the row before and after read in place from the redo SQL and typed on demand: text, `NUMBER` with its digits, floats, bytes, `DATE`/`TIMESTAMP`/`WITH TIME ZONE`, intervals, `UNISTR`, values stored as bytes under an older table definition), `Ddl` (and `TRUNCATE`), then `Commit` with the position to save. Rolled back transactions and changes undone to a savepoint never appear; a LOB written right after its row's insert is folded into it. On a pluggable database or a non-CDB; on a pluggable database without archiving, whose LogMiner cannot read a log that is no longer current until a checkpoint, the stream asks for one when a window crosses a log switch (`ALTER SYSTEM`, if the user has it). Between empty polls the client waits on the server (`DBMS_SESSION.SLEEP`). Once warm, a change allocates nothing |
| **More** | `affected_rows`, `server_version`, `ping`, `check_conn`, a pool, `clear_statement_cache` |

### Performance

On the workloads of caduceus/oracle (a table of `(id NUMBER(10) PRIMARY
KEY, name VARCHAR2(64), created TIMESTAMP(6), amount BINARY_DOUBLE)`, 1000
rows, 10 for Rows10), one connection, one caller, Oracle Database 23 Free
on the same 4-core machine. Medians of three rounds; details in
[BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 128.8 µs | **75.8 µs** | 82.0 µs | 47.6 µs | **14.9 µs** (−69%) | 16.8 µs | 43 / **1** (the caller's `String`) |
| Rows10 | 136.5 µs | **84.1 µs** | 87.7 µs | 50.6 µs | **17.0 µs** (−66%) | 18.4 µs | 197 / **0** |
| Rows1000 | 1.12 ms | **460.8 µs** | 475.0 µs | 871.8 µs | **149.2 µs** (−83%) | 157.3 µs | 17047 / **0** |
| Rows1000Arg | 1.14 ms | **469.2 µs** | 472.2 µs | 878.6 µs | **150.3 µs** (−83%) | 153.7 µs | 17050 / **0** |
| Exec | 240.5 µs | 200.5 µs | **194.7 µs** | 44.1 µs | **16.5 µs** (−63%) | 19.1 µs | 17 / **0** |
| Transaction | 514.6 µs | **390.3 µs** | 409.5 µs | 130.3 µs | **46.7 µs** (−64%) | 55.6 µs | 47 / **0** |

## Benchmarks

caduceus has no Oracle benchmark of its own; these are its oracle package's
`QueryRow`, `Query` and `Exec` on the fixture and workloads the other
drivers use: a table of `(id NUMBER(10) PRIMARY KEY, name VARCHAR2(64),
created TIMESTAMP(6), amount BINARY_DOUBLE)`, 1000 rows (10 for Rows10).

| workload | what |
| :--- | :--- |
| QueryRow | one row by primary key, every column decoded, `name` into a `String` as Go's `Scan` does |
| Rows10 | `WHERE id > :1` over 10 rows |
| Rows1000 | the 1000 rows with no parameter |
| Rows1000Arg | `WHERE id > :1` over 1000 rows |
| Exec | `UPDATE … SET amount = :1 WHERE id = :2`, committed |
| Transaction | a read, a write, `COMMIT` |

Oracle Database 23 Free (23.26) in a container on the same 4-core Linux
machine, over 127.0.0.1 without TLS. caduceus v0.3's `oracle.Conn` on Go
1.27.5 (`go test -bench BenchmarkOracle -benchtime 2s`, the harness below);
dbio-oracle from this repository, blocking and on kinetio
(`KINETIO_SPIN_US=0`). Both fetch 256 rows per round trip. In turn, three
rounds; each cell is the median.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 128.8 µs | **75.8 µs** | 82.0 µs | 47.6 µs | **14.9 µs** (−69%) | 16.8 µs | 43 / **1** (the caller's `String`) |
| Rows10 | 136.5 µs | **84.1 µs** | 87.7 µs | 50.6 µs | **17.0 µs** (−66%) | 18.4 µs | 197 / **0** |
| Rows1000 | 1.12 ms | **460.8 µs** | 475.0 µs | 871.8 µs | **149.2 µs** (−83%) | 157.3 µs | 17047 / **0** |
| Rows1000Arg | 1.14 ms | **469.2 µs** | 472.2 µs | 878.6 µs | **150.3 µs** (−83%) | 153.7 µs | 17050 / **0** |
| Exec | 240.5 µs | 200.5 µs | **194.7 µs** | 44.1 µs | **16.5 µs** (−63%) | 19.1 µs | 17 / **0** |
| Transaction | 514.6 µs | **390.3 µs** | 409.5 µs | 130.3 µs | **46.7 µs** (−64%) | 55.6 µs | 47 / **0** |

The wall time is mostly one round trip per statement for dbio: a query that
ran before goes out as a re-execute-and-fetch on its cached cursor and comes
back with its rows. caduceus keeps no cursors between statements, so each
one is parsed again and its cursor closed afterwards. Exec's wall time is
mostly the server's commit.

### Running it

    # dbio
    ORACLE_URL='oracle://user:pass@127.0.0.1:1521/FREEPDB1' \
        cargo run --release -p dbio-oracle --example bench Oracle

caduceus's side, `benchmarks/oracle_test.go` in its repository (not there
yet; this is the harness the numbers came from), with `processCPU` from its
`driver_test.go`:

```go
func BenchmarkOracle(b *testing.B) {
	c, err := oracle.Connect(b.Context(), os.Getenv("ORACLE_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close(context.Background())
	ctx := context.Background()
	fixture := func(n int) {
		c.Exec(ctx, "DROP TABLE IF EXISTS dbio_bench_customers PURGE")
		c.Exec(ctx, "CREATE TABLE dbio_bench_customers (id NUMBER(10) PRIMARY KEY, name VARCHAR2(64) NOT NULL, "+
			"created TIMESTAMP(6) NOT NULL, amount BINARY_DOUBLE NOT NULL)")
		c.Exec(ctx, fmt.Sprintf("INSERT INTO dbio_bench_customers SELECT level, 'customer-' || level, "+
			"TIMESTAMP '2026-01-02 03:04:05' + NUMTODSINTERVAL(level, 'SECOND'), level + 0.5 "+
			"FROM dual CONNECT BY level <= %d", n))
	}
	measure := func(name string, f func(b *testing.B)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			start := processCPU()
			f(b)
			b.ReportMetric(float64(processCPU()-start)/float64(b.N), "cpu-ns/op")
		})
	}
	const cols = "SELECT id, name, created, amount FROM dbio_bench_customers"
	rows := func(q string, args []any, n int) func(b *testing.B) {
		return func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				r, _ := c.Query(ctx, q, args...)
				for r.Next() {
					var id int64
					var name string
					var at time.Time
					var amount float64
					r.Scan(&id, &name, &at, &amount)
				}
				r.Close()
			}
		}
	}
	fixture(1000)
	measure("OracleQueryRow/caduceus", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var id int64
			var name string
			var at time.Time
			var amount float64
			c.QueryRow(ctx, cols+" WHERE id = :1", i%1000+1).Scan(&id, &name, &at, &amount)
		}
	})
	measure("OracleRows1000/caduceus", rows(cols, nil, 1000))
	measure("OracleRows1000Arg/caduceus", rows(cols+" WHERE id > :1", []any{0}, 1000))
	measure("OracleExec/caduceus", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			c.Exec(ctx, "UPDATE dbio_bench_customers SET amount = :1 WHERE id = :2", float64(i), i%1000+1)
		}
	})
	measure("OracleTransaction/caduceus", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			id := i%1000 + 1
			tx, _ := c.Begin(ctx)
			var amount float64
			tx.QueryRow(ctx, "SELECT amount FROM dbio_bench_customers WHERE id = :1", id).Scan(&amount)
			tx.Exec(ctx, "UPDATE dbio_bench_customers SET amount = :1 WHERE id = :2", amount+1, id)
			tx.Commit(ctx)
		}
	})
	fixture(10)
	measure("OracleRows10/caduceus", rows(cols+" WHERE id > :1", []any{0}, 10))
}
```

## Still to come

RADIUS and other external logons besides Kerberos: no open client speaks
RADIUS over Oracle Net to port from (python-oracledb's thin mode has none).
Oracle 23ai and later take RADIUS logons over TCPS only, and on a test
server set up for it (TCPS, a RADIUS server, users identified externally)
Oracle's own SQL*Plus did not log in either, so there was nothing to
observe or to test a port against.
