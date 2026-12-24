# dbio-trino

Trino and PrestoDB, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_trino::Conn;

let mut conn = Conn::connect("trino://analyst@trino.example.com:8443/hive/sales")?;
let mut rows = conn.query("SELECT region, sum(total) FROM orders WHERE total > ? GROUP BY 1", &(100,))?;
while let Some(row) = rows.next()? {
    let region: &str = row.get("region")?; // points into the page: no copy
    let total: f64 = row.get(1)?;
}
```

| | |
| :--- | :--- |
| **Connect** | `trino://user:pass@host:8443/catalog/schema` (HTTPS by default, with the `tls` feature; `ssl=false` or `http://` for plain HTTP), `presto://` for PrestoDB's headers; a password (HTTP basic, over HTTPS only), a bearer token, or OAuth 2's external login (`external_auth`: the login URL handed to the application, the coordinator's token server polled, the token shared by every client of the `Config`), or Kerberos (SPNEGO with the `gssapi` feature: `KerberosRemoteServiceName`, `KerberosPrincipal`, `KerberosServicePrincipalPattern` as in the JDBC driver, a fresh token on each request from the `kinit` ticket); the source, client tags, session properties and time zone; connect and poll timeouts, a bound on a page's size. Its own HTTP/1.1: one kept-alive connection, opened again when the coordinator closes it |
| **Queries** | `query` (pages followed as the rows are read), `execute` (to its end, returning the rows it changed), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`. Parameters are prepared in the request's headers and run with `EXECUTE ... USING`, each a SQL literal: tuples, or `&[&dyn ToSql]`. A busy coordinator's 502, 503 and 504 are retried with pauses |
| **Session** | what `USE`, `SET SESSION`, `SET ROLE`, `PREPARE`, `DEALLOCATE` and `START TRANSACTION` change comes back in headers, is kept, and goes with every later query: `catalog`, `schema` and `session_property` show it |
| **Types** | `boolean`, the integer types (checked into narrower ones), `real` and `double` (NaN and the infinities too), `decimal` (as its text, every digit kept, or `f64`), the text types, `json`, `uuid`, `varbinary`, `date`, `timestamp` and `timestamp with time zone` (to the nanosecond, as `Date`, `Timestamp` and `TimestampTz`), `array`, `map` and `row` as their JSON, read in place with `Json` (`get`, `at`, `path`, `iter`, `entries`, `as_i64`, `as_str`), `Option` for NULL |
| **Spooling** | `spooling(true)` (Trino 466 on): segments inline in the page are decoded from base64, spooled ones fetched from storage or the coordinator (redirects followed, their headers sent) over a second kept-alive connection, then acknowledged; a coordinator without spooling answers as before. The encodings asked for are `json+zstd`, `json+lz4` and `json` (or one, with `spooling_encoding` or `spooling=json+lz4` in the URL); compressed segments are read by the zstd and LZ4 decoders in `dbio-core`, the size the server gives held to what the bytes can hold and to `max_response`. Tested against Trino 484 spooling to S3 |
| **Progress** | `execute_with` calls back with each page's stats (state, progress, splits, CPU and wall time, rows and bytes read, memory, spill); `stats()` on a client or its rows gives the last page's |
| **Change data capture** | `poll_stream`: a table's rows followed by polling, one query a poll: those whose cursor column (one that grows with every write, a timestamp or a sequence) is past the last one handed on, ordered by it and an optional tie-break column, a batch at a time and read page by page, waiting an interval after a poll that found nothing. The cursor goes back cast to its column's type, so times and decimals compare as themselves. A filter condition, the columns to carry, soft deletes (`deleted`) as deletes, `replacing` for updates. Each change carries its position, `after` resumes there; `next_timeout` bounds the wait. Polls and their rows allocate nothing once warm |
| **More** | rows dropped part-way cancel the query before the next request, and a dropped or closed client cancels the one it was reading; `ping`, `server_version`, `query_id`, `update_type`, `check_conn`, a pool |

### Performance

One client, one caller, Trino 484 (the `trinodb/trino` image, its memory
catalog) on the same 4-core machine, against caduceus's `trino` package.
Medians of three rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Scalar | 13.67 ms | 11.37 ms | **10.92 ms** | 2.61 ms | **369 µs** (−86%) | 410 µs | 661 / **0** |
| QueryOne | 17.06 ms | **14.03 ms** | 15.72 ms | 2.77 ms | **407 µs** (−85%) | 442 µs | 700 / **0** |
| Rows1000 | 15.99 ms | **14.26 ms** | 15.62 ms | 4.30 ms | **616 µs** (−86%) | 647 µs | 1811 / **0** |
| Exec | 4.04 ms | 2.87 ms | **2.73 ms** | 1.38 ms | **176 µs** (−87%) | 203 µs | 389 / **0** |

## Benchmarks

Trino 484 (the `trinodb/trino:484` image, its `memory` catalog, the
container held to 3 GiB) on the same 4-core Linux machine, over 127.0.0.1
with plain HTTP. caduceus e297ee3 on Go 1.27.5; dbio-trino from this
repository, one client, blocking and on kinetio (`KINETIO_SPIN_US=0`). In
turn, three rounds; each cell is the median. The table
`memory.default.dbio_bench` has 1000 rows of `(id INTEGER, name VARCHAR,
amount DOUBLE)`. dbio reads `name` as `&str`, borrowed from the page;
caduceus scans it into a Go string.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Scalar | 13.67 ms | 11.37 ms | **10.92 ms** | 2.61 ms | **369 µs** (−86%) | 410 µs | 661 / **0** |
| QueryOne | 17.06 ms | **14.03 ms** | 15.72 ms | 2.77 ms | **407 µs** (−85%) | 442 µs | 700 / **0** |
| Rows1000 | 15.99 ms | **14.26 ms** | 15.62 ms | 4.30 ms | **616 µs** (−86%) | 647 µs | 1811 / **0** |
| Exec | 4.04 ms | 2.87 ms | **2.73 ms** | 1.38 ms | **176 µs** (−87%) | 203 µs | 389 / **0** |

Scalar is `SELECT ? + 1`; QueryOne reads one row by id; Rows1000 reads the
whole table; Exec is `SET SESSION query_max_run_time = '1h'`,
whose change comes back in a header. A query is a POST and at least one
GET for its results in both, so the wall time is mostly Trino planning and
scheduling it; the driver's cost is the CPU column. caduceus decodes each
page with `encoding/json` and goes through `net/http`; dbio reads the
page where it lies.

### Running it

    # dbio: makes the table
    TRINO_URL='http://dbio@127.0.0.1:8080/memory/default' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-trino --example bench Trino

    # caduceus: save the file below as trino/zz_trino_bench_test.go in its
    # repository, then
    cd trino && TRINO_URL='http://dbio@127.0.0.1:8080/memory/default' \
        go test -run x -bench ZZTrino -benchtime 2s .

```go
package trino

import (
	"os"
	"syscall"
	"testing"
)

func zzCPU() int64 {
	var u syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return u.Utime.Nano() + u.Stime.Nano()
}

func zzRun(b *testing.B, f func(i int)) {
	b.ReportAllocs()
	for i := 0; i < 20; i++ {
		f(i)
	}
	b.ResetTimer()
	c0 := zzCPU()
	for i := 0; i < b.N; i++ {
		f(i)
	}
	b.ReportMetric(float64(zzCPU()-c0)/float64(b.N), "cpu-ns/op")
}

func BenchmarkZZTrino(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("TRINO_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	const one = "SELECT id, name, amount FROM dbio_bench WHERE id = ?"
	const rows = "SELECT id, name, amount FROM dbio_bench"
	b.Run("Scalar", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Query(ctx, "SELECT ? + 1", i)
			if err != nil {
				b.Fatal(err)
			}
			var v int64
			if !r.Next() || r.Scan(&v) != nil || v != int64(i+1) {
				b.Fatal(r.Err(), v)
			}
			if r.Next() {
				b.Fatal("more rows")
			}
			r.Close()
		})
	})
	b.Run("QueryOne", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Query(ctx, one, i%1000)
			if err != nil {
				b.Fatal(err)
			}
			var id int32
			var name string
			var amount float64
			if !r.Next() || r.Scan(&id, &name, &amount) != nil || id != int32(i%1000) {
				b.Fatal(r.Err(), id)
			}
			if r.Next() {
				b.Fatal("more rows")
			}
			r.Close()
		})
	})
	b.Run("Rows1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Query(ctx, rows)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			var id int32
			var name string
			var amount float64
			for r.Next() {
				if err := r.Scan(&id, &name, &amount); err != nil {
					b.Fatal(err)
				}
				n += len(name)
			}
			if r.Err() != nil || n != 8000 {
				b.Fatal(r.Err(), n)
			}
			r.Close()
		})
	})
	b.Run("Exec", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.Exec(ctx, "SET SESSION query_max_run_time = '1h'"); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## Not supported

Nothing known.
