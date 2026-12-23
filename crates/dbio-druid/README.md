# dbio-druid

Apache Druid, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_druid::Conn;

let mut conn = Conn::connect("druid://localhost:8888?sqlTimeZone=UTC")?;
let mut rows = conn.query("SELECT channel, SUM(added) FROM wikipedia WHERE delta > ? GROUP BY 1", &(100,))?;
while let Some(row) = rows.next()? {
    let channel: &str = row.get("channel")?; // points into the line: no copy
    let added: i64 = row.get(1)?;
}
```

| | |
| :--- | :--- |
| **Connect** | `druid://user:pass@host:8888` to the router or a broker (plain HTTP; `druids://`, or `tls=true` or `insecure`, for HTTPS with the `tls` feature); HTTP basic for Druid's basic security, or Kerberos for `druid-kerberos` (SPNEGO with the `gssapi` feature, `kerberos_service=HTTP`, a fresh token on each request from the `kinit` ticket); every other option a query context entry sent with each query (`sqlTimeZone`, `timeout`, `useCache`, ...); connect and read timeouts, bounds on a row and on other responses. Its own HTTP/1.1: one kept-alive connection, opened again when the server closes it |
| **Queries** | `query` (rows streamed and read a line at a time, so a result of any size takes the memory of its longest row), `execute`, `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`. Parameters as Druid's typed `parameters`: tuples, or `&[&dyn ToSql]`. A result cut short by a failing query is an error, not a short result |
| **Types** | `BOOLEAN`, the integer types (checked into narrower ones), `DOUBLE`, `FLOAT` and `DECIMAL` (NaN and the infinities too), `VARCHAR`, `TIMESTAMP` and `DATE` (to the millisecond, as `Timestamp`, with any offset `sqlTimeZone` gives), arrays and complex types as their JSON, read in place with `Json` (`get`, `at`, `path`, `iter`, `entries`, `as_i64`, `as_str`); parameters also take `SystemTime` and arrays of text and numbers; `Option` for NULL |
| **Asynchronous** | the multi-stage engine's statements (`/druid/v2/sql/statements`): `submit` returns at once, `statement` and `wait_statement` (growing pauses, bounded) say where it stands and how many rows and pages it made, `results` and `results_page` stream them as a query's rows, `cancel_statement`; a failure is the server's error |
| **Context** | the configuration's entries with every query, and a client's own over them: `set_context`, `set_context_json` (checked to be JSON), `remove_context`, `clear_context`; a pool clears them before lending a client again |
| **Change data capture** | `poll_stream`: a datasource's rows (or a subquery's) followed by polling, one query a poll: those whose cursor column (`__time`, or another that grows with every write) is past the last one handed on, in its order and an optional tie-break column's, a batch at a time, waiting an interval after a poll that found nothing. A time cursor goes back as a `TIMESTAMP` parameter. Druid orders a scan by `__time` alone, so any other order is a `GROUP BY` of the columns named. A filter condition, soft deletes (`deleted`, true or non-zero) as deletes, `replacing` for updates. Each change carries its position, `after` resumes there; `next_timeout` bounds the wait. Polls and their rows allocate nothing once warm |
| **More** | native JSON queries, SQL-based ingestion as a task (`submit_sql_task`, `task_status`, `wait_task`), `datasources`, `drop_datasource`, `cancel`; rows dropped part-way are read past when little is left, otherwise their connection is closed and the query cancelled; `ping`, `server_version`, `query_id`, `check_conn`, a pool |

### Performance

One client, one caller, Druid 34 (the `apache/druid` image, every service in
one container) on the same 4-core machine, against caduceus's `druid`
package. Medians of three rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Scalar | 2.01 ms | 1.81 ms | **1.78 ms** | 377 µs | **43.9 µs** (−88%) | 51.9 µs | 128 / **0** |
| QueryOne | 3.62 ms | 3.60 ms | **3.36 ms** | 405 µs | **48.0 µs** (−88%) | 55.0 µs | 138 / **0** |
| Rows1000 | 6.00 ms | **4.88 ms** | 4.99 ms | 946 µs | **252 µs** (−73%) | 269 µs | 1145 / **0** |
| Exec | 1.75 ms | **1.51 ms** | 1.54 ms | 370 µs | **41.6 µs** (−89%) | 51.1 µs | 119 / **0** |

## Benchmarks

Druid 34.0.0 (the `apache/druid:34.0.0` image, ZooKeeper and every Druid
service of the micro-quickstart configuration in one container) on the same
4-core Linux machine, over 127.0.0.1 to the router with plain HTTP.
caduceus e297ee3 on Go 1.27.5; dbio-druid from this repository, one client,
blocking and on kinetio (`KINETIO_SPIN_US=0`). In turn, three rounds after a
round that warms Druid's JVM; each cell is the median. The datasource
`dbio_bench` has 1000 rows of `(id BIGINT, name VARCHAR, amount DOUBLE)`.
dbio reads `name` as `&str`, borrowed from the line; caduceus scans it into
a Go string.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Scalar | 2.01 ms | 1.81 ms | **1.78 ms** | 377 µs | **43.9 µs** (−88%) | 51.9 µs | 128 / **0** |
| QueryOne | 3.62 ms | 3.60 ms | **3.36 ms** | 405 µs | **48.0 µs** (−88%) | 55.0 µs | 138 / **0** |
| Rows1000 | 6.00 ms | **4.88 ms** | 4.99 ms | 946 µs | **252 µs** (−73%) | 269 µs | 1145 / **0** |
| Exec | 1.75 ms | **1.51 ms** | 1.54 ms | 370 µs | **41.6 µs** (−89%) | 51.1 µs | 119 / **0** |

Scalar is `SELECT ? + 1`; QueryOne reads one row by id; Rows1000 reads the
whole datasource; Exec is `SELECT 1` with its row read past (caduceus's
`Exec`). Each is one POST to `/druid/v2/sql` whose rows stream back, so the
wall time is mostly Druid planning and running it; the driver's cost is the
CPU column. caduceus goes through `net/http`; dbio writes the request into
a buffer it keeps, de-chunks the response in place and reads each row where
it lies.

### Running it

    # dbio: loads the datasource
    DRUID_URL='druid://127.0.0.1:8888' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-druid --example bench Druid

    # caduceus: save the file below as druid/zz_druid_bench_test.go in its
    # repository, then
    cd druid && DRUID_URL='druid://127.0.0.1:8888' \
        go test -run x -bench ZZDruid -benchtime 3s .

```go
package druid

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

func BenchmarkZZDruid(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("DRUID_URL"))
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
			if err := c.Exec(ctx, "SELECT 1"); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## Not supported

Authentication extensions other than basic security and Kerberos, such
as a vendor's own: they need that vendor's SDK.
