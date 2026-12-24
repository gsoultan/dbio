# dbio-hive

Apache Hive (HiveServer2) and the Spark Thrift Server, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_hive::Conn;

let mut conn = Conn::connect("hive://hive@localhost:10000/sales")?;
let mut rows = conn.query("SELECT id, name FROM users WHERE id < ?", &(10,))?;
while let Some(row) = rows.next()? {
    let id: i32 = row.get(0)?;
    let name: &str = row.get("name")?; // points into the reply: no copy
}
```

| | |
| :--- | :--- |
| **Connect** | `hive://user:pass@host:10000/db` (also `hive2://` and `spark://`), `hives://` for TLS with the `tls` feature; SASL PLAIN (Hive's `NONE`, `LDAP` and `CUSTOM` authentication, `anonymous` with no user) or `auth=NOSASL`; Kerberos (`auth=KERBEROS` or `principal=hive/_HOST@REALM` as in a Hive JDBC URL: SASL GSSAPI with the ticket from `kinit`, the `gssapi` feature); the HTTP transport (`transport=http`, `http_path`, for Knox and cloud gateways: a Basic login, the session cookie sent back, extra headers, the calls of one write pipelined on one kept-alive connection, chunked replies taken); the session's database and any Hive setting, as URL options or on `Config`; the fetch size, connect and I/O timeouts, a bound on a reply's size |
| **Statements** | `execute` (one round trip: the statement runs to its end before the server replies, in the same write as the closing of the statement before), `query` (two: the statement, then its columns and first two batches asked for in one write; each later batch asked for while the one before is read), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`. HiveServer2 takes no parameters, so each `?` outside quotes and comments is written as a SQL literal straight into the request: tuples, or `&[&dyn ToSql]` |
| **Running statements** | `submit` starts a statement and returns once the server has it; `poll` (Hive holds the call until it finishes or 5 s pass) gives its state, its progress where the engine reports it and the rows it changed; `wait` polls with a progress callback; `cancel`; `results` reads its rows; `logs` reads the server's log of it as it runs. `query_timeout` (or `?query_timeout=`) has the server stop any statement that runs longer |
| **Types** | `BOOLEAN`, the integer types (checked into narrower ones), `FLOAT` and `DOUBLE`, the text types, `BINARY`, `DECIMAL` (as its text or `f64`), `DATE` and `TIMESTAMP` (as `Date` and `Timestamp`, or their text), the intervals and the complex types as the server's text, `Option` for NULL. Columns come with their names, types (with precision, scale and length) and comments |
| **Change data capture** | `poll_stream`: a table's rows followed by polling, one query a poll: those whose cursor column (one that grows with every write) is past the last one handed on, ordered by it and an optional tie-break column, a batch at a time and fetched as they are read, waiting an interval after a poll that found nothing. A filter condition, the columns to carry, soft deletes (`deleted`) as deletes, `replacing` for updates. Each change carries its position, `after` resumes there; `next_timeout` bounds the wait. Polls and their rows allocate nothing once warm |
| **More** | `schemas`, `tables` and `table_columns` (JDBC's metadata calls), `ping`, `server_version`, `check_conn`, a pool. Rows let go of part-way are closed with the next call, in its write. Result columns serialized in the server's tasks (`hive.server2.thrift.resultset.serialize.in.tasks`, compact Thrift) are read as any others |

### Performance

One connection, one caller, HiveServer2 4.0.1 (the `apache/hive` image, an
embedded metastore) on the same 4-core machine, against caduceus's `hive`
package. Details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Scalar | 52.8 ms | 45.8 ms | **44.3 ms** | 727 µs | **145 µs** (−80%) | 165 µs | 161 / **0** |
| QueryOne | 93.5 ms | **78.6 ms** | 86.7 ms | 866 µs | **147 µs** (−83%) | 179 µs | 224 / **0** |
| Rows1000 | 51.6 ms | 47.4 ms | **44.0 ms** | 1.17 ms | **217 µs** (−81%) | 275 µs | 3963 / **0** |
| Exec | 17.4 ms | 1.77 ms | **1.73 ms** (−90%) | 308 µs | **52 µs** (−83%) | 61 µs | 68 / **0** |

The wall time is HiveServer2 compiling and running each query, tens of
milliseconds that swing by a third between runs; the driver's own cost is
the CPU column. A statement is one round trip here and several in
caduceus, which runs it asynchronously and polls for its end.

## Benchmarks

HiveServer2 4.0.1 (the `apache/hive:4.0.1` image, `SERVICE_NAME=hiveserver2`,
its embedded metastore, `HADOOP_HEAPSIZE=4096`) on the same 4-core Linux
machine, over 127.0.0.1 with SASL PLAIN as `anonymous`. caduceus e297ee3 on
Go 1.27.5; dbio-hive from this repository, one connection, blocking and on
kinetio (`KINETIO_SPIN_US=0`). The table `dbio_bench` has 1000 rows of
`(id INT, name STRING, amount DOUBLE)`. dbio reads `name` as `&str`,
borrowed from the reply; caduceus scans it into a Go string.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Scalar | 52.8 ms | 45.8 ms | **44.3 ms** | 727 µs | **145 µs** (−80%) | 165 µs | 161 / **0** |
| QueryOne | 93.5 ms | **78.6 ms** | 86.7 ms | 866 µs | **147 µs** (−83%) | 179 µs | 224 / **0** |
| Rows1000 | 51.6 ms | 47.4 ms | **44.0 ms** | 1.17 ms | **217 µs** (−81%) | 275 µs | 3963 / **0** |
| Exec | 17.4 ms | 1.77 ms | **1.73 ms** (−90%) | 308 µs | **52 µs** (−83%) | 61 µs | 68 / **0** |

Scalar is `SELECT ? + 1`; QueryOne reads one row by id; Rows1000 reads the
whole table; Exec is `SET hive.exec.parallel=true`. caduceus's column is
the median of five runs on a server restarted or warmed between them;
dbio's is a run on a warm server with its statements last. The wall time
is HiveServer2's: compiling a query takes it 40 to 90 ms, and a burst of a
thousand statements leaves it slower for the next workload for a while,
whichever driver runs it; across all six dbio runs the medians were 50.6,
87.7 and 47.8 ms for the three queries, the same range as caduceus. The
driver's cost is the CPU column, which does not move with the server. A
statement is one round trip in dbio (`runAsync=false`, the closing of the
statement before in the same write) and in caduceus an asynchronous run
and a poll for its end, hence Exec.

HiveServer2 4.0.1 in its default image runs out of heap after some
minutes of these loops; give it `HADOOP_HEAPSIZE=4096`, and restart it
between rounds.

### Running it

    # dbio: makes the table
    HIVE_URL='hive://127.0.0.1:10000/default' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-hive --example bench Hive

    # caduceus: save the file below as hive/zz_hive_bench_test.go in its
    # repository, then
    cd hive && HIVE_URL='hive://127.0.0.1:10000/default' \
        go test -run x -bench ZZHive -benchtime 2s .

```go
package hive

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
	for i := 0; i < 200; i++ {
		f(i)
	}
	b.ResetTimer()
	c0 := zzCPU()
	for i := 0; i < b.N; i++ {
		f(i)
	}
	b.ReportMetric(float64(zzCPU()-c0)/float64(b.N), "cpu-ns/op")
}

func BenchmarkZZHive(b *testing.B) {
	ctx := b.Context()
	cfg, err := ParseConfig(os.Getenv("HIVE_URL"))
	if err != nil {
		b.Fatal(err)
	}
	c, err := Connect(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close(ctx)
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
			if err := c.Exec(ctx, "SET hive.exec.parallel=true"); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## Not supported

Kerberos (SASL GSSAPI). It needs a Kerberos stack: tickets from a KDC,
their ASN.1, and AES and RC4 encryption types. dbio takes no third-party
crate but cryptography and TLS, and writing Kerberos from the RFCs is a
project of its own; behind a Knox gateway, the HTTP transport's Basic
login or a header with a token reaches a kerberized cluster.
