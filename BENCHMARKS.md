# Benchmarks

## PostgreSQL

The workloads of caduceus's `benchmarks/driver_test.go`, the same SQL on one
connection with one caller, so a number is the driver's cost with no pool or
queueing in it:

| workload | what |
| :--- | :--- |
| QueryRow | `SELECT $1::int8 + 1`, one row |
| Rows100 | 100 rows of `(int4, text, timestamptz, numeric)`, every column decoded |
| Transaction | `BEGIN`, one parameterized `INSERT`, `COMMIT` |
| TransactionBatch10 | `BEGIN`, ten `INSERT`s sent together, `COMMIT` |
| Batch10 | ten `SELECT $1::int8 * 2` sent together |
| Copy1000 | 1000 `(int8, text)` rows by binary COPY |
| Insert1000InTransaction | 1000 `INSERT`s pipelined in one transaction |
| Pipeline100 | a hundred `SELECT $1::int8 + 1`: one at a time, as one batch, and as one pipeline (a Sync for each) |

PostgreSQL 16.15 on the same 4-core Linux machine as the client, over
127.0.0.1, `sslmode=disable`. caduceus v0.3 on Go 1.27.5; dbio-postgres
from this repository, on its blocking API and on its kinetio API (one
kinetio core, `KINETIO_SPIN_US=0`, see below). They ran in turn, three
rounds; each cell is the median.

**Wall** is time per operation, the server's share of each round trip
included, which no driver can change. **CPU** is the client process's own
user plus system time per operation (every thread's, from
`/proc/self/task/*/schedstat`): the driver's cost alone.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 45.3 µs | **36.0 µs** | 40.0 µs | 28.7 µs | **14.2 µs** (−51%) | 16.2 µs | 1 / **0** |
| Rows100 | 114.9 µs | **99.5 µs** | 101.2 µs | 51.9 µs | **23.6 µs** (−55%) | 25.1 µs | 105 / **0** |
| Transaction | 99.7 µs | **85.3 µs** | 86.6 µs | 56.5 µs | **28.7 µs** (−49%) | 29.8 µs | 1 / **0** |
| TransactionBatch10 | 127.0 µs | **118.9 µs** | | 64.6 µs | **33.1 µs** (−49%) | | 2 / **0** |
| Batch10 | 62.4 µs | 54.5 µs | **54.0 µs** | 35.1 µs | 16.3 µs | **16.2 µs** (−54%) | 2 / **0** |
| Copy1000 | 1.38 ms | **1.32 ms** | | 158.5 µs | **62.0 µs** (−61%) | | 2 / **0** |
| Insert1000InTransaction | 2.21 ms | **2.10 ms** | | 381.1 µs | **140.9 µs** (−63%) | | 2 / **0** |

### Throughput: Pipeline100

A hundred queries per operation. caduceus's side is not in its repository's
benchmarks; it is the same loop as its Batch10 with a hundred queries, and
with `SendPipeline`, and a hundred `QueryRow` calls.

| 100 queries | wall | client CPU | allocs |
| :--- | ---: | ---: | :--- |
| caduceus, `QueryRow` × 100 | 5.07 ms | 3.23 ms | 100 |
| dbio, `query_scalar` × 100 | 4.09 ms | 1.63 ms | 0 |
| pgx, `SendBatch` | 356.0 µs | 269.7 µs | 1523 |
| caduceus, `SendBatch` | 195.5 µs | 73.4 µs | 2 |
| **dbio, `batch`** | **179.8 µs** | **26.2 µs** | **0** |
| dbio-kinetio, `batch` | 185.5 µs | 29.4 µs | 0 |
| caduceus, `SendPipeline` | 1.39 ms | 944.7 µs | 2 |
| **dbio, `pipeline`** | 1.52 ms | **425.2 µs** | **0** |
| dbio-kinetio, `pipeline` | 1.52 ms | 503.5 µs | 0 |

Rows100 reads the text column as `&str`, borrowed from the read buffer.
Read as `String` instead (`Rows100Owned`), as Go must, it costs one
allocation per row and about 2 µs more CPU per 100 rows.

### Running it

    # dbio
    DATABASE_URL='postgres://user:pass@127.0.0.1:5432/db?sslmode=disable' \
        cargo run --release -p dbio-bench [filter]

    # caduceus, from its repository
    cd benchmarks && DATABASE_URL=... go test -run x \
        -bench 'QueryRow$/^caduceus$|Rows100/^caduceus$|Transaction/^caduceus$|Batch10/^caduceus$|Copy1000/^caduceus$|Insert1000InTransaction/^caduceus$' \
        -benchtime 2s .

`BENCH_SECS` sets how long each dbio workload runs (2 seconds by default).
The kinetio rows (`…/dbio-kinetio`) run on one kinetio core.

## kinetio's spin

By default an idle kinetio core polls for up to 50 µs before it sleeps in
the kernel, so a reply that comes back quickly is picked up without a
wake-up. On one connection with one caller that trades CPU for latency:
QueryRow on PostgreSQL drops to 24.6 µs wall but spends 24.4 µs of CPU, and
MySQL's to 42.3 µs wall for 41.3 µs of CPU. The tables use
`KINETIO_SPIN_US=0` (`Builder::spin(Duration::ZERO)`), which sleeps at once
and shows the driver's own cost; under many concurrent connections per core
the spin pays for itself, since the core is rarely idle.

## MySQL and MariaDB

The workloads of caduceus's `benchmarks/mysql_test.go`, on its fixture: a
table of `(id INT PRIMARY KEY, name VARCHAR(64), created DATETIME(6), amount
DOUBLE)`, 1000 rows (10 for Rows10).

| workload | what |
| :--- | :--- |
| QueryRow | one row by primary key, every column decoded, `name` into a `String` as Go's `Scan` does |
| Rows10 | `WHERE id > ?` over 10 rows: prepared, binary rows |
| Rows1000Binary | `WHERE id > ?` over 1000 rows: prepared, binary rows |
| Rows1000Text | the same 1000 rows with no parameter: a text query |
| Exec | `UPDATE … SET amount = ? WHERE id = ?` |
| Transaction | `BEGIN`, a read, a write, `COMMIT` |

MariaDB 10.11.14 on the same 4-core Linux machine, over 127.0.0.1 without
TLS. caduceus v0.3's native `mysql.Conn` on Go 1.27.5; dbio-mysql from this
repository, blocking and on kinetio. In turn, three rounds; each cell is the
median. The row workloads read `name` as `&str`, borrowed from the read
buffer.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 53.8 µs | 49.3 µs | **46.1 µs** | 28.7 µs | 15.0 µs | **14.4 µs** (−50%) | 2 / **1** (the caller's `String`) |
| Rows10 | 63.9 µs | **54.4 µs** | 57.7 µs | 33.4 µs | **14.7 µs** (−56%) | 16.5 µs | 11 / **0** |
| Rows1000Binary | 365.0 µs | 335.8 µs | **302.6 µs** | 143.3 µs | **76.6 µs** (−47%) | 79.8 µs | 1001 / **0** |
| Rows1000Text | 555.4 µs | 500.3 µs | **454.0 µs** | 177.2 µs | **89.6 µs** (−49%) | 90.7 µs | 1015 / **0** |
| Exec | 105.1 µs | 107.8 µs | **101.9 µs** | 34.8 µs | 16.4 µs | **16.3 µs** (−53%) | 1 / **0** |
| Transaction | 226.5 µs | 241.3 µs | **195.5 µs** | 105.5 µs | 54.6 µs | **47.1 µs** (−55%) | 4 / **0** |

Here the server's share dominates the wall time of Exec and Transaction, and
it varied by ±15% from round to round (blocking Transaction ran between
197 and 267 µs); the client's CPU did not.

A transaction is three round trips for both drivers (`BEGIN` with the read,
the write, `COMMIT`); its wall time is mostly the server's.

### Running it

    # dbio
    MYSQL_URL='mysql://user:pass@127.0.0.1:3306/db?ssl-mode=disabled' \
        cargo run --release -p dbio-bench MySQL

    # caduceus, from its repository
    cd benchmarks && MYSQL_DSN='user:pass@tcp(127.0.0.1:3306)/db' go test -run x \
        -bench 'MySQL(QueryRow|Rows|Exec|Transaction)/caduceus' -benchtime 2s .

## ArangoDB

ArangoDB 3.12 (the `arangodb:3.12` image, one server, authentication on)
on the same 4-core Linux machine, over 127.0.0.1. caduceus e297ee3 on
Go 1.27.5; dbio-arangodb from this repository, one client, blocking and on
kinetio (`KINETIO_SPIN_US=0`). Three rounds; each cell is the median. The
collection `bench` of the database `dbio_bench` has 1000 documents
`{id, name, amount}`. dbio hands out values as `&str`, numbers and booleans
read where they lie in the response; caduceus decodes with `encoding/json`.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Read | 468 µs | 218 µs | **212 µs** | 227 µs | **22.0 µs** (−90%) | 23.7 µs | 84 / **0** |
| Replace | 630 µs | 320 µs | **281 µs** | 262 µs | **25.0 µs** (−90%) | 26.2 µs | 98 / **0** |
| Query1 | 930 µs | 686 µs | **671 µs** | 315 µs | **39.2 µs** (−88%) | 43.1 µs | 118 / **0** |
| Query1000 | 19.9 ms | **6.78 ms** | 8.95 ms | 6.12 ms | **560 µs** (−91%) | 595 µs | 8155 / **0** |
| Query1000Batch100 | 22.2 ms | **10.0 ms** | 11.0 ms | 9.59 ms | **892 µs** (−91%) | 915 µs | 9134 / **0** |

Read reads one document by key (caduceus into a `json.RawMessage`); Replace
replaces one; Query1 finds one document by a bind variable; Query1000 reads
the whole collection in one batch, and Query1000Batch100 in batches of 100,
ten round trips; each result's `id`, `name` and `amount` are read (caduceus's
`Cursor.Scan` into a struct). The wall time is mostly the server's; the
driver's cost is the CPU column. caduceus goes through `net/http`; dbio
writes the request into a buffer it keeps and reads the response where it
lies.

### Running it

    # dbio: loads the collection, in a database dbio_bench that must exist
    ARANGO_URL='arangodb://root:secret@127.0.0.1:8529/dbio_bench' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-bench Arango

    # caduceus: save the file below as arangodb/zz_arangodb_bench_test.go in
    # its repository, then
    cd arangodb && ARANGO_URL='arangodb://root:secret@127.0.0.1:8529/dbio_bench' \
        go test -run x -bench ZZArango -benchtime 2s .

```go
package arangodb

import (
	"encoding/json"
	"fmt"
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

type zzDoc struct {
	ID     int     `json:"id"`
	Name   string  `json:"name"`
	Amount float64 `json:"amount"`
}

func BenchmarkZZArango(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("ARANGO_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	keys := make([]string, 1000)
	docs := make([]json.RawMessage, 1000)
	for i := range keys {
		keys[i] = fmt.Sprint(i)
		docs[i] = json.RawMessage(fmt.Sprintf(`{"id":%d,"name":"customer","amount":%g}`, i, float64(i)*1.5))
	}
	b.Run("Read", func(b *testing.B) {
		zzRun(b, func(i int) {
			var d json.RawMessage
			if _, err := c.ReadDocument(ctx, "bench", keys[i%1000], &d); err != nil || len(d) == 0 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Replace", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.ReplaceDocument(ctx, "bench", keys[i%1000], docs[i%1000], nil); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Query1", func(b *testing.B) {
		zzRun(b, func(i int) {
			cur, err := c.Query(ctx, "FOR d IN bench FILTER d._key == @k RETURN d", map[string]any{"k": keys[i%1000]})
			if err != nil {
				b.Fatal(err)
			}
			var d zzDoc
			n := 0
			for cur.Next() {
				if err := cur.Scan(&d); err != nil {
					b.Fatal(err)
				}
				n += len(d.Name)
			}
			if cur.Err() != nil || n != 8 {
				b.Fatal(cur.Err(), n)
			}
			_ = cur.Close()
		})
	})
	b.Run("Query1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			cur, err := c.Query(ctx, "FOR d IN bench RETURN d", nil)
			if err != nil {
				b.Fatal(err)
			}
			var d zzDoc
			n := 0
			for cur.Next() {
				if err := cur.Scan(&d); err != nil {
					b.Fatal(err)
				}
				n += len(d.Name)
			}
			if cur.Err() != nil || n != 8000 {
				b.Fatal(cur.Err(), n)
			}
			_ = cur.Close()
		})
	})
	b.Run("Query1000Batch100", func(b *testing.B) {
		zzRun(b, func(i int) {
			cur, err := c.QueryWith(ctx, "FOR d IN bench RETURN d", nil, &QueryOptions{BatchSize: 100})
			if err != nil {
				b.Fatal(err)
			}
			var d zzDoc
			n := 0
			for cur.Next() {
				if err := cur.Scan(&d); err != nil {
					b.Fatal(err)
				}
				n += len(d.Name)
			}
			if cur.Err() != nil || n != 8000 {
				b.Fatal(cur.Err(), n)
			}
			_ = cur.Close()
		})
	})
}
```
