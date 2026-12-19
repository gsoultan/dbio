# dbio-cockroach

CockroachDB, on `dbio-postgres`: retried transactions and reads in the past, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

CockroachDB speaks PostgreSQL's protocol, so `dbio-postgres` connects to it
as it is. `dbio-cockroach` adds what CockroachDB asks of its clients:

```rust
use dbio_cockroach::{AsOf, Conn, Error, TxOptions, execute_tx, read_as_of};
use std::time::Duration;

let mut conn = Conn::connect("postgres://root@db:26257/bank?sslmode=verify-full")?;
execute_tx(&mut conn, TxOptions::default(), |tx| {
    tx.execute("UPDATE accounts SET balance = balance - $1 WHERE id = $2", &(100i64, 1i64))?;
    tx.execute("UPDATE accounts SET balance = balance + $1 WHERE id = $2", &(100i64, 2i64))?;
    Ok::<_, Error>(())
})?;
let balance: i64 = read_as_of(&mut conn, AsOf::Ago(Duration::from_secs(10)), |tx| {
    tx.query_scalar("SELECT balance FROM accounts WHERE id = $1", &(1i64,))
})?;
```

| | |
| :--- | :--- |
| **Retried transactions** | `execute_tx` runs a function inside the `cockroach_restart` savepoint and runs it again on a retryable error (SQLSTATE `40001`), keeping the priority the transaction gained. `RELEASE SAVEPOINT` and `COMMIT` go in one round trip. Retries are bounded (50 by default, `Retrier::new(n)`) with a jittered backoff of at most 100 ms; the error says whether the function failed, the retries ran out, or the commit's outcome is unknown (`TxError::Ambiguous`). The function's error type is the caller's, read through `SqlState` |
| **Reads in the past** | `AsOf` (`FollowerRead`, `At`, `Ago`, `MaxStaleness`) writes an `AS OF SYSTEM TIME` clause, and `read_as_of` runs a read-only transaction at that time |
| **Change data capture** | `ChangefeedStream` (blocking and kinetio) runs a sinkless `CREATE CHANGEFEED ... WITH updated, diff, resolved` on a connection of its own, from now, after a saved resolved timestamp, at a past time, or with an initial scan. Changes are held until a resolved timestamp covers them, then handed on in commit order (`Change`: insert, update, delete; table; key columns and values; commit timestamp; the row before and after, read in place as JSON with numbers' digits kept), followed by `Resolved`, the position to save. Tables of several column families come back as one change per row. A feed that breaks or goes silent past the server timeout is started again from the last resolved timestamp, nothing handed on twice. Once warm, a change allocates nothing. Needs `kv.rangefeed.enabled` |
| **Everything else** | `dbio-postgres`'s: statements, the statement cache, batches, COPY, the pools, TLS. Both on the blocking API and on kinetio's |

### Performance

Against caduceus's `cockroach` package, CockroachDB 26.4 (one node) on the
same 4-core machine; medians of three rounds; details in
[BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| ExecuteTx | 2.43 ms | **2.23 ms** | 2.38 ms | 350 µs | **125 µs** (−64%) | 148 µs | 8 / **0** |
| ReadAsOf | **1.11 ms** | 1.14 ms | 1.12 ms | 197 µs | **85.8 µs** (−56%) | 91.6 µs | 12 / **0** |

The wall time is the node's: a transaction that writes waits for its
consensus round.

## Benchmarks

caduceus's `cockroach` package has no benchmark of its own, so the same two
workloads run against its public API, from a Go benchmark kept outside its
repository (below). The table: `(k INT8 PRIMARY KEY, v INT8)`, 1000 rows.

| workload | what |
| :--- | :--- |
| ExecuteTx | a retried transaction: a read by key and an update of it (`ExecuteTx` / `execute_tx`) |
| ReadAsOf | a read by key in a read-only transaction at a fixed past time (`ReadAsOf` / `read_as_of` with `At`) |

CockroachDB v26.4.3 (`start-single-node --insecure`) on the same 4-core
Linux machine. caduceus e297ee3 on Go 1.27.5, connected with
`cockroach.Connect`; dbio-cockroach from this repository, blocking and on
kinetio (`KINETIO_SPIN_US=0`). In turn, three rounds; each cell is the
median.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| ExecuteTx | 2.43 ms | **2.23 ms** | 2.38 ms | 350 µs | **125 µs** (−64%) | 148 µs | 8 / **0** |
| ReadAsOf | **1.11 ms** | 1.14 ms | 1.12 ms | 197 µs | **85.8 µs** (−56%) | 91.6 µs | 12 / **0** |

These figures are from when both drivers made the same round trips for a
read in the past (`BEGIN` with `SET TRANSACTION AS OF SYSTEM TIME`, the
read, `COMMIT`). dbio now sends `BEGIN READ ONLY AS OF SYSTEM TIME ...` in
front of the read, in the same write: one round trip fewer (a bounded
staleness read, which a transaction cannot take, still goes the old way). A retried transaction is
one round trip fewer with dbio, which sends `RELEASE SAVEPOINT` and
`COMMIT` together; most of its wall time is the node's consensus write.

### Running it

    # dbio
    COCKROACH_URL='postgres://root@127.0.0.1:26257/db?sslmode=disable' \
        KINETIO_SPIN_US=0 cargo run --release -p dbio-cockroach --example bench Crdb

    # caduceus: save the file below as cockroach/zz_bench_test.go in its
    # repository, then
    cd cockroach && COCKROACH_URL='postgres://root@127.0.0.1:26257/db?sslmode=disable' \
        go test -run x -bench ZZCrdb -benchtime 2s .

```go
package cockroach

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/gsoultan/caduceus"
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

func BenchmarkZZCrdb(b *testing.B) {
	ctx := context.Background()
	conn, err := Connect(ctx, os.Getenv("COCKROACH_URL"), caduceus.Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, q := range []string{
		"DROP TABLE IF EXISTS zzbench",
		"CREATE TABLE zzbench (k INT8 PRIMARY KEY, v INT8)",
		"INSERT INTO zzbench SELECT g, 0 FROM generate_series(0, 999) g",
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("ExecuteTx", func(b *testing.B) {
		zzRun(b, func(i int) {
			k := int64(i % 1000)
			err := ExecuteTx(ctx, conn, caduceus.TxOptions{}, func(tx *caduceus.Tx) error {
				var v int64
				if err := tx.QueryRow(ctx, "SELECT v FROM zzbench WHERE k = $1", k).Scan(&v); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "UPDATE zzbench SET v = $1 WHERE k = $2", v+1, k)
				return err
			})
			if err != nil {
				b.Fatal(err)
			}
		})
	})
	time.Sleep(20 * time.Millisecond)
	then := time.Now()
	b.Run("ReadAsOf", func(b *testing.B) {
		zzRun(b, func(i int) {
			k := int64(i % 1000)
			err := ReadAsOf(ctx, conn, At(then), func(tx *caduceus.Tx) error {
				var v int64
				return tx.QueryRow(ctx, "SELECT v FROM zzbench WHERE k = $1", k).Scan(&v)
			})
			if err != nil {
				b.Fatal(err)
			}
		})
	})
}
```
