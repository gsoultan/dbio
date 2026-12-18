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

## Oracle Database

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
        cargo run --release -p dbio-bench Oracle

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
