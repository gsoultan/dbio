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

PostgreSQL 16.15 on the same 4-core Linux machine as the client, over
127.0.0.1, `sslmode=disable`. caduceus v0.3 on Go 1.27.5, tokio-postgres
0.7 on tokio's current-thread runtime (caduceus's `benchmarks/rust/postgres`),
dbio-postgres from this repository. The three ran in turn, three rounds;
each cell is the median.

**Wall** is time per operation, the server's share of each round trip
included, which no driver can change. **CPU** is the client process's own user
plus system time per operation (`getrusage`): the driver's cost alone.

| workload | caduceus wall | dbio wall | caduceus CPU | dbio CPU | tokio-postgres CPU | allocs: caduceus / dbio / tokio-postgres |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 41.9 µs | **40.2 µs** | 28.8 µs | **15.8 µs** (−45%) | 18.4 µs | 1 / **0** / 10 |
| Rows100 | 118.0 µs | **109.9 µs** | 54.1 µs | **25.5 µs** (−53%) | 45.0 µs | 105 / **0** / 318 |
| Transaction | 113.1 µs | **90.8 µs** | 70.8 µs | **30.3 µs** (−57%) | 56.6 µs | 1 / **0** / 23 |
| TransactionBatch10 | 163.9 µs | **113.0 µs** | 94.3 µs | **31.5 µs** (−67%) | 103.9 µs | 2 / **0** / 147 |
| Batch10 | 68.1 µs | **59.4 µs** | 39.8 µs | **16.8 µs** (−58%) | 73.5 µs | 2 / **0** / 135 |
| Copy1000 | 1.40 ms | **1.30 ms** | 154.9 µs | **60.2 µs** (−61%) | 127.8 µs | 2 / **0** / 76 |
| Insert1000InTransaction | 3.08 ms | **2.13 ms** | 418.9 µs | **136.7 µs** (−67%) | — | 2 / **0** / — |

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

    # tokio-postgres, from caduceus's repository
    cd benchmarks/rust/postgres && DATABASE_URL=... cargo run --release

`BENCH_SECS` sets how long each dbio workload runs (2 seconds by default).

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
TLS. caduceus v0.3's native `mysql.Conn` on Go 1.27.5, dbio-mysql from this
repository, in turn, three rounds; each cell is the median. The row
workloads read `name` as `&str`, borrowed from the read buffer.

| workload | caduceus wall | dbio wall | caduceus CPU | dbio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 64.8 µs | **55.2 µs** | 35.8 µs | **16.8 µs** (−53%) | 2 / **1** |
| Rows10 | 76.5 µs | **62.6 µs** | 39.5 µs | **17.0 µs** (−57%) | 11 / **0** |
| Rows1000Binary | 607.7 µs | **436.2 µs** | 236.3 µs | **94.2 µs** (−60%) | 1001 / **0** |
| Rows1000Text | 864.0 µs | **693.8 µs** | 272.4 µs | **124.1 µs** (−54%) | 1015 / **0** |
| Exec | 145.2 µs | **119.3 µs** | 55.8 µs | **17.5 µs** (−69%) | 1 / **0** |
| Transaction | 317.0 µs | **287.4 µs** | 145.2 µs | **59.2 µs** (−59%) | 4 / **0** |

A transaction is three round trips for both drivers (`BEGIN` with the read,
the write, `COMMIT`); its wall time is mostly the server's.

### Running it

    # dbio
    MYSQL_URL='mysql://user:pass@127.0.0.1:3306/db?ssl-mode=disabled' \
        cargo run --release -p dbio-bench MySQL

    # caduceus, from its repository
    cd benchmarks && MYSQL_DSN='user:pass@tcp(127.0.0.1:3306)/db' go test -run x \
        -bench 'MySQL(QueryRow|Rows|Exec|Transaction)/caduceus' -benchtime 2s .
