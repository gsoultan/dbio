# dbio beside other Rust drivers

The same SQL, data and machine for dbio and the drivers Rust users have
today. Measured on 27 December 2026, dbio at b53a310 (0.1.1).

| database | server | compared with |
| :--- | :--- | :--- |
| PostgreSQL | 17.12 | postgres 0.19.15, tokio-postgres 0.7.19, sqlx 0.9.1 |
| MariaDB | 11.8.10 | mysql 28.0.4, mysql_async 0.37.1, sqlx 0.9.1 |
| Redis | 8.12.2 | redis 1.8.6 (blocking, and async on tokio), fred 10.1.0 |
| SQL Server | 2022 | tiberius 0.13.0 |
| MongoDB | 8.3.18 | mongodb 3.11.0 |
| ScyllaDB | 2025.1.17 | scylla 1.10.0 |
| ClickHouse | 25.8.33 | clickhouse 0.15.3 |

## In short

Compared like for like (dbio's kinetio API with the async drivers, its
blocking API with the blocking ones, each against the best rival), dbio
used at least 3% less client CPU in 46 of 54 comparisons, was within 3% in
3, and used more in 5. On wall time it was at least 3% faster in 46, within
3% in 4 and slower in 4.

**Where dbio loses:**

| workload | dbio-kinetio CPU | rival CPU | dbio-kinetio wall | rival wall | rival |
| :--- | ---: | ---: | ---: | ---: | :--- |
| ClickHouse Rows100000 | 6.35 ms | **2.83 ms** | 11.02 ms | **9.06 ms** | clickhouse |
| ClickHouse Insert10000 | 586.0 µs | **341.6 µs** | **1.72 ms** | 1.83 ms | clickhouse |
| Redis Shared64 | 2.3 µs | **1.5 µs** | 2.4 µs | **1.9 µs** | redis, async |
| ClickHouse Rows1000 | 147.7 µs | **133.0 µs** | **1.74 ms** | 2.03 ms | clickhouse |
| ScyllaDB Rows1000 | 128.5 µs | **118.2 µs** | 1.13 ms | **1.06 ms** | scylla |
| PostgreSQL Concurrent16 (level) | 12.4 µs | 12.3 µs | 12.9 µs | **12.5 µs** | tokio-postgres |

- The blocking API loses the two large ClickHouse workloads by as much
  (6.00 ms and 590.8 µs of CPU). It is level on ClickHouse Rows1000, and on
  ScyllaDB Rows1000 it uses 3% less CPU but takes 5% longer.
- Redis Shared64 has a known cause. dbio's `SharedConn` reads replies many at
  a time but, under steady load, writes about one command per system call:
  each task that takes its turn to read first flushes what is queued, which
  by then is one command. `strace` counted 153,503 writes against 2,683
  reads. redis-rs batches its writes.
- The ClickHouse gap is not explained yet. Both sides make about as many
  reads, so it is work in the process, not system calls. The two also speak
  different protocols (below).
- With 16 connections busy on one thread, dbio's lead over tokio-postgres is
  gone: a one-connection result does not carry over to a busy pool.

**Where the lead is small:** single-row reads and single writes. A round trip
is mostly the kernel's work, so QueryRow, Exec, Get and Set differ by 2 to
25% in CPU (SQL Server, MongoDB and ScyllaDB by more), and wall time by a few
percent.

**Where it is large:** many statements in one round trip, and many rows. The
extreme ones, Batch10 and Insert1000InTransaction on PostgreSQL, compare
APIs as much as code: see the notes there.

## How it was run

- One connection and one caller, except Concurrent16 (16 tasks, a connection
  each) and Shared64 (64 tasks on one connection), whose numbers are per
  statement.
- Client and server on the same 4-core Linux machine (Xeon, 2.3 GHz), over
  127.0.0.1 without TLS, each server in a container on the host's network
  with the others stopped.
- Every async driver has one thread: a current-thread tokio runtime, or one
  kinetio core with its idle spin off (`KINETIO_SPIN_US=0`).
- Statements are prepared once and reused wherever the driver can. Text is
  read as `&str` where the driver can lend it, and times as the driver's own
  or the `time` crate's type.
- One process per driver, a second per workload, five rounds with the
  drivers taking turns in a rotating order. Each cell is the median.
- **CPU** is the client process's user plus system time, every thread's.
  **Wall** includes the server. **Allocations** are counted in a separate
  pass, so counting does not slow the drivers that allocate.
- All use the system allocator (glibc) and the same release profile (fat
  LTO, one codegen unit).

**How far to trust a cell.** In 243 of 288 cells the five samples stayed
within 30% of each other, lowest to highest. The worst were SQL Server's
1,000-row wall times (up to 1.9 times apart) and redis-rs's async 256 KiB
writes (2.8 times). Read a gap under about 10% as a tie.

These numbers are not comparable with those in [BENCHMARKS.md](../../BENCHMARKS.md):
the workloads differ in small ways and the machine is another one.

## Running it

    cd bench/compare
    ./run.py                      # everything, five rounds: about 15 minutes
    ./run.py --rounds 3 postgres  # one database
    BENCH_MS=200 cargo run --release -- redis fred Shared64   # one workload

The default server URLs are in `src/main.rs`; `DATABASE_URL`, `MYSQL_URL`
and the rest override them. This crate is a workspace of its own, so its
dependencies stay out of dbio's `Cargo.lock`.

## PostgreSQL

postgres (blocking) and sqlx cannot send several statements in one round trip, so
their Batch10 and Insert1000InTransaction run one statement at a time; with
sqlx, one `INSERT ... SELECT * FROM UNNEST(...)` would be the fast way.
tokio-postgres pipelines futures polled together, with a Sync for each
statement where dbio's `batch` sends one for all. dbio also sends BEGIN with
the first statement, which saves Transaction a round trip. sqlx's COPY takes
text the caller has formatted; the others encode binary rows.

| client CPU | dbio | postgres | dbio-kinetio | tokio-postgres | sqlx |
| :--- | ---: | ---: | ---: | ---: | ---: |
| QueryRow | **15.9 µs** | 18.5 µs | 16.4 µs | 18.8 µs | 19.1 µs |
| Rows100 | **23.4 µs** | 35.3 µs | 23.5 µs | 35.6 µs | 53.2 µs |
| Transaction | **31.3 µs** | 54.3 µs | 32.9 µs | 54.7 µs | 53.2 µs |
| Batch10 | **17.8 µs** | 177.3 µs | 19.0 µs | 70.3 µs | 184.1 µs |
| Copy1000 | **58.9 µs** | 340.9 µs | 61.6 µs | 118.1 µs | 84.2 µs |
| Insert1000InTransaction | **165.0 µs** | 18.22 ms | 177.1 µs | 5.80 ms | 18.71 ms |
| Concurrent16 |  |  | 12.4 µs | **12.3 µs** | 15.4 µs |

| wall | dbio | postgres | dbio-kinetio | tokio-postgres | sqlx |
| :--- | ---: | ---: | ---: | ---: | ---: |
| QueryRow | 39.8 µs | 41.3 µs | **39.4 µs** | 42.6 µs | 42.3 µs |
| Rows100 | 100.1 µs | 109.9 µs | **98.7 µs** | 109.3 µs | 134.4 µs |
| Transaction | 81.5 µs | 121.5 µs | **81.1 µs** | 121.8 µs | 117.3 µs |
| Batch10 | 59.6 µs | 399.3 µs | **59.2 µs** | 148.8 µs | 407.9 µs |
| Copy1000 | 1.42 ms | 1.48 ms | **1.40 ms** | 1.44 ms | 1.43 ms |
| Insert1000InTransaction | **2.19 ms** | 42.76 ms | 2.25 ms | 13.38 ms | 42.18 ms |
| Concurrent16 |  |  | 12.9 µs | **12.5 µs** | 15.5 µs |

| allocations | dbio | postgres | dbio-kinetio | tokio-postgres | sqlx |
| :--- | ---: | ---: | ---: | ---: | ---: |
| QueryRow | 0 | 10 | 0 | 10 | 7 |
| Rows100 | 0 | 118 | 0 | 118 | 109 |
| Transaction | 0 | 25 | 0 | 25 | 21 |
| Batch10 | 0 | 100 | 0 | 134 | 70 |
| Copy1000 | 0 | 64 | 0 | 76 | 1 |
| Insert1000InTransaction | 0 | 9029 | 0 | 14310 | 11022 |
| Concurrent16 |  |  | 0 | 10 | 7 |

## MariaDB

| client CPU | dbio | mysql | dbio-kinetio | mysql_async | sqlx |
| :--- | ---: | ---: | ---: | ---: | ---: |
| QueryRow | **15.8 µs** | 17.4 µs | 17.2 µs | 19.0 µs | 24.3 µs |
| Rows1000Text | **112.7 µs** | 299.8 µs | 114.2 µs | 374.9 µs | 447.5 µs |
| Rows1000Binary | **93.1 µs** | 165.3 µs | 94.7 µs | 251.7 µs | 837.7 µs |
| Exec | **16.8 µs** | 18.8 µs | 17.4 µs | 23.2 µs | 23.1 µs |
| Transaction | **55.7 µs** | 65.7 µs | 58.0 µs | 79.2 µs | 84.2 µs |

| wall | dbio | mysql | dbio-kinetio | mysql_async | sqlx |
| :--- | ---: | ---: | ---: | ---: | ---: |
| QueryRow | **50.4 µs** | 51.4 µs | 51.4 µs | 52.3 µs | 57.9 µs |
| Rows1000Text | 526.5 µs | 555.1 µs | **522.9 µs** | 552.8 µs | 636.4 µs |
| Rows1000Binary | 320.5 µs | 343.4 µs | **313.3 µs** | 372.6 µs | 1.00 ms |
| Exec | 130.2 µs | 134.6 µs | **124.2 µs** | 166.0 µs | 146.3 µs |
| Transaction | **262.0 µs** | 290.1 µs | 267.2 µs | 333.0 µs | 341.3 µs |

| allocations | dbio | mysql | dbio-kinetio | mysql_async | sqlx |
| :--- | ---: | ---: | ---: | ---: | ---: |
| QueryRow | 1 | 12 | 1 | 15 | 48 |
| Rows1000Text | 0 | 6035 | 0 | 7042 | 2056 |
| Rows1000Binary | 0 | 3009 | 0 | 4010 | 4055 |
| Exec | 0 | 9 | 0 | 9 | 13 |
| Transaction | 0 | 25 | 0 | 30 | 56 |

## Redis

RESP3 throughout. dbio lends the reply from its read buffer; redis-rs
returns a `Vec<u8>`, and fred `Bytes`.

| client CPU | dbio | redis | dbio-kinetio | redis-async | fred |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Get | **15.9 µs** | 16.2 µs | 16.5 µs | 19.8 µs | 21.7 µs |
| Set | **16.2 µs** | 17.5 µs | 16.5 µs | 19.5 µs | 20.7 µs |
| Get256K | **38.7 µs** | 65.2 µs | 40.0 µs | 62.2 µs | 59.8 µs |
| Set256K | **47.2 µs** | 165.5 µs | 48.1 µs | 93.0 µs | 59.7 µs |
| Pipeline100 | **25.4 µs** | 53.0 µs | 27.3 µs | 57.7 µs | 259.6 µs |
| MGet100 | **20.7 µs** | 40.3 µs | 23.5 µs | 44.2 µs | 53.1 µs |
| HGetAll50 | **18.8 µs** | 42.2 µs | 20.2 µs | 46.0 µs | 52.1 µs |
| Shared64 |  |  | 2.3 µs | **1.5 µs** | 2.0 µs |

| wall | dbio | redis | dbio-kinetio | redis-async | fred |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Get | **36.1 µs** | 36.9 µs | 36.2 µs | 39.9 µs | 41.5 µs |
| Set | 37.2 µs | 38.7 µs | **36.8 µs** | 40.7 µs | 40.6 µs |
| Get256K | 81.6 µs | 95.3 µs | **74.1 µs** | 91.6 µs | 87.8 µs |
| Set256K | **72.0 µs** | 201.8 µs | 72.2 µs | 134.0 µs | 87.0 µs |
| Pipeline100 | **102.9 µs** | 131.1 µs | 105.5 µs | 132.7 µs | 262.4 µs |
| MGet100 | **60.9 µs** | 80.3 µs | 63.4 µs | 84.3 µs | 91.9 µs |
| HGetAll50 | **42.5 µs** | 66.4 µs | 44.2 µs | 70.3 µs | 75.8 µs |
| Shared64 |  |  | 2.4 µs | **1.9 µs** | 2.7 µs |

| allocations | dbio | redis | dbio-kinetio | redis-async | fred |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Get | 0 | 6 | 0 | 9 | 8 |
| Set | 0 | 6 | 0 | 9 | 8 |
| Get256K | 0 | 38 | 0 | 12 | 8 |
| Set256K | 0 | 6 | 0 | 9 | 8 |
| Pipeline100 | 0 | 410 | 0 | 412 | 815 |
| MGet100 | 0 | 118 | 0 | 121 | 17 |
| HGetAll50 | 0 | 166 | 0 | 169 | 117 |
| Shared64 |  |  | 1 | 8 | 8 |

## SQL Server

tiberius has no transaction API, so its Transaction sends `BEGIN TRAN` and
`COMMIT` itself.

| client CPU | dbio | dbio-kinetio | tiberius |
| :--- | ---: | ---: | ---: |
| QueryRow | 18.4 µs | **18.1 µs** | 51.6 µs |
| Rows1000Batch | **135.9 µs** | 145.4 µs | 670.3 µs |
| Rows1000RPC | **137.8 µs** | 144.9 µs | 680.4 µs |
| Exec | **21.4 µs** | 24.0 µs | 53.6 µs |
| Transaction | 78.8 µs | **74.4 µs** | 197.2 µs |

| wall | dbio | dbio-kinetio | tiberius |
| :--- | ---: | ---: | ---: |
| QueryRow | 116.2 µs | **112.4 µs** | 132.6 µs |
| Rows1000Batch | **537.9 µs** | 604.5 µs | 846.4 µs |
| Rows1000RPC | **463.8 µs** | 549.6 µs | 879.7 µs |
| Exec | 394.0 µs | **390.9 µs** | 404.4 µs |
| Transaction | 800.9 µs | **695.0 µs** | 844.9 µs |

| allocations | dbio | dbio-kinetio | tiberius |
| :--- | ---: | ---: | ---: |
| QueryRow | 1 | 1 | 42 |
| Rows1000Batch | 0 | 0 | 4026 |
| Rows1000RPC | 0 | 0 | 4036 |
| Exec | 0 | 0 | 25 |
| Transaction | 0 | 0 | 72 |

## MongoDB

FindOne decodes into owned strings on both sides, Find1000 into borrowed ones.
InsertMany1000 empties the collection first, in the same operation.

| client CPU | dbio | dbio-kinetio | mongodb |
| :--- | ---: | ---: | ---: |
| FindOne | **16.3 µs** | 17.8 µs | 34.8 µs |
| Find1000 | **172.3 µs** | 184.9 µs | 484.9 µs |
| InsertMany1000 | **134.2 µs** | 144.0 µs | 739.4 µs |

| wall | dbio | dbio-kinetio | mongodb |
| :--- | ---: | ---: | ---: |
| FindOne | **47.7 µs** | 49.0 µs | 69.0 µs |
| Find1000 | **372.1 µs** | 401.4 µs | 811.9 µs |
| InsertMany1000 | **4.80 ms** | 4.81 ms | 5.52 ms |

| allocations | dbio | dbio-kinetio | mongodb |
| :--- | ---: | ---: | ---: |
| FindOne | 4 | 4 | 94 |
| Find1000 | 0 | 0 | 1152 |
| InsertMany1000 | 0 | 0 | 8194 |

## ScyllaDB

One shard, one connection.

| client CPU | dbio | dbio-kinetio | scylla |
| :--- | ---: | ---: | ---: |
| QueryRow | **15.7 µs** | 16.5 µs | 21.5 µs |
| Rows1000 | **114.1 µs** | 128.5 µs | 118.2 µs |
| Insert | **15.8 µs** | 16.7 µs | 21.6 µs |
| Batch100 | **33.3 µs** | 34.3 µs | 43.6 µs |

| wall | dbio | dbio-kinetio | scylla |
| :--- | ---: | ---: | ---: |
| QueryRow | **49.0 µs** | 49.8 µs | 55.2 µs |
| Rows1000 | 1.11 ms | 1.13 ms | **1.06 ms** |
| Insert | **51.3 µs** | 51.7 µs | 58.4 µs |
| Batch100 | 465.6 µs | **457.2 µs** | 488.8 µs |

| allocations | dbio | dbio-kinetio | scylla |
| :--- | ---: | ---: | ---: |
| QueryRow | 0 | 0 | 8 |
| Rows1000 | 0 | 0 | 1007 |
| Insert | 0 | 0 | 3 |
| Batch100 | 0 | 0 | 8 |

## ClickHouse

dbio speaks the native protocol over TCP, in columns; the clickhouse crate
speaks HTTP with RowBinary, in rows, here with its schema validation off (its
fastest setting). Neither compresses.

| client CPU | dbio | dbio-kinetio | clickhouse |
| :--- | ---: | ---: | ---: |
| QueryRow | **81.4 µs** | 101.5 µs | 103.5 µs |
| Rows1000 | **132.5 µs** | 147.7 µs | 133.0 µs |
| Rows100000 | 6.00 ms | 6.35 ms | **2.83 ms** |
| Insert10000 | 590.8 µs | 586.0 µs | **341.6 µs** |

| wall | dbio | dbio-kinetio | clickhouse |
| :--- | ---: | ---: | ---: |
| QueryRow | **2.08 ms** | 2.16 ms | 2.34 ms |
| Rows1000 | **1.71 ms** | 1.74 ms | 2.03 ms |
| Rows100000 | 10.60 ms | 11.02 ms | **9.06 ms** |
| Insert10000 | 1.73 ms | **1.72 ms** | 1.83 ms |

| allocations | dbio | dbio-kinetio | clickhouse |
| :--- | ---: | ---: | ---: |
| QueryRow | 1 | 1 | 75 |
| Rows1000 | 0 | 0 | 74 |
| Rows100000 | 0 | 0 | 81 |
| Insert10000 | 0 | 0 | 85 |
