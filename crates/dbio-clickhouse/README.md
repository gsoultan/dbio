# dbio-clickhouse

ClickHouse, over its native protocol, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

| | |
| :--- | :--- |
| **Connect** | `clickhouse://user:pass@host:9000/database` (or `tcp://`) URLs, connect and I/O timeouts; any other URL parameter is a setting sent with every query (`max_execution_time=60`). The native TCP protocol, revision 54465, with `compress=lz4` for LZ4-compressed blocks (CityHash128 checksums verified both ways), or `compress=zstd` (`compress_zstd()`) for the server's blocks in ZSTD, tighter on a slow link. TLS with the `tls` feature (`tls=verify`, `verify-ca`, `insecure`, `tls_ca`, `tls_server_name`) for the server's secure port, 9440 |
| **Statements** | the same API as the other drivers: `execute`, `query` (streamed block by block), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, tuples or `&[&dyn ToSql]` bound to `?`. Numbers, bools and NULL go into the SQL as literals; everything else is a server-side parameter (`{p1:String}`), never spliced into the SQL. A server error leaves the connection usable; rows dropped part-way are read to the end, the server told to cancel after three blocks |
| **Inserts** | `insert("INSERT INTO t [(columns)]")`, then `append` a tuple per row and `end`: rows are encoded column by column into native blocks of `insert_block_rows` (1,048,576 by default), sent as they fill; a row that does not fit its columns is refused whole and the insert goes on. `LowCardinality` columns are sent as their inner type, which the server converts |
| **Types** | every integer width up to 256 bits (checked narrowing), `Float32/64`, `BFloat16`, `Bool`, `String`, `FixedString`, `Decimal32` to `256` (exact `Decimal` or `f64`), `Date`, `Date32`, `DateTime`, `DateTime64` (any precision and time zone, as `Timestamp`, `Date` or `SystemTime`), `UUID`, `IPv4`, `IPv6`, `Enum8/16` (by name or number), `Nullable`, `LowCardinality`, `Array` (as `Vec`, or an `Array` view that borrows the block), `Map` (`HashMap`, `BTreeMap`), `Tuple` (named too), `Nested`, `Point`, `Ring` and the other geo types, `JSON` (as text by default; read natively with the setting `output_format_native_write_json_as_string=0`: `Value::json` gives the object, its typed paths as their types and the rest as `Dynamic` values, `get(path)` and `iter()`, each block naming its own paths), `Variant` (read natively: `get` reads the type a row holds, `Value::variant` says which it is), `Dynamic` (read natively in the flattened form each block names its types in: `get` reads the type a row holds, `Value::dynamic` gives its type's name; a JSON path, `j.a.b`, is one), intervals. `AggregateFunction` states of `count`, `sum`, `sumWithOverflow`, `avg`, `min`, `max`, `any`, `anyLast` and `uniqExact` (and their `-If`), read into the value each finalizes to (`sum` in its sum type, `avg` a float, a `min` of no rows NULL), as kept in an `AggregatingMergeTree` or returned by `-State`. Sparse columns (`ratio_of_defaults_for_sparse_serialization`) arrive as the server stores them, only their non-default values on the wire, and read as the dense column would. Values borrow the block: `&str` and `&[u8]` cost nothing |
| **Change data capture** | `poll_stream()`: ClickHouse keeps no change log, so a table's new rows are found by polling on cursor columns compared as a tuple (an insertion time, a sequence or a `ReplacingMergeTree` version, then a key), in the cursor's order, a batch at a time with rows tied on the cursor kept together. `ReplacingMergeTree` rows as replaces, an `is_deleted` row as a delete; a lag that holds back rows still being written; settings per poll. Each change carries its position (the cursor as a JSON array, as caduceus writes it) to resume after. A poll's rows are read in place, allocating nothing once warm. Mutations and lightweight deletes, which change rows in place, are not seen |
| **Queries in flight** | `set_query_id` names the next query; `kill_query(id)` stops one from another connection (`KILL QUERY ... SYNC`). `progress()` on the connection and on `Rows` adds up the server's Progress packets: rows and bytes read and written, rows and bytes to read, time taken. With `send_logs_level=debug` (or any level) the server's log lines for each query come back as `server_logs()`, 10,000 kept a query |
| **External tables** | `ExternalTable::new("ids", &[("id", "UInt64")])`, `append` rows, then `external_table(&t)` sends it with the next statement, which reads it by name like a temporary table: no round trip to create and fill one. Its buffers are kept, so a warm one allocates nothing |
| **More** | `affected_rows` (the rows an `INSERT` wrote, from the server's own count), `server_version`, `server_timezone`, `ping`, `check_conn`, a pool |

### Performance

On the workloads of caduceus's `benchmarks/clickhouse_test.go` (a MergeTree
table of `(id Int64, name String, created DateTime64(6), amount Float64)`,
1000 rows; 100,000 rows generated by `numbers()`; 10,000 rows inserted
into a `Null` table), one connection, one caller, no compression,
ClickHouse 25.8 on the same 4-core machine. Medians of three rounds;
details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 2.57 ms | **2.46 ms** | 2.50 ms | 226.0 µs | **99.9 µs** (−56%) | 115.4 µs | 5 / **1** (the caller's `String`) |
| Rows1000 | 2.04 ms | **2.03 ms** | 2.03 ms | 272.8 µs | **128.2 µs** (−53%) | 158.1 µs | 1002 / **0** |
| Rows100000 | 14.29 ms | **10.20 ms** | 13.01 ms | 10.17 ms | **5.15 ms** (−49%) | 7.22 ms | 100002 / **0** |
| Insert | 3.05 ms | **2.23 ms** | 2.23 ms | 2.00 ms | **0.71 ms** (−65%) | 0.73 ms | 39774 / **0** |

## Benchmarks

The workloads of caduceus's `benchmarks/clickhouse_test.go`, one connection
and one caller, neither driver compressing:

| workload | what |
| :--- | :--- |
| QueryRow | `SELECT id, name, created, amount FROM bench_customers WHERE id = ?` on a 1000-row MergeTree table, merged to one part; `name` into a `String` as Go's `Scan` does |
| Rows1000 | the whole table, every column decoded |
| Rows100000 | 100,000 rows of the same four columns generated by `numbers()` |
| Insert | 10,000 rows of the same columns sent as native blocks into a `Null` table |

ClickHouse 25.8.33 on the same 4-core Linux machine, over 127.0.0.1.
caduceus at e297ee3 (its native `clickhouse.Conn`) on Go 1.24.7; dbio-clickhouse
from this repository, blocking and on kinetio (`KINETIO_SPIN_US=0`). The two
ran alternately, three rounds of two seconds a workload; each cell is the
median. The row workloads read `name` as `&str`, borrowed from the block.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 2.57 ms | **2.46 ms** | 2.50 ms | 226.0 µs | **99.9 µs** (−56%) | 115.4 µs | 5 / **1** (the caller's `String`) |
| Rows1000 | 2.04 ms | **2.03 ms** | 2.03 ms | 272.8 µs | **128.2 µs** (−53%) | 158.1 µs | 1002 / **0** |
| Rows100000 | 14.29 ms | **10.20 ms** | 13.01 ms | 10.17 ms | **5.15 ms** (−49%) | 7.22 ms | 100002 / **0** |
| Insert | 3.05 ms | **2.23 ms** | 2.23 ms | 2.00 ms | **0.71 ms** (−65%) | 0.73 ms | 39774 / **0** |

The server's own time, about 2 ms a query on this machine, is most of the
wall time of every workload but Rows100000, and it moved by ±10% from round
to round. Rows1000's wall time is the median of seven rounds: in three
rounds dbio's median was 2.02 ms against caduceus's 1.95 ms, in four more,
run back to back, 2.09 ms against 2.21 ms. The client's CPU did not move.

A block is read whole into the connection's buffer and its rows are served
in place: no value is copied or decoded until it is asked for, and the
buffer and the column decoders are kept for the next block. An insert
encodes each value straight into its column's buffer.

### Running it

    # dbio
    CLICKHOUSE_URL=clickhouse://user:pass@127.0.0.1:9000/db cargo run --release -p dbio-clickhouse --example bench ClickHouse

    # caduceus, from its repository
    cd benchmarks && CLICKHOUSE_DSN=clickhouse://user:pass@127.0.0.1:9000/db go test -run x \
        -bench 'ClickHouse(QueryRow|Rows1000|Rows100000|Insert)/caduceus$' -benchtime 2s -benchmem .

## Still to come

- `AggregateFunction` states of other functions (`quantile`, `uniq`,
  `groupArray` and the rest): each has a format of its own, with no
  generic description; `finalizeAggregation` or `-Merge` in the query
  returns the value. Inserts of states: `INSERT ... SELECT` with `-State`.
- Inserts into `Variant` and `Dynamic` columns; insert into the value's own
  type and let the server convert. Inserts of `Map`, `Tuple` and `Nested`
  built from columns rather than rows.
