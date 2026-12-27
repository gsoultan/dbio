# dbio-cassandra

Cassandra and ScyllaDB, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_cassandra::{BatchKind, Conn, List};

let mut conn = Conn::connect("cassandra://app:secret@db:9042/shop")?;
conn.execute("INSERT INTO items (id, name, tags) VALUES (?, ?, ?)", &(1, "widget", ["a", "b"]))?;
let mut rows = conn.query("SELECT name, tags FROM items WHERE id = ?", &(1,))?;
while let Some(r) = rows.next()? {
    let name: &str = r.get("name")?; // points into the read buffer: no copy
    let tags: List<&str> = r.get(1)?;
}
let mut b = conn.batch(BatchKind::Unlogged);
b.add("UPDATE items SET name = ? WHERE id = ?", &("gadget", 1));
b.send()?;
```

| | |
| :--- | :--- |
| **Connect** | `cassandra://` (or `scylla://`, `cql://`) URLs with one or more hosts, tried in turn; connect and I/O timeouts, consistency and serial consistency, page size. Native protocol v4 and v5 (`protocol_version=5`, or `auto` for v5 where the node speaks it: v5's segments with their CRC24 and CRC32 checks, LZ4 per segment, the result metadata id that lets a prepared statement follow a changed table in the same reply, v5's failure maps), `PasswordAuthenticator` (SASL PLAIN), LZ4 and Snappy frame compression (`compression=lz4`, `compression=snappy`). TLS with the `tls` feature: `tls`, `tls_ca`, `tls_server_name` |
| **Statements** | `execute`, `query` (rows streamed page by page: the next page is asked for when the last row of this one is read), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`; parameters as tuples or `&[&dyn ToCql]`. A statement with parameters is prepared once, cached by its CQL (LRU, 512 by default) and executed without its result metadata; an unprepared or changed statement is prepared again and retried, up to 8 times, and a schema change clears the cache. `prepare` for statements kept apart |
| **Session** | `Session::connect` takes the whole cluster: it reads the nodes from `system.local` and `system.peers` and each keyspace's replication, registers for topology, status and schema events, and keeps a pool of connections to each node (`conns_per_host`). A statement whose partition key is bound goes to a replica of its partition: the key hashed with Murmur3, the replicas placed as Cassandra places them (`SimpleStrategy`, `NetworkTopologyStrategy` with racks, `EverywhereStrategy`), spread over in turn but for lightweight transactions. On ScyllaDB each node's connections are spread over its shards and a statement goes to the shard that owns its token, and tables on tablets are routed by the tablets the nodes name. `local_dc` first, nodes down last with a growing backoff. A node that fails is passed over: always if the statement was not sent, and for reads and `idempotent` writes if it was; overloaded, bootstrapping and unavailable answers go to the next node too. With the `socket2` feature (blocking) or on kinetio, shard connections go through the shard-aware port (below). A schema change waits for the nodes to agree on it. `execute`, `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, `conn_for` (a routed connection, for rows as they come or a batch), `nodes`, `replicas`. Safe to share between threads; kinetio's is per core |
| **Speculative execution** | `speculative_execution(Some(delay))` or `speculative_delay_ms=`: on a `Session`, a read, or a write marked `idempotent`, that its node has not answered within the delay goes to the plan's next node too; the first answer wins and the other request is dropped, its connection closed. Never for a lightweight transaction. On the blocking `Session`, whose thread waits on one socket at a time, the two requests are read in turn, a slice of the delay each (a quarter, 100 µs to 2 ms), an answer that comes in pieces resumed where it stopped; the race is bounded by the I/O timeout. `speculative_executions()` counts them. Armed, it allocates nothing until it fires |
| **Tracing** | `set_tracing` on a connection or a session, `trace_id`, `execute_traced`, and `trace` to read what each node recorded from `system_traces`, waiting for the coordinator to finish writing it |
| **Batch** | logged, unlogged and counter batches in one frame, of prepared statements |
| **Lightweight transactions** | `execute` and a batch's `send` return whether an `IF` condition applied |
| **Types** | every CQL type: integers to `varint`, `float`, `double`, `decimal`, `boolean`, `text`/`ascii`, `blob`, `uuid`/`timeuuid`, `inet`, `timestamp`, `date`, `time`, `duration`, `counter`, lists, sets, maps, tuples, user-defined types and vectors; `Option` for null and `Unset` to leave a column alone. Collections and UDTs are read in place (`List`, `Map`, `Udt`) |
| **Change data capture** | ScyllaDB's CDC log tables: `cdc_stream` reads the `keyspace.table`s named, from now, a saved position or the oldest change the logs keep. It follows the CDC generations and their streams, reads every stream a window of time at a time, staying a confidence window (30 s by default) behind the present so late timestamps still land, and merges them in time order. A `CdcStream` yields `Change` (insert, update, a row's, a range's or a partition's deletion, with the log row, the pre-image and post-image when the table keeps them, and which columns the write set to null, each a `Row` typed with `get` as a query's) and `Commit` after the last change of each write, whose `cdc$time` is the position to save. Once warm, a change allocates nothing |
| **Commit-log CDC** | Apache Cassandra's own CDC, read from a node's `cdc_raw` directory (`cdc_enabled: true` in cassandra.yaml, `WITH cdc = true` on the tables): `commitlog_stream` reads the segments Cassandra hard-links there, up to what each `_cdc.idx` says is synced, in order, then the next segment. Commit log versions 6 to 8 (Cassandra 3.0 to 5.0), uncompressed or LZ4, Snappy and Deflate compressed, every CRC checked. The connection reads `system_schema` to type the mutations, and again when one names a table or column it has not seen. A `CommitLogStream` yields `LogChange` (insert, update, a row's, a range's, the static row's or a partition's deletion, with its keys, the columns written, each typed with `get` as a query's columns are, collections and user-defined types included, and the columns set to null or deleted) and `LogCommit` after each mutation, whose `segment:section:end` position is what to save and to resume after. `ack` can remove the complete segments before a position (`delete_acked`), so `cdc_raw` does not fill up and block writes. The tables are `keyspace.table` or `keyspace.*`; a table without `cdc = true` is refused. Every node writes its own commit log: run a stream on each, beside it. Once warm, a change allocates nothing |
| **More** | `use_keyspace`, `ping`, server errors with their code and details (`is_timeout`, `is_retryable`), `check_conn`, a pool |

### Performance

One connection, one caller, Cassandra 5.0 on the same 4-core machine,
against caduceus's `cassandra` package. Medians of three rounds; details in
[BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 525 µs | **364 µs** | 373 µs | 161 µs | **33.7 µs** (−79%) | 38.2 µs | 50 / **0** |
| Rows1000 | 5.49 ms | **4.49 ms** | 4.52 ms | 1.51 ms | **188 µs** (−88%) | 197 µs | 12777 / **0** |
| Insert | 516 µs | **361 µs** | 376 µs | 168 µs | **35.2 µs** (−79%) | 40.3 µs | 41 / **0** |
| Batch100 | 1.77 ms | **1.40 ms** | 1.42 ms | 516 µs | **66.5 µs** (−87%) | 72.0 µs | 1649 / **0** |

## Benchmarks

caduceus has no Cassandra benchmark of its own, so the same four workloads
run against its `cassandra` package's public API, from a Go benchmark kept
outside its repository (below). The table: `(p int, c int, name text,
amount double, tags list<text>, PRIMARY KEY (p, c))`, a partition of 1000
rows.

| workload | what |
| :--- | :--- |
| QueryRow | one row by its key, every column decoded |
| Rows1000 | a partition of 1000 rows, every column of each decoded (one page) |
| Insert | one `INSERT` with five parameters |
| Batch100 | an unlogged batch of 100 `INSERT`s |

Cassandra 5.0.9 (one node, `PasswordAuthenticator`) on the same 4-core
Linux machine, over 127.0.0.1 without TLS or compression. caduceus e297ee3
on Go 1.27.5, whose `Session` also keeps a control connection and routes by
token; dbio-cassandra from this repository, one connection, blocking and on
kinetio (`KINETIO_SPIN_US=0`). In turn, three rounds; each cell is the
median. dbio reads `name` and the tags as `&str`, borrowed from the read
buffer; caduceus scans into a `string` and a `[]string`.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryRow | 525 µs | **364 µs** | 373 µs | 161 µs | **33.7 µs** (−79%) | 38.2 µs | 50 / **0** |
| Rows1000 | 5.49 ms | **4.49 ms** | 4.52 ms | 1.51 ms | **188 µs** (−88%) | 197 µs | 12777 / **0** |
| Insert | 516 µs | **361 µs** | 376 µs | 168 µs | **35.2 µs** (−79%) | 40.3 µs | 41 / **0** |
| Batch100 | 1.77 ms | **1.40 ms** | 1.42 ms | 516 µs | **66.5 µs** (−87%) | 72.0 µs | 1649 / **0** |

The wall time is mostly the server's: a single-node Cassandra answers a
read by key in about 0.3 ms.

### Running it

    # dbio
    CASSANDRA_URL='cassandra://user:pass@127.0.0.1:9042/keyspace' \
        KINETIO_SPIN_US=0 cargo run --release -p dbio-cassandra --example bench Cass

    # caduceus: save the file below as cassandra/zz_bench_test.go in its
    # repository, then
    cd cassandra && CASSANDRA_URL='cassandra://user:pass@127.0.0.1:9042/keyspace' \
        go test -run x -bench ZZCass -benchtime 2s .

```go
package cassandra

import (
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

func BenchmarkZZCass(b *testing.B) {
	s := liveSession(b) // from live_test.go: keyspace caduceus
	ctx := b.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS bench",
		"CREATE TABLE bench (p int, c int, name text, amount double, tags list<text>, PRIMARY KEY (p, c))",
	} {
		if err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	ins := "INSERT INTO bench (p, c, name, amount, tags) VALUES (?, ?, ?, ?, ?)"
	for i := 0; i < 1000; i += 100 {
		bt := &Batch{Type: UnloggedBatch}
		for j := i; j < i+100; j++ {
			bt.Add(ins, 1, j, "customer", 1.5, []string{"a", "b"})
		}
		if err := s.ExecBatch(ctx, bt); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("QueryRow", func(b *testing.B) {
		zzRun(b, func(i int) {
			var c int
			var name string
			var amount float64
			var tags []string
			if err := s.QueryRow(ctx, "SELECT c, name, amount, tags FROM bench WHERE p = ? AND c = ?", 1, i%1000).
				Scan(&c, &name, &amount, &tags); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Rows1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			it := s.Query(ctx, "SELECT c, name, amount, tags FROM bench WHERE p = ?", 1)
			n := 0
			for it.Next() {
				var c int
				var name string
				var amount float64
				var tags []string
				if err := it.Scan(&c, &name, &amount, &tags); err != nil {
					b.Fatal(err)
				}
				n++
			}
			if err := it.Close(); err != nil || n != 1000 {
				b.Fatal(err, n)
			}
		})
	})
	b.Run("Insert", func(b *testing.B) {
		zzRun(b, func(i int) {
			if err := s.Exec(ctx, ins, 2, i%1000, "customer", 1.5, []string{"a", "b"}); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Batch100", func(b *testing.B) {
		zzRun(b, func(i int) {
			bt := &Batch{Type: UnloggedBatch}
			for j := 0; j < 100; j++ {
				bt.Add(ins, 3, j, "customer", 1.5, []string{"a", "b"})
			}
			if err := s.ExecBatch(ctx, bt); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## The shard-aware port

ScyllaDB hands a connection on its shard-aware port (`19042`, and
`19142` for TLS) to the shard its source port names: `port % shards`. A
session reads the port from the node's first connection and opens each
shard's connections there from a source port in 49152–65535 chosen for
that shard, so a connection lands on its shard the first time instead of
being opened and dropped until one does. A port another socket holds is
skipped. If the port cannot be reached, or a NAT on the way rewrites
source ports (the node then reports another shard), the pool goes back to
the normal port and retries as before.

The kinetio API binds through kinetio. The blocking API needs the
`socket2` feature, since `std` cannot bind before connecting without
`unsafe` code; without it, the blocking API uses the normal port.
