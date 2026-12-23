# dbio-neo4j

Neo4j and Memgraph (Bolt), part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_neo4j::{Conn, Node};

let mut conn = Conn::connect("bolt://neo4j:secret@db:7687")?;
conn.execute("CREATE (:Person {name: $name})", &(("name", "Ada"),))?;
let mut rows = conn.query("MATCH (p:Person) RETURN p, p.name AS name", &())?;
while let Some(r) = rows.next()? {
    let p: Node = r.get(0)?;
    let name: &str = r.get("name")?; // points into the read buffer: no copy
}
let n: i64 = conn.execute_write(|tx| tx.query_scalar("MATCH (p:Person) RETURN count(p)", &()))?;
```

| | |
| :--- | :--- |
| **Connect** | `bolt://`, `neo4j://` and their `+s` and `+ssc` TLS forms; Bolt 5.0 to 5.8 and 4.4; basic, bearer and no auth, with a realm, and `reauth` / `reauth_bearer` to log in again as another user on the same connection (Bolt 5.1 on); notification filters (`Config::notifications`: a lowest severity, classifications turned off); database, routing context, connect and I/O timeouts, fetch size, user agent. TLS with the `tls` feature |
| **Queries** | `query` (records streamed batch by batch: RUN and the first PULL in one write, the next PULL when a batch is read), `execute` (the server discards the records; returns the summary and its counters), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, `query_with` and `execute_with` for an auto-commit query's database, bookmarks, mode, timeout, metadata and impersonated user. Parameters as tuples of `(name, value)`, a slice of `(&str, &dyn ToBolt)`, `Props` or a map |
| **Transactions** | `begin` and `begin_with` (BEGIN goes out with the first query: no round trip of its own), `commit`, `rollback`, rollback on drop; `execute_write` and `execute_read` retry transient errors with backoff for up to `max_retry_time`; bookmarks |
| **Types** | null, booleans, integers (checked into narrower ones), floats, strings, bytes, lists, maps; nodes, relationships and paths; date, time, local time, date-time (offset and zone, UTC per Bolt 5), local date-time, duration; 2D and 3D points. Strings, lists, maps and graph values are read in place |
| **Cluster** | `route` asks a server for a database's routing table (`ROUTE`). `Cluster` (blocking and kinetio) reads each database's table from the routers, sends writes to the leader and spreads reads over the followers in turn, keeps idle connections to each member, chains its transactions with bookmarks so each sees the writes before it, drops a member that does not answer and reads the table again after a leader change; its `execute_write` and `execute_read` retry on another member. Once warm, a cluster transaction allocates nothing |
| **Summaries** | `notifications` (warnings and hints, from Bolt 5.6's GQL status objects or the older notifications: code, GQL status, title, description, severity, classification, position; nothing is allocated when there are none), `plan` (the operator tree of an `EXPLAIN`, with each operator's arguments, and of a `PROFILE` with its rows, database hits and page cache counts), the server's GQL status on errors (Bolt 5.7 on) |
| **Change data capture** | `poll_stream`: a label's nodes (`PollOptions::nodes`) or a type's relationships (`PollOptions::relationships`) by polling, one query a poll, in the order of a cursor property (a timestamp set on write, a sequence) and a tie-break (the element id by default), a `batch` at a time, waiting an `interval` after an empty poll; from now, `from_beginning` or `after` a saved position (the two values as a JSON array); a `filter` condition, `replacing` and a `deleted` flag for soft deletes. Each change has its op, label, the node or relationship and its position. Allocation-free once warm. For Community, which has no CDC of its own; `DELETE`, and updates that leave the cursor, are not seen |
| **More** | `ping` (RESET), the server's errors with their code (`is_retryable`, `is_security`), `last_bookmark`, `server_agent`, `check_conn`, a pool |

### Performance

One connection, one caller, Neo4j 5.26 on the same 4-core machine, against
caduceus's `neo4j` package. Medians of three rounds; details in
[BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryOne | 576 µs | **495 µs** | 549 µs | 135 µs | **45.0 µs** (−67%) | 51.2 µs | 52 / **0** |
| Rows1000 | 5.45 ms | 4.92 ms | **4.75 ms** | 2.22 ms | 498 µs | **497 µs** (−78%) | 18775 / **0** |
| Write | 757 µs | 640 µs | **560 µs** | 145 µs | **51.1 µs** (−65%) | 52.4 µs | 26 / **0** |
| Tx | 1.42 ms | **1.27 ms** | 1.27 ms | 359 µs | **136 µs** (−62%) | 150 µs | 57 / **0** |

## Benchmarks

Neo4j 5.26 Community (Docker, `neo4j:5`) on the same 4-core Linux machine,
over 127.0.0.1 without TLS. caduceus e297ee3 on Go 1.27.5; dbio-neo4j from
this repository, one connection, blocking and on kinetio
(`KINETIO_SPIN_US=0`). Both ask for records 1000 at a time, their default.
In turn, three rounds; each cell is the median. The graph is 1000
`:Bench {id, name, amount, tags}` nodes with an index on `id`. dbio reads
`name` and the tags as `&str`, borrowed from the read buffer; caduceus
scans into a `string` and a `[]string`.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryOne | 576 µs | **495 µs** | 549 µs | 135 µs | **45.0 µs** (−67%) | 51.2 µs | 52 / **0** |
| Rows1000 | 5.45 ms | 4.92 ms | **4.75 ms** | 2.22 ms | 498 µs | **497 µs** (−78%) | 18775 / **0** |
| Write | 757 µs | 640 µs | **560 µs** | 145 µs | **51.1 µs** (−65%) | 52.4 µs | 26 / **0** |
| Tx | 1.42 ms | **1.27 ms** | 1.27 ms | 359 µs | **136 µs** (−62%) | 150 µs | 57 / **0** |

QueryOne reads a node's four properties by its key; Rows1000 all 1000;
Write sets a property on one node (the records discarded by the server);
Tx sets one on two nodes in a transaction and commits, which dbio sends as
three writes (BEGIN goes with the first query) and caduceus as three too.
The wall time is mostly the server's.

### Running it

    # dbio
    NEO4J_URL='bolt://neo4j:pass@127.0.0.1:7687' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-neo4j --example bench Neo4j

    # caduceus: save the file below as neo4j/zz_bench_test.go in its
    # repository, then
    cd neo4j && NEO4J_URL='bolt://neo4j:pass@127.0.0.1:7687' \
        go test -run x -bench ZZNeo4j -benchtime 2s .

```go
package neo4j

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

func BenchmarkZZNeo4j(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("NEO4J_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close(ctx)
	exec := func(q string, p map[string]any) {
		r, err := c.Run(ctx, q, p)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := r.Consume(ctx); err != nil {
			b.Fatal(err)
		}
	}
	exec("MATCH (n:Bench) DELETE n", nil)
	exec("UNWIND range(0, 999) AS i CREATE (:Bench {id: i, name: 'customer', amount: 1.5, tags: ['a', 'b']})", nil)
	exec("CREATE INDEX bench_id IF NOT EXISTS FOR (n:Bench) ON (n.id)", nil)
	exec("CALL db.awaitIndexes()", nil)
	const one = "MATCH (n:Bench {id: $id}) RETURN n.id, n.name, n.amount, n.tags"
	const all = "MATCH (n:Bench) RETURN n.id, n.name, n.amount, n.tags"
	const set = "MATCH (n:Bench {id: $id}) SET n.amount = $amount"
	b.Run("QueryOne", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Run(ctx, one, map[string]any{"id": i % 1000})
			if err != nil {
				b.Fatal(err)
			}
			rec, err := r.Single(ctx)
			if err != nil {
				b.Fatal(err)
			}
			var id int64
			var name string
			var amount float64
			var tags []string
			if err := rec.Scan(&id, &name, &amount, &tags); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Rows1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Run(ctx, all, nil)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for r.Next(ctx) {
				var id int64
				var name string
				var amount float64
				var tags []string
				if err := r.Scan(&id, &name, &amount, &tags); err != nil {
					b.Fatal(err)
				}
				n++
			}
			if err := r.Close(ctx); err != nil || n != 1000 {
				b.Fatal(err, n)
			}
		})
	})
	b.Run("Write", func(b *testing.B) {
		zzRun(b, func(i int) {
			exec(set, map[string]any{"id": i % 1000, "amount": 2.5})
		})
	})
	b.Run("Tx", func(b *testing.B) {
		zzRun(b, func(i int) {
			tx, err := c.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			for _, id := range []int{i % 1000, (i + 500) % 1000} {
				r, err := tx.Run(ctx, set, map[string]any{"id": id, "amount": 3.5})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := r.Consume(ctx); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```
