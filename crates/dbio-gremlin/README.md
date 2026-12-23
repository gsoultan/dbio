# dbio-gremlin

Gremlin Server, JanusGraph, Amazon Neptune (GraphSON 3 or GraphBinary 1 over WebSocket), part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_gremlin::{Conn, Vertex};

let mut conn = Conn::connect("gremlin://localhost:8182/gremlin")?;
let mut results = conn.submit("g.V().has('person', 'age', gt(age))", &(("age", 30),))?;
while let Some(v) = results.next()? {
    let v: Vertex = v.get()?;
    let name: &str = v.value("name")?; // points into the reply: no copy
}
```

| | |
| :--- | :--- |
| **Connect** | `gremlin://user:pass@host:8182/gremlin` (also `ws://`), `gremlins://` (also `wss://`) for TLS with the `tls` feature; the traversal source scripts know as `g`, the server's evaluation timeout, headers for the WebSocket upgrade, connect and I/O timeouts, a bound on a message's size, the format (`serializer=graphson`, the default, or `serializer=graphbinary`; `Config::serializer`). A server that asks for a login gets SASL PLAIN. Amazon Neptune's IAM authentication: the upgrade signed with AWS Signature Version 4 (`neptune_iam(region)` or `?aws_region=` with the keys from the environment, read at each connect, or `aws_sigv4` with keys given), or by a function of your own (`sign_upgrade`) |
| **Scripts** | `submit` (one write; the results come as the server's batches arrive, each read whole and lent until the next call), `query_one`, `query_opt`, `query_all`, `for_each`, `execute`. Bindings as tuples of `(name, value)`, a slice of `(&str, &dyn ToValue)`, `Props` or a map. Results let go of part-way are read off before the next script |
| **Traversals** | `Bytecode`: a traversal's steps sent as GraphSON bytecode (op `bytecode`), as TinkerPop's language variants send them, with no script to compile and nothing to inject. Steps and source instructions take any value, predicates (`P::gt`, `P::within`, `P::between`, `P::and`, text predicates such as `P::starting_with`), enums (`Enum::t("label")`, `Enum::order("desc")`, ...) and anonymous traversals. `traverse`, `traverse_one`, `traverse_opt`, `traverse_all`, `traverse_for_each`, `traverse_execute`. A `Bytecode` cleared and rebuilt reuses its buffers |
| **Sessions** | `begin_session(manage_transaction)`: the scripts and traversals after it run in one session, in order, keeping the variables scripts leave; `commit` and `rollback` (`tx().commit()` as bytecode) when the server does not manage the transaction; `end_session` closes it, rolling back what was not committed. A pooled connection let go of in a session is closed, not lent again |
| **Types** | GraphSON 3 and GraphBinary 1, the same `Value`s from either: null, booleans, the integer types (checked into narrower ones), floats with NaN and the infinities, `BigInteger` and `BigDecimal` as their digits, strings, UUIDs, dates, byte buffers, lists, sets, maps with keys of any type, bulk sets, vertices with their properties and meta-properties, edges, paths, traversers (a value standing for its bulk), tokens, and any other typed value as it came. All read in place, as they are asked for; an id read back goes out as it came |
| **GraphBinary** | A reply is checked whole when it comes (every length against the message, nesting bounded, strings as UTF-8) and then read in place like a GraphSON one; the values with no text of their own in the message (a UUID, a big number, a byte buffer) get it then, in a buffer the connection keeps, so they lend `&str` as before, and an element's id gets its GraphSON, so `id_json` works the same. Requests, bindings and bytecode are written as GraphSON and rewritten as GraphBinary into a second kept buffer: one write, and nothing allocated once warm. Not read: custom types (such as JanusGraph's edge ids, which need GraphSON) and graphs; Java time types (`Duration`, `OffsetDateTime`, ...) come as `Typed` with their type's name. Against Gremlin Server 3.7.3 it takes 28 to 38% less client CPU than GraphSON on the 1000-row and 100-vertex benchmarks, and about the same on single queries and writes |
| **Change data capture** | `poll_stream`: a label's vertices (`PollOptions::vertices`) or edges (`PollOptions::edges`) followed by polling, one bytecode traversal a poll: those whose cursor property (one that grows with every write) is past the last one handed on, ordered by it and a tie-break (the element id unless set), a batch at a time, waiting an interval after a poll that found nothing. A `filter` traversal, soft deletes (`deleted`) as deletes, `replacing` for updates. Each change carries its position, `after` resumes there; `next_timeout` bounds the wait. Polls and their results allocate nothing once warm |
| **More** | `ping` (a WebSocket ping), the server's status and the exceptions it names, `check_conn`, a pool |

### Performance

One connection, one caller, Gremlin Server 3.7.3 with TinkerGraph on the
same 4-core machine, against caduceus's `gremlin` package. Medians of three
rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryOne | 340 µs | 294 µs | **284 µs** | 129 µs | **33.8 µs** (−74%) | 34.9 µs | 111 / **0** |
| Rows1000 | 10.17 ms | **2.10 ms** | 2.15 ms | 10.69 ms | **1.11 ms** (−90%) | 1.17 ms | 47527 / **0** |
| Vertices100 | 4.26 ms | **1.24 ms** | 1.25 ms | 3.92 ms | **367 µs** (−91%) | 374 µs | 15442 / **0** |
| Write | 283 µs | 275 µs | **266 µs** | 90.0 µs | **29.8 µs** (−67%) | 32.2 µs | 45 / **0** |

## Benchmarks

Gremlin Server 3.7.3 (Apache TinkerPop's distribution, its default
`conf/gremlin-server.yaml`: an empty TinkerGraph bound to `g`, GraphSON 3)
on the same 4-core Linux machine, over 127.0.0.1 without TLS. caduceus
e297ee3 on Go 1.27.5; dbio-gremlin from this repository, one connection,
blocking and on kinetio (`KINETIO_SPIN_US=0`). In turn, three rounds; each
cell is the median. The graph has 1000 `bench` vertices of
`(bid, name, amount)`. dbio reads `name` as `&str`, borrowed from the reply;
caduceus decodes every value into Go values.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryOne | 340 µs | 294 µs | **284 µs** | 129 µs | **33.8 µs** (−74%) | 34.9 µs | 111 / **0** |
| Rows1000 | 10.17 ms | **2.10 ms** | 2.15 ms | 10.69 ms | **1.11 ms** (−90%) | 1.17 ms | 47527 / **0** |
| Vertices100 | 4.26 ms | **1.24 ms** | 1.25 ms | 3.92 ms | **367 µs** (−91%) | 374 µs | 15442 / **0** |
| Write | 283 µs | 275 µs | **266 µs** | 90.0 µs | **29.8 µs** (−67%) | 32.2 µs | 45 / **0** |

QueryOne reads one vertex, by its id (a binding), projected to a map of its
three properties; Rows1000 reads 1000 maps of three entries that the script
makes up, which the server sends in 16 messages of 64; Vertices100 reads 100
vertices whole, by a list of ids (a binding), and their properties; Write
sets a property, the value a binding. Gremlin Server compiles each script
once and caches it, so the wall time is mostly the server's running it.

### Running it

    # dbio: makes the vertices
    GREMLIN_URL='gremlin://127.0.0.1:8182/gremlin' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-gremlin --example bench Gremlin

    # caduceus: save the file below as gremlin/zz_bench_test.go in its
    # repository, then
    cd gremlin && GREMLIN_URL='gremlin://127.0.0.1:8182/gremlin' \
        go test -run x -bench ZZGremlin -benchtime 2s .

```go
package gremlin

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

func BenchmarkZZGremlin(b *testing.B) {
	ctx := b.Context()
	cfg, err := ParseConfig(os.Getenv("GREMLIN_URL"))
	if err != nil {
		b.Fatal(err)
	}
	c, err := Connect(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close(ctx)
	const fixture = "g.V().hasLabel('bench').drop().iterate(); " +
		"(0..999).collect { g.addV('bench').property('bid', it).property('name', 'customer').property('amount', 1.5d).next().id() }"
	raw, err := c.Submit(ctx, fixture, nil)
	if err != nil || len(raw) != 1000 {
		b.Fatal(err, len(raw))
	}
	ids := make([]int64, 1000)
	for i, v := range raw {
		ids[i] = v.(int64)
	}
	first := make([]any, 100)
	for i := range first {
		first[i] = ids[i]
	}
	const one = "g.V(vid).project('bid', 'name', 'amount').by('bid').by('name').by('amount')"
	const rows = "(0..999).collect { [i: it, name: 'customer', amount: it * 1.5d] }"
	const vertices = "g.V(vids)"
	const set = "g.V(vid).property('amount', a).iterate()"
	b.Run("QueryOne", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Submit(ctx, one, map[string]any{"vid": ids[i%1000]})
			if err != nil || len(r) != 1 {
				b.Fatal(err)
			}
			m := r[0].(map[any]any)
			if m["bid"].(int32) != int32(i%1000) {
				b.Fatal(m)
			}
			_ = m["name"].(string)
			_ = m["amount"].(float64)
		})
	})
	b.Run("Rows1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Submit(ctx, rows, nil)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for _, x := range r {
				m := x.(map[any]any)
				_ = m["i"].(int32)
				n += len(m["name"].(string))
				_ = m["amount"].(float64)
			}
			if n != 8000 {
				b.Fatal(n)
			}
		})
	})
	b.Run("Vertices100", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.Submit(ctx, vertices, map[string]any{"vids": first})
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for _, x := range r {
				v := x.(Vertex)
				_ = v.Properties["bid"][0].Value.(int32)
				n += len(v.Properties["name"][0].Value.(string))
				_ = v.Properties["amount"][0].Value.(float64)
			}
			if n != 800 {
				b.Fatal(n)
			}
		})
	})
	b.Run("Write", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.Submit(ctx, set, map[string]any{"vid": ids[1], "a": 2.5}); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## Not supported

GraphBinary's custom types (`0x00`: JanusGraph's `RelationIdentifier`, an
edge id there) and whole graphs (`0x10`), whose bytes cannot be skipped
without the server's own code: a reply with one is refused with an error.
Use GraphSON with JanusGraph edges.
