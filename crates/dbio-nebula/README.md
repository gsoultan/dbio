# dbio-nebula

NebulaGraph 3.x (Thrift), part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_nebula::{Conn, Vertex};

let mut conn = Conn::connect("nebula://root:nebula@db:9669/social")?;
let rs = conn.execute("MATCH (v:person) WHERE v.person.age > $age RETURN v, v.person.name AS name", &(("age", 30),))?;
for row in rs.rows() {
    let v: Vertex = row.get(0)?;
    let name: &str = row.get("name")?; // points into the reply: no copy
}
```

| | |
| :--- | :--- |
| **Connect** | `nebula://user:pass@host1,host2/space` and `nebulas://` for TLS; the hosts are tried in turn, each connection starting at the next; connect and I/O timeouts, a bound on the reply's size. TLS with the `tls` feature |
| **Statements** | `execute` (one write, one reply read whole; the `ResultSet` borrows it), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`; latency, space, partial success and its warning. Parameters as tuples of `(name, value)`, a slice of `(&str, &dyn ToValue)`, `Props` or a map |
| **Types** | null (with its reason), booleans, integers (checked into narrower ones), floats, strings, lists, sets, maps; vertices with their tags, edges and paths; date, time, date-time, duration; geography points, line strings and polygons; nested data sets. All read in place, as they are asked for |
| **JSON and plans** | `execute_json` (`executeJson`, with parameters too), the server's JSON borrowed from the reply; an EXPLAIN's or a PROFILE's plan as a value (`ResultSet::plan`: nodes, descriptions, profiles, branches, dependencies), the server's comment on a statement; `client_version` (`verifyClientVersion`) for servers that let only listed versions in |
| **Meta and storage** | `Meta`, the meta service's own API: `spaces`, `space`, `tags` and `edges` with their schemas, `hosts`, `parts` (each partition's hosts), following a moved leader; `scan_vertices` and `scan_edges` read a space straight from its storage hosts, partition by partition, a page at a time, following a moved partition leader, allocation-free once warm |
| **Change data capture** | `poll_stream`: a tag's vertices (`PollOptions::vertices`) or an edge type's edges (`PollOptions::edges`) by polling, one `MATCH` a poll, in the order of a cursor property (a timestamp, a sequence) and a tie-break (the vertex id, or a property), a `batch` at a time, waiting an `interval` after an empty poll; from now, `from_beginning` or `after` a saved position (the two values as a JSON array); a `filter` condition, `replacing` and a `deleted` flag for soft deletes. Needs an index on the cursor property. Allocation-free once warm. `DELETE`, and updates that leave the cursor, are not seen |
| **More** | `ping`, the server's error codes (`code`), the session's space and time zone, a lost session closing its connection, sign-out on close and on drop, or by the next connection of the same `Config` or pool for one that broke or was given up part-way, `check_conn`, a pool |

### Performance

One connection, one caller, NebulaGraph 3.8 on the same 4-core machine,
against caduceus's `nebula` package. Medians of three rounds (five for
QueryOne's wall time); details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryOne | 1.44 ms | **1.36 ms** | 1.38 ms | 107 µs | **36.7 µs** (−66%) | 40.6 µs | 52 / **0** |
| Rows1000 | 3.01 ms | **1.27 ms** | 1.28 ms | 2.62 ms | **210 µs** (−92%) | 218 µs | 18517 / **0** |
| Vertices100 | 2.37 ms | 1.86 ms | **1.77 ms** | 747 µs | **117 µs** (−84%) | 119 µs | 5025 / **0** |
| Write | 927 µs | 884 µs | **771 µs** | 93.0 µs | 29.7 µs | **29.1 µs** (−69%) | 17 / **0** |

## Benchmarks

NebulaGraph 3.8.0 (Docker, `vesoft/nebula-{metad,storaged,graphd}:v3.8.0`,
one of each) on the same 4-core Linux machine, over 127.0.0.1 without TLS.
caduceus e297ee3 on Go 1.27.5; dbio-nebula from this repository, one
connection, blocking and on kinetio (`KINETIO_SPIN_US=0`). In turn, three
rounds; each cell is the median, but for QueryOne's wall time, the median of
five more rounds of it alone, since the server's own time varies by more
than the drivers differ. The space has 1000 `bench` vertices of
`(id int, name string, amount double)`. dbio reads `name` as `&str`,
borrowed from the reply; caduceus decodes every value into Go values.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| QueryOne | 1.44 ms | **1.36 ms** | 1.38 ms | 107 µs | **36.7 µs** (−66%) | 40.6 µs | 52 / **0** |
| Rows1000 | 3.01 ms | **1.27 ms** | 1.28 ms | 2.62 ms | **210 µs** (−92%) | 218 µs | 18517 / **0** |
| Vertices100 | 2.37 ms | 1.86 ms | **1.77 ms** | 747 µs | **117 µs** (−84%) | 119 µs | 5025 / **0** |
| Write | 927 µs | 884 µs | **771 µs** | 93.0 µs | 29.7 µs | **29.1 µs** (−69%) | 17 / **0** |

QueryOne reads a vertex's three properties by its id, a parameter;
Rows1000 reads 1000 rows of three columns that the server makes up
(`UNWIND range(0, 999)`); Vertices100 fetches 100 vertices whole and reads
their properties; Write updates a property, the value a parameter. Every
statement is one write and one reply for both drivers, so the wall time is
mostly the server's.

### Running it

    # dbio: makes the tag and the vertices
    NEBULA_URL='nebula://root:nebula@127.0.0.1:9669/space' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-nebula --example bench Nebula

    # caduceus, after dbio's run made the fixture: save the file below as
    # nebula/zz_bench_test.go in its repository, then
    cd nebula && NEBULA_URL='nebula://root:nebula@127.0.0.1:9669/space' \
        go test -run x -bench ZZNebula -benchtime 2s .

```go
package nebula

import (
	"fmt"
	"os"
	"strings"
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

func BenchmarkZZNebula(b *testing.B) {
	ctx := b.Context()
	cfg, err := ParseConfig(os.Getenv("NEBULA_URL"))
	if err != nil {
		b.Fatal(err)
	}
	c, err := Connect(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close(ctx)
	ids := make([]string, 1000)
	quoted := make([]string, 100)
	for i := range ids {
		ids[i] = fmt.Sprintf("b%d", i)
	}
	for i := range quoted {
		quoted[i] = "'" + ids[i] + "'"
	}
	const one = "MATCH (v:bench) WHERE id(v) == $id RETURN v.bench.id, v.bench.name, v.bench.amount"
	const rows = "UNWIND range(0, 999) AS i RETURN i, 'customer' AS name, i * 1.5 AS amount"
	const set = "UPDATE VERTEX ON bench 'b1' SET amount = $amount"
	fetch := "FETCH PROP ON bench " + strings.Join(quoted, ", ") + " YIELD vertex AS v"
	b.Run("QueryOne", func(b *testing.B) {
		zzRun(b, func(i int) {
			rs, err := c.Execute(ctx, one, map[string]any{"id": ids[i%1000]})
			if err != nil || len(rs.Rows) != 1 {
				b.Fatal(err)
			}
			if id, _ := rs.Rows[0][0].(int64); id != int64(i%1000) {
				b.Fatal(id)
			}
			_ = rs.Rows[0][1].(string)
			_ = rs.Rows[0][2].(float64)
		})
	})
	b.Run("Rows1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			rs, err := c.Execute(ctx, rows, nil)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for _, r := range rs.Rows {
				_ = r[0].(int64)
				n += len(r[1].(string))
				_ = r[2].(float64)
			}
			if n != 8000 {
				b.Fatal(n)
			}
		})
	})
	b.Run("Vertices100", func(b *testing.B) {
		zzRun(b, func(i int) {
			rs, err := c.Execute(ctx, fetch, nil)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for _, r := range rs.Rows {
				v := r[0].(Vertex)
				p := v.Tags[0].Props
				_ = p["id"].(int64)
				n += len(p["name"].(string))
				_ = p["amount"].(float64)
			}
			if n != 800 {
				b.Fatal(n)
			}
		})
	})
	b.Run("Write", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.Execute(ctx, set, map[string]any{"amount": 2.5}); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```
