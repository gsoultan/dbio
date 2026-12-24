# dbio-qdrant

Qdrant, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_qdrant::{CollectionConfig, Condition, Conn, Distance, Filter, Point, Search, Value, VectorParams};

let mut conn = Conn::connect("qdrant://api-key@localhost:6334")?;
conn.create_collection(&CollectionConfig {
    name: "books",
    vectors: Some(VectorParams { size: 3, distance: Distance::Cosine, ..Default::default() }),
    ..Default::default()
})?;
let payload = [("title", Value::from("The Rust Book")), ("year", Value::from(2018))];
conn.upsert("books", &[Point { id: 1.into(), vector: &[0.1, 0.2, 0.3], payload: &payload, ..Default::default() }], true)?;
let recent = [Condition::int("year", 2018)];
let filter = Filter { must: &recent, ..Default::default() };
let search = Search { vector: &[0.1, 0.2, 0.3], filter: Some(&filter), limit: 5, with_payload: true, ..Default::default() };
let mut hits = conn.search("books", &search)?;
while let Some(hit) = hits.next()? {
    let title: &str = hit.get("title")?; // points into the response: no copy
    println!("{} {} {title}", hit.id, hit.score);
}
```

| | |
| :--- | :--- |
| **Connect** | `qdrant://api-key@host:6334`, the gRPC port (`qdrants://` with the `tls` feature, `tls=insecure` to skip the certificate check, `tls_ca`); connect and read timeouts, a bound on responses. Its own HTTP/2 (h2c, or TLS with ALPN), HPACK and protocol buffers, one connection, one call at a time or several in flight |
| **Compression** | gRPC gzip, off by default: `compress=gzip` in the URL or `Config::compress(true)`. Requests of a kilobyte or more go packed when that makes them smaller, and the server may answer packed; the packer keeps its table and both buffers between calls, so a warm connection allocates nothing. Packed answers are size-checked against `max_response_size` before they are unpacked, and their CRC is checked |
| **Custom sharding** | `CollectionConfig::custom_sharding`, then `create_shard_key` (a keyword or a number, with shard count, replication and placement), `delete_shard_key` and `shard_keys` (Qdrant 1.14 and newer). `set_shard_keys(&keys, fallback)` routes the point calls that follow (upserts, deletes, payload, get, search, query, groups, scroll, count) to those keys' shards; the selector is encoded once, and a pooled client forgets it when given back |
| **Snapshots** | `create_snapshot`, `snapshots`, `delete_snapshot` for a collection, and `create_full_snapshot`, `full_snapshots`, `delete_full_snapshot` for the whole storage: name, time, size and checksum, read where they lie |
| **Points** | `upsert` from borrowed `Point`s (dense, named and sparse vectors, payloads of JSON's kinds) or a reusable `Batch`, `get`, `delete`, `delete_where`, `set_payload`, `scroll` in pages, `count`. Payloads from JSON text too: `Point::payload_json` (an object, merged after `payload`), `Value::Json` for any one value, `set_payload_json`; the text is written straight into the request as the protobuf values it denotes, nothing built between, and text that is not JSON is refused before anything is sent |
| **Search** | `search` near a vector, named or not, with a `Filter` (`must`, `should`, `must_not`: matches, ranges, ids, empty and null fields, nested filters), limit, offset, score threshold, HNSW `ef` or exact. Each hit's id, score, payload and vectors read in place |
| **Change data capture** | `poll_stream`: a collection's points followed by polling, one `Query` a poll in the order of a numeric payload field (indexed) that grows with every write, from the last value handed on, a batch at a time, waiting an interval after a poll that found nothing. Qdrant orders ties in no order a client can ask for, so the ids handed on with the last value are left out of the next poll. A `Filter`, soft deletes (`deleted`) as deletes, `replacing` for updates, vectors if asked for. Each change carries its position, `after` resumes there; `next_timeout` bounds the wait. Polls and their points allocate nothing once warm |
| **More** | collections (unnamed, named and sparse vectors), payload indexes, `health`, `invoke` for any other call, `check_conn`, a pool |

### Performance

One client, one caller, Qdrant 1.13 (one node, in Docker) on the same
4-core machine, against caduceus's `qdrant` package. Medians of three
rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 412 µs | **165 µs** | 179 µs | 226 µs | **19.6 µs** (−91%) | 23.5 µs | 92 / **0** |
| Upsert | 846 µs | **525 µs** | 527 µs | 275 µs | **29.8 µs** (−89%) | 32.0 µs | 89 / **0** |
| Search10 | 581 µs | **300 µs** | 328 µs | 271 µs | **29.5 µs** (−89%) | 34.7 µs | 167 / **0** |
| Search100Filter | 1.16 ms | **879 µs** | 888 µs | 514 µs | **104 µs** (−80%) | 112 µs | 842 / **0** |
| Count | 576 µs | **273 µs** | 274 µs | 250 µs | **22.4 µs** (−91%) | 23.8 µs | 85 / **0** |
| Batch100 | 3.47 ms | 2.89 ms | **2.81 ms** | 488 µs | **64.3 µs** (−87%) | 74.3 µs | 199 / **0** |

## Benchmarks

Qdrant 1.13.6 (the `qdrant/qdrant:v1.13.6` image, one node, an API key)
on the same 4-core Linux machine, over 127.0.0.1, by gRPC. caduceus
e297ee3 on Go 1.27.5 (its own gRPC over `net/http`'s HTTP/2); dbio-qdrant
from this repository, one client, blocking and on kinetio
(`KINETIO_SPIN_US=0`). Three rounds; each cell is the median. The
collection `bench` has 1000 points with 8-dimensional vectors and payloads
`{n, name, amount}`, `n` indexed. dbio reads payloads where they lie in
the response, strings as `&str`; caduceus decodes them into maps.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 412 µs | **165 µs** | 179 µs | 226 µs | **19.6 µs** (−91%) | 23.5 µs | 92 / **0** |
| Upsert | 846 µs | **525 µs** | 527 µs | 275 µs | **29.8 µs** (−89%) | 32.0 µs | 89 / **0** |
| Search10 | 581 µs | **300 µs** | 328 µs | 271 µs | **29.5 µs** (−89%) | 34.7 µs | 167 / **0** |
| Search100Filter | 1.16 ms | **879 µs** | 888 µs | 514 µs | **104 µs** (−80%) | 112 µs | 842 / **0** |
| Count | 576 µs | **273 µs** | 274 µs | 250 µs | **22.4 µs** (−91%) | 23.8 µs | 85 / **0** |
| Batch100 | 3.47 ms | 2.89 ms | **2.81 ms** | 488 µs | **64.3 µs** (−87%) | 74.3 µs | 199 / **0** |

Get reads one point by id with its payload; Upsert writes one point and
waits for it; Search10 asks for the 10 points nearest a vector and
Search100Filter for the 100 nearest with `n < 500`, each hit's `n`, `name`
and `amount` read; Count counts the points with `n < 500`, exactly;
Batch100 writes 100 points in one call and waits. The wall time is mostly
the server's; the driver's cost is the CPU column. dbio sends each call's
HEADERS and DATA frames in one write and reads the answer's frames into a
buffer it keeps.

### Running it

    # dbio: loads the collection
    QDRANT_URL='qdrant://api-key@127.0.0.1:6334' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-qdrant --example bench Qdrant

    # caduceus, after dbio has loaded the collection: save the file below
    # as qdrant/zz_qdrant_bench_test.go in its repository, then
    cd qdrant && QDRANT_URL='qdrant://api-key@127.0.0.1:6334' \
        go test -run x -bench ZZQdrant -benchtime 2s .

```go
package qdrant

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

func zzVector(i int) []float32 {
	v := make([]float32, 8)
	for j := range v {
		v[j] = float32((i*31+j*17)%97)/97.0 + 0.01
	}
	return v
}

func zzRead(b *testing.B, hits []ScoredPoint) int {
	n := 0
	for _, h := range hits {
		name, _ := h.Payload["name"].(string)
		if _, ok := h.Payload["n"].(int64); !ok {
			b.Fatal("no n")
		}
		if _, ok := h.Payload["amount"].(float64); !ok {
			b.Fatal("no amount")
		}
		n += len(name)
	}
	return n
}

// Runs against the bench collection dbio-bench loads.
func BenchmarkZZQdrant(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("QDRANT_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	pts := make([]Point, 1000)
	for i := range pts {
		pts[i] = Point{ID: NumID(uint64(i)), Vector: zzVector(i),
			Payload: map[string]any{"n": i, "name": "customer", "amount": float64(i) * 1.5}}
	}
	half := &Filter{Must: []Condition{Range("n", Bounds{LT: Float(500)})}}
	b.Run("Get", func(b *testing.B) {
		zzRun(b, func(i int) {
			p, err := c.Get(ctx, "bench", []ID{NumID(uint64(i % 1000))}, false)
			if err != nil || len(p) != 1 || p[0].Payload["name"] != "customer" {
				b.Fatal(err)
			}
		})
	})
	b.Run("Upsert", func(b *testing.B) {
		zzRun(b, func(i int) {
			if err := c.Upsert(ctx, "bench", pts[i%1000:i%1000+1], true); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search10", func(b *testing.B) {
		zzRun(b, func(i int) {
			hits, err := c.Search(ctx, "bench", Search{Vector: pts[i%1000].Vector, Limit: 10, WithPayload: true})
			if err != nil || zzRead(b, hits) != 80 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search100Filter", func(b *testing.B) {
		zzRun(b, func(i int) {
			hits, err := c.Search(ctx, "bench", Search{Vector: pts[i%1000].Vector, Filter: half, Limit: 100, WithPayload: true})
			if err != nil || zzRead(b, hits) != 800 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Count", func(b *testing.B) {
		zzRun(b, func(i int) {
			n, err := c.Count(ctx, "bench", half, true)
			if err != nil || n != 500 {
				b.Fatal(err, n)
			}
		})
	})
	b.Run("Batch100", func(b *testing.B) {
		zzRun(b, func(i int) {
			s := (i * 100) % 1000
			if err := c.Upsert(ctx, "bench", pts[s:s+100], true); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## The Query API and aliases

`Conn::query` runs Qdrant's universal query: nearest by a dense, sparse or
multi-vector or by a stored point's id, recommend (average vector or best
score), discover, context, order by a payload key, fusion (RRF or DBSF) and
a random sample. `Prefetch` nests queries for hybrid search: each prefetch
narrows the candidates the next one reranks, and fusion merges several.
`query_batch` sends many queries in one request, `query_groups` groups the
hits by a payload key. Queries are written from borrowed parts and read
where they lie: once warm, none of them allocates.

```rust,no_run
use dbio_qdrant::{Conn, Fusion, Input, Prefetch, Query, QueryKind};
# fn main() -> dbio_qdrant::Result<()> {
let mut c = Conn::connect("qdrant://127.0.0.1:6334")?;
let pre = [
    Prefetch { query: Some(QueryKind::Nearest(Input::Dense(&[0.1, 0.2]))), using: "dense", limit: 20, ..Default::default() },
    Prefetch {
        query: Some(QueryKind::Nearest(Input::Sparse { indices: &[3, 17], values: &[0.5, 0.2] })),
        using: "sparse",
        limit: 20,
        ..Default::default()
    },
];
let q = Query { prefetch: &pre, query: Some(QueryKind::Fusion(Fusion::Rrf)), limit: 10, ..Default::default() };
let mut hits = c.query("docs", &q)?;
while let Some(h) = hits.next()? {
    println!("{} {}", h.id, h.score);
}
# Ok(()) }
```

Aliases: `create_alias`, `rename_alias`, `delete_alias`, `update_aliases`
(several changes at once, atomically), `aliases` and `collection_aliases`.

## Several calls in flight

`upsert_many(collection, &batches, wait, |i, update| ...)` sends each batch
in a call of its own, and `invoke_many(&[(method, request), ...], |i, reply|
...)` makes calls of any methods: all are in flight together on the one
connection, each on an HTTP/2 stream of its own. One write sends them, in
waves of at most 128 (and no more than the server's
`SETTINGS_MAX_CONCURRENT_STREAMS`), and the answers are read as they come,
in whatever order, each stream's into a buffer the connection keeps. The
callback is given each call's index and outcome in order; one call refused
does not fail the others. A warm connection allocates nothing for it.
