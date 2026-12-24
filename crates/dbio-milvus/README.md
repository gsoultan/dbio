# dbio-milvus

Milvus, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_milvus::{CollectionOptions, Column, Conn, DataType, Field, Index, Schema, Search};

let mut conn = Conn::connect("milvus://root:Milvus@localhost:19530")?;
let fields = [
    Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
    Field { name: "title", data_type: DataType::VARCHAR, max_length: 200, ..Default::default() },
    Field { name: "embedding", data_type: DataType::FLOAT_VECTOR, dim: 3, ..Default::default() },
];
conn.create_collection(&Schema { name: "books", fields: &fields, ..Default::default() }, &CollectionOptions::default())?;
conn.create_index("books", "embedding", &Index { index_type: "HNSW", metric: "COSINE", ..Default::default() })?;
conn.load_collection("books")?;
conn.insert("books", "", &[
    Column::int64("id", &[1, 2]),
    Column::varchar("title", &["The Rust Book", "Programming Rust"]),
    Column::float_vector("embedding", 3, &[0.1, 0.2, 0.3, 0.3, 0.2, 0.1]),
])?;
let query: &[f32] = &[0.1, 0.2, 0.3];
let search = Search { vectors: &[query], limit: 5, output_fields: &["title"], filter: "id > 0", ..Default::default() };
let mut hits = conn.search("books", &search)?;
while let Some(hit) = hits.next() {
    let title: &str = hit.fields.get("title")?; // points into the response: no copy
    println!("{} {} {title}", hit.id, hit.score);
}
```

| | |
| :--- | :--- |
| **Connect** | `milvus://user:password@host:19530/database`, the gRPC port, or a `token` (`milvuss://` with the `tls` feature, `tls=insecure` to skip the certificate check, `tls_ca`); connect, read and load timeouts, a bound on responses. Its own HTTP/2 (h2c, or TLS with ALPN), HPACK and protocol buffers, one connection, one call at a time or several in flight |
| **Compression** | gRPC gzip, off by default: `compress=gzip` in the URL or `Config::compress(true)`. Requests of a kilobyte or more go packed when that makes them smaller, and the server may answer packed; the packer keeps its table and both buffers between calls, so a warm connection allocates nothing. Packed answers are size-checked against `max_response_size` before they are unpacked, and their CRC is checked |
| **Resource groups** | `create_resource_group`, `update_resource_group` (requests, limits, transfer order), `drop_resource_group`, `resource_groups`, `resource_group` (nodes, configuration and the replicas loaded there), `transfer_node`, `transfer_replica`, and `load_collection_in` to load a collection as so many replicas on given groups |
| **Data** | `insert`, `upsert` and `delete` column by column from borrowed slices: booleans, integers, floats, doubles, `VarChar`, JSON (checked before it is sent), arrays, dense, binary, float16, bfloat16 and int8 vectors (`int8_bytes`; Milvus 2.6), sparse vectors, nullable fields, dynamic fields |
| **Search and query** | `search` with dense, sparse or byte query vectors (`bytes` and `byte_type`: binary, float16, bfloat16, int8), a filter expression, output fields, partitions, offset, group-by and index parameters; `query` with a filter, limit and offset; `count(*)`. Hits and rows read in place, field by name or column by column |
| **Bulk import** | `import` of files already in Milvus's object storage (JSON rows, Parquet, NumPy) into a collection or partition, with options; `import_job` for a job's state, rows, progress and failure reason, `import_jobs` per collection, and `wait_import` to wait with a bounded, growing pause for the rows imported, a failed job an error with its reason |
| **Change data capture** | `poll_stream`: a collection's rows followed by polling, one query a poll past the last primary key handed on, in key order (Milvus 2.6 orders a query by its key alone, so an `auto_id` key, or one that grows with every insert, is the cursor), a batch at a time, waiting an interval after a poll that found nothing. Each poll's rows come as one page, read by column. A filter expression, the fields to carry, partitions, soft deletes (`deleted`) as deletes, `replacing` for updates. Each row's position is its key, `after` resumes there; `next_timeout` bounds the wait. Polls and their rows allocate nothing once warm |
| **More** | collections, schemas, partitions, databases, indexes, load and release (`load_collection` waits, bounded), flush, `invoke` for any other call, `check_conn`, a pool |

### Performance

One client, one caller, Milvus 2.5 (standalone, in Docker) on the same
4-core machine, against caduceus's `milvus` package. Medians of three
interleaved rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Query | 3.56 ms | 3.41 ms | **3.27 ms** | 352 µs | **80.1 µs** (−77%) | 91.2 µs | 112 / **0** |
| Upsert | 2.47 ms | **2.29 ms** | 2.31 ms | 324 µs | **59.7 µs** (−82%) | 73.9 µs | 108 / **0** |
| Search10 | 3.08 ms | **3.05 ms** | 3.10 ms | 380 µs | **76.3 µs** (−80%) | 94.9 µs | 207 / **0** |
| Search100Filter | 4.94 ms | 4.54 ms | **4.37 ms** | 548 µs | **94.9 µs** (−83%) | 112 µs | 763 / **0** |
| Count | 3.08 ms | **2.84 ms** | **2.84 ms** | 405 µs | **72.5 µs** (−82%) | 87.5 µs | 98 / **0** |
| Batch100 | 3.45 ms | 3.12 ms | **3.02 ms** | 443 µs | **76.3 µs** (−83%) | 89.9 µs | 230 / **0** |

## Benchmarks

Milvus 2.5.4 (the `milvusdb/milvus:v2.5.4` image, standalone with its
etcd embedded and local storage, authentication on) on the same 4-core
Linux machine, over 127.0.0.1, by gRPC. caduceus e297ee3 on Go 1.27.5
(its own gRPC over `net/http`'s HTTP/2); dbio-milvus from this repository,
one client, blocking and on kinetio (`KINETIO_SPIN_US=0`). Three rounds,
caduceus and dbio taking turns workload by workload, since Milvus's own
latency drifts as segments are written; each cell is the median. The
collection `bench` has 1000 rows `{id, n, name, amount}` with
8-dimensional vectors under an HNSW index, at the collection's default
consistency. dbio reads results where they lie in the response, strings
as `&str`; caduceus decodes them into slices and maps.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Query | 3.56 ms | 3.41 ms | **3.27 ms** | 352 µs | **80.1 µs** (−77%) | 91.2 µs | 112 / **0** |
| Upsert | 2.47 ms | **2.29 ms** | 2.31 ms | 324 µs | **59.7 µs** (−82%) | 73.9 µs | 108 / **0** |
| Search10 | 3.08 ms | **3.05 ms** | 3.10 ms | 380 µs | **76.3 µs** (−80%) | 94.9 µs | 207 / **0** |
| Search100Filter | 4.94 ms | 4.54 ms | **4.37 ms** | 548 µs | **94.9 µs** (−83%) | 112 µs | 763 / **0** |
| Count | 3.08 ms | **2.84 ms** | **2.84 ms** | 405 µs | **72.5 µs** (−82%) | 87.5 µs | 98 / **0** |
| Batch100 | 3.45 ms | 3.12 ms | **3.02 ms** | 443 µs | **76.3 µs** (−83%) | 89.9 µs | 230 / **0** |

Query reads one row by `id == k` with three output fields; Upsert writes
one row; Search10 asks for the 10 rows nearest a vector and Search100Filter
for the 100 nearest with `n < 500`, each hit's `n`, `name` and `amount`
read; Count is `count(*)` under `n < 500`; Batch100 upserts 100 rows in one
call. The wall time is mostly the server's; the driver's cost is the CPU
column, and most of dbio's is the kernel's, for the system calls of a
call: one write, and two reads, since the server writes the answer and
then its trailers. A gRPC server pings as it answers; dbio sends the
reply with its next call rather than in a write of its own.

### Running it

    # dbio: loads the collection
    MILVUS_URL='milvus://root:Milvus@127.0.0.1:19530' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-milvus --example bench Milvus

    # caduceus, after dbio has loaded the collection: save the file below
    # as milvus/zz_milvus_bench_test.go in its repository, then
    cd milvus && MILVUS_URL='milvus://root:Milvus@127.0.0.1:19530' \
        go test -run x -bench ZZMilvus -benchtime 2s .

```go
package milvus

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

func zzRead(b *testing.B, hits []Hit) int {
	n := 0
	for _, h := range hits {
		name, _ := h.Fields["name"].(string)
		if _, ok := h.Fields["n"].(int64); !ok {
			b.Fatal("no n")
		}
		if _, ok := h.Fields["amount"].(float64); !ok {
			b.Fatal("no amount")
		}
		n += len(name)
	}
	return n
}

func zzColumns(s, n int) []Column {
	ids := make([]int64, n)
	names := make([]string, n)
	amounts := make([]float64, n)
	vecs := make([][]float32, n)
	for j := 0; j < n; j++ {
		i := (s + j) % 1000
		ids[j], names[j], amounts[j], vecs[j] = int64(i), "customer", float64(i)*1.5, zzVector(i)
	}
	return []Column{Int64Column("id", ids), Int64Column("n", ids), VarCharColumn("name", names),
		DoubleColumn("amount", amounts), FloatVectorColumn("v", vecs)}
}

// Runs against the bench collection dbio-bench loads.
func BenchmarkZZMilvus(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("MILVUS_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	out := []string{"name", "n", "amount"}
	b.Run("Query", func(b *testing.B) {
		zzRun(b, func(i int) {
			rs, err := c.Query(ctx, "bench", Query{Filter: "id == " + itoa(i%1000), OutputFields: out})
			if err != nil || rs.Len() != 1 || rs.Row(0)["name"] != "customer" {
				b.Fatal(err)
			}
		})
	})
	b.Run("Upsert", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.Upsert(ctx, "bench", "", zzColumns(i%1000, 1)...); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search10", func(b *testing.B) {
		zzRun(b, func(i int) {
			hits, err := c.Search(ctx, "bench", Search{Vectors: [][]float32{zzVector(i % 1000)}, Limit: 10, OutputFields: out})
			if err != nil || zzRead(b, hits[0]) != 80 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search100Filter", func(b *testing.B) {
		zzRun(b, func(i int) {
			hits, err := c.Search(ctx, "bench", Search{Vectors: [][]float32{zzVector(i % 1000)}, Limit: 100, Filter: "n < 500", OutputFields: out})
			if err != nil || zzRead(b, hits[0]) != 800 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Count", func(b *testing.B) {
		zzRun(b, func(i int) {
			rs, err := c.Query(ctx, "bench", Query{Filter: "n < 500", OutputFields: []string{"count(*)"}})
			if err != nil || rs.Row(0)["count(*)"] != int64(500) {
				b.Fatal(err)
			}
		})
	})
	b.Run("Batch100", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.Upsert(ctx, "bench", "", zzColumns((i*100)%1000, 100)...); err != nil {
				b.Fatal(err)
			}
		})
	})
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	return string(b[p:])
}
```

## Hybrid search, iterators, aliases, users and roles

`hybrid_search` runs several searches (a dense and a sparse field, say)
and merges their hits with a ranker: `Ranker::Rrf(k)` or
`Ranker::Weighted(&[..])`.

```rust,no_run
use dbio_milvus::{Conn, HybridSearch, Ranker, Search, SparseVector};
# fn main() -> dbio_milvus::Result<()> {
let mut c = Conn::connect("milvus://root:Milvus@127.0.0.1:19530")?;
let dense: [&[f32]; 1] = [&[0.1, 0.2]];
let sparse = [SparseVector { indices: &[3, 17], values: &[0.5, 0.2] }];
let reqs = [
    Search { field: "dense", vectors: &dense, limit: 20, ..Default::default() },
    Search { field: "sparse", sparse: &sparse, limit: 20, ..Default::default() },
];
let mut hits = c.hybrid_search("docs", &HybridSearch { requests: &reqs, ranker: Ranker::Rrf(60), limit: 10, ..Default::default() })?;
while let Some(h) = hits.next() {
    println!("{} {}", h.id, h.score);
}
# Ok(()) }
```

Iterators page through results of any size. A `QueryIterator` reads the
rows a query matches in primary-key order; a `SearchIterator` (Milvus 2.5.8
or later) reads a search's hits best first. Both are plain state the caller
keeps, passed to `query_next` and `search_next` for each page; later pages
read the snapshot of the first, with no wait for the consistency level.

```rust,no_run
# use dbio_milvus::{Conn, Query, QueryIterator};
# fn main() -> dbio_milvus::Result<()> {
# let mut c = Conn::connect("milvus://127.0.0.1:19530")?;
let mut it = QueryIterator::new("id", 1000);
while let Some(page) = c.query_next("docs", &Query { filter: "year > 2000", ..Default::default() }, &mut it)? {
    for i in 0..page.len() {
        let _id: i64 = page.row(i).get("id")?;
    }
}
# Ok(()) }
```

Aliases: `create_alias`, `alter_alias`, `drop_alias`, `describe_alias`,
`aliases`. Users and roles: `create_user`, `update_password`, `drop_user`,
`users`, `create_role`, `drop_role`, `grant_role`, `revoke_role`, `roles`,
`user_roles`, `grant_privilege`, `revoke_privilege` and `grants`.

## Several calls in flight

`insert_many(collection, partition, &batches, |i, mutation| ...)` and
`upsert_many` send each batch of columns in a call of its own, and
`invoke_many(&[(method, request), ...], |i, reply| ...)` makes calls of any
methods: all are in flight together on the one connection, each on an
HTTP/2 stream of its own. One write sends them, in waves of at most 128
(and no more than the server's `SETTINGS_MAX_CONCURRENT_STREAMS`), and the
answers are read as they come, in whatever order, each stream's into a
buffer the connection keeps. The callback is given each call's index and
outcome in order; a batch Milvus refuses does not fail the others. A warm
connection allocates nothing for it.
