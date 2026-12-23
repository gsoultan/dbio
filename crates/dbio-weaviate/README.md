# dbio-weaviate

Weaviate, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_weaviate::{Conn, GetRequest, NearVector, Object, Where};

let mut conn = Conn::connect("weaviate://api-key@localhost:8080")?;
conn.create_class(r#"{"class":"Book","vectorizer":"none","properties":[{"name":"title","dataType":["text"]}]}"#)?;
let vector = [0.1, 0.2, 0.3];
conn.create(&Object { class: "Book", properties: r#"{"title":"The Rust Book"}"#, vector: &vector, ..Default::default() })?;
let filter = Where::like(&["title"], "*Rust*");
let req = GetRequest {
    class: "Book",
    properties: &["title"],
    additional: &["distance"],
    near_vector: Some(NearVector { vector: &vector, ..Default::default() }),
    filter: Some(&filter),
    limit: 5,
    ..Default::default()
};
let mut hits = conn.search(&req)?;
while let Some(hit) = hits.next()? {
    let title: &str = hit.get("title")?; // points into the response: no copy
    println!("{} {:?} {title}", hit.id, hit.distance);
}
```

| | |
| :--- | :--- |
| **Connect** | `weaviate://api-key@host:8080` (`http://` too; `weaviates://` or `https://` with the `tls` feature, `tls=insecure` to skip the certificate check, `tls_ca`); API key as a bearer token, extra headers; connect and read timeouts, a bound on responses. Its own HTTP/1.1, one kept-alive connection |
| **Objects** | `create`, `get` (a missing object is `None`), `exists`, `replace`, `merge`, `delete`, with tenants, vectors and named vectors; `Batch` with `batch_create` (each object's id and errors) and `batch_delete` by filter |
| **Search** | `search` from a `GetRequest`: near a vector or an object, BM25, hybrid, filters (`Where`: comparisons, `And`, `Or`, arrays), limit, offset, `after`, autocut, tenant; written as GraphQL with names checked and values quoted. Each hit's id, distance, certainty, score and vector, and its properties read in place. `count`, `graphql` for a query of your own |
| **gRPC** | `GrpcConn` (blocking, and `kinetio::GrpcConn`) on the gRPC port (`grpc_port`, 50051 by default), sharing the URL's host, API key, TLS and timeouts: `search` from a `GrpcSearch` (near a vector or an object, BM25, hybrid, the same `Where` filters, properties, vectors, sort, `after`, autocut, tenants), hits read in place (`GrpcHit::get`, `GrpcValue` with lists and nested objects); `batch` from a `GrpcBatch` (scalars and typed arrays, vectors and named vectors, tenants), failures by position; `delete_many` by filter, with a dry run; `tenants`. Optional gzip (`grpc_compress=gzip`). Once warm, batches and searches allocate nothing. `aggregate` from a `GrpcAggregate` (Weaviate 1.29 and newer): the object count and each property's metrics by its kind (`int`, `number`, `text` with top occurrences, `boolean`, `date`, references), of all objects or grouped by a property, filtered, near a vector or an object or by a hybrid search with an object limit, per tenant, each group read in place; `batch_references` for references between objects in one call (1.33 and newer), each failure by its place |
| **More** | classes, properties, tenants, `meta`, `ping`, `request` for any other API, `check_conn`, a pool |

### Performance

One client, one caller, Weaviate 1.28 (one node, in Docker) on the same
4-core machine, against caduceus's `weaviate` package. Medians of three
rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 379 µs | **266 µs** | 274 µs | 206 µs | **32.6 µs** (−84%) | 37.6 µs | 85 / **0** |
| Replace | 575 µs | **523 µs** | 534 µs | 227 µs | **41.4 µs** (−82%) | 48.5 µs | 84 / **0** |
| Search10 | 1.90 ms | **1.62 ms** | 1.62 ms | 489 µs | **75.5 µs** (−85%) | 84.9 µs | 427 / **0** |
| Search100Filter | 6.23 ms | **5.42 ms** | 5.43 ms | 1.78 ms | **204 µs** (−89%) | 216 µs | 3164 / **0** |
| Count | 3.24 ms | **3.08 ms** | 3.15 ms | 318 µs | **52.8 µs** (−83%) | 63.7 µs | 109 / **0** |
| Batch100 | 6.25 ms | 5.46 ms | **5.21 ms** | 1.94 ms | **282 µs** (−85%) | 289 µs | 1134 / **0** |

## Benchmarks

Weaviate 1.28.4 (the `semitechnologies/weaviate:1.28.4` image, one node,
API-key authentication, no vectorizer) on the same 4-core Linux machine,
over 127.0.0.1. caduceus e297ee3 on Go 1.27.5; dbio-weaviate from this
repository, one client, blocking and on kinetio (`KINETIO_SPIN_US=0`).
Three rounds; each cell is the median. The class `Bench` has 1000 objects
`{n, name, amount}` with 8-dimensional vectors. dbio hands out values as
`&str`, numbers and booleans read where they lie in the response; caduceus
decodes with `encoding/json` into maps.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 379 µs | **266 µs** | 274 µs | 206 µs | **32.6 µs** (−84%) | 37.6 µs | 85 / **0** |
| Replace | 575 µs | **523 µs** | 534 µs | 227 µs | **41.4 µs** (−82%) | 48.5 µs | 84 / **0** |
| Search10 | 1.90 ms | **1.62 ms** | 1.62 ms | 489 µs | **75.5 µs** (−85%) | 84.9 µs | 427 / **0** |
| Search100Filter | 6.23 ms | **5.42 ms** | 5.43 ms | 1.78 ms | **204 µs** (−89%) | 216 µs | 3164 / **0** |
| Count | 3.24 ms | **3.08 ms** | 3.15 ms | 318 µs | **52.8 µs** (−83%) | 63.7 µs | 109 / **0** |
| Batch100 | 6.25 ms | 5.46 ms | **5.21 ms** | 1.94 ms | **282 µs** (−85%) | 289 µs | 1134 / **0** |

Get reads one object by id, without its vector; Replace replaces one with
its vector; Search10 asks for the 10 objects nearest a vector and
Search100Filter for the 100 nearest with `n < 500`, each hit's `n`, `name`,
`amount` and distance read; Count counts the objects with `n < 500`;
Batch100 writes 100 objects in one batch request. The wall time is mostly
the server's; the driver's cost is the CPU column. caduceus goes through
`net/http` and `encoding/json`; dbio writes the request into a buffer it
keeps and reads the response where it lies.

### Running it

    # dbio: loads the class
    WEAVIATE_URL='weaviate://api-key@127.0.0.1:8080' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-weaviate --example bench Weaviate

    # caduceus, after dbio has loaded the class: save the file below as
    # weaviate/zz_weaviate_bench_test.go in its repository, then
    cd weaviate && WEAVIATE_URL='weaviate://api-key@127.0.0.1:8080' \
        go test -run x -bench ZZWeaviate -benchtime 2s .

```go
package weaviate

import (
	"fmt"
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
		v[j] = float32((i*31+j*17)%97) / 97.0
	}
	return v
}

func zzRead(b *testing.B, hits []Object) int {
	n := 0
	for _, h := range hits {
		name, _ := h.Properties["name"].(string)
		if _, ok := h.Properties["n"]; !ok {
			b.Fatal("no n")
		}
		if _, ok := h.Properties["amount"]; !ok {
			b.Fatal("no amount")
		}
		if _, ok := h.Additional["distance"]; !ok {
			b.Fatal("no distance")
		}
		n += len(name)
	}
	return n
}

// Runs against the Bench class dbio-bench loads.
func BenchmarkZZWeaviate(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("WEAVIATE_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	objs := make([]Object, 1000)
	for i := range objs {
		objs[i] = Object{Class: "Bench", ID: fmt.Sprintf("00000000-0000-0000-0000-%012d", i),
			Properties: map[string]any{"n": i, "name": "customer", "amount": float64(i) * 1.5}, Vector: zzVector(i)}
	}
	half := Lt("n", 500)
	search := func(i, limit int, w *Where) GetRequest {
		return GetRequest{Class: "Bench", Properties: []string{"n", "name", "amount"}, Additional: []string{"distance"},
			NearVector: &NearVector{Vector: objs[i%1000].Vector}, Where: w, Limit: limit}
	}
	b.Run("Get", func(b *testing.B) {
		zzRun(b, func(i int) {
			o, err := c.Get(ctx, "Bench", objs[i%1000].ID, "", false)
			if err != nil || o == nil || len(o.Properties) == 0 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Replace", func(b *testing.B) {
		zzRun(b, func(i int) {
			if err := c.Replace(ctx, objs[i%1000]); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search10", func(b *testing.B) {
		zzRun(b, func(i int) {
			hits, err := c.Search(ctx, search(i, 10, nil))
			if err != nil || zzRead(b, hits) != 80 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search100Filter", func(b *testing.B) {
		zzRun(b, func(i int) {
			hits, err := c.Search(ctx, search(i, 100, half))
			if err != nil || zzRead(b, hits) != 800 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Count", func(b *testing.B) {
		zzRun(b, func(i int) {
			n, err := c.Count(ctx, "Bench", half, "")
			if err != nil || n != 500 {
				b.Fatal(err, n)
			}
		})
	})
	b.Run("Batch100", func(b *testing.B) {
		zzRun(b, func(i int) {
			s := (i * 100) % 1000
			if _, err := c.BatchCreate(ctx, objs[s:s+100]); err != nil {
				b.Fatal(err)
			}
		})
	})
}
```

## Aggregations, references, modules, backups and RBAC

| | |
| :--- | :--- |
| **Aggregations** | `aggregate` from an `Aggregate`: the object count and any metrics of any properties (`mean`, `sum`, `minimum`, `maximum`, `median`, `mode`, `topOccurrences`, `totalTrue`, ...), of all objects or grouped by a property, filtered, near a vector with an object limit, per tenant. Each group's count, grouped value, metrics and top occurrences read in place |
| **References** | `add_reference`, `delete_reference`, `replace_references`, `batch_references`; a search returns cross-referenced objects with `GetRequest::references`, read with `Hit::references` |
| **Modules** | `GetRequest::generate` (a prompt per hit, a task over all) and `GetRequest::rerank`: `Hit::generated`, `Hit::grouped`, `Hit::rerank_score` |
| **Backups** | `create_backup`, `backup_status`, `cancel_backup`, `restore_backup`, `restore_status`, and `wait_backup` with a bound |
| **Users and roles** | `create_role` with permissions, `delete_role`, `roles`, `role`, `add_permissions`, `remove_permissions`; database users: `create_user` (returns its API key), `rotate_user_key`, `set_user_active`, `delete_user`, `users`, `assign_roles`, `revoke_roles`, `user_roles`, `own_info` |
| **Change data capture** | `poll_stream`: a class's objects followed by polling, one GraphQL `Get` a poll for the objects past the last one handed on, sorted by the cursor and then by id, a batch at a time, waiting an interval after a poll that found nothing. The cursor is each object's last update time by default (the class needs `invertedIndexConfig.indexTimestamps`), so creates come as inserts and updates as replaces; `created` follows creation times, `cursor` and `date_cursor` a property that grows with every write. A filter, the properties to carry, a tenant, vectors, soft deletes (`deleted`) as deletes, `replacing`. Each object's position is its cursor value and id, `after` resumes there; `next_timeout` bounds the wait. Polls and their objects allocate nothing once warm |

```rust
use dbio_weaviate::{Aggregate, Conn, Metrics, Value};

let mut conn = Conn::connect("weaviate://api-key@localhost:8080")?;
let fields = [Metrics { property: "price", metrics: &["mean", "maximum"] }];
let mut groups = conn.aggregate(&Aggregate { class: "Book", fields: &fields, group_by: &["city"], ..Default::default() })?;
while let Some(mut g) = groups.next()? {
    let n = g.count()?;
    let mean = g.number("price", "mean")?;
    if let Value::Str(city) = g.grouped_by()? {
        println!("{city}: {n} books, {mean:?} on average");
    }
}
```

Tested against Weaviate 1.33 with the `backup-filesystem`,
`generative-dummy` and `reranker-dummy` modules and RBAC on.

