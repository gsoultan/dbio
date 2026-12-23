# dbio-elastic

Elasticsearch and OpenSearch, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_elastic::{Conn, Refresh};

let mut conn = Conn::connect("https://elastic:secret@es1:9200,es2:9200")?;
conn.index("books", "1", r#"{"title":"The Rust Book","year":2018}"#, Refresh::WaitFor)?;
let found = conn.search("books", r#"{"query":{"match":{"title":"rust"}}}"#)?;
for hit in found.hits() {
    println!("{} {}", hit.id, hit.source); // points into the response: no copy
}
```

| | |
| :--- | :--- |
| **Connect** | `http://user:pass@es1:9200,es2:9200/prefix` (`elasticsearch://`, `opensearch://` and their `s` forms too; `https` with the `tls` feature, `insecure=true` to skip the certificate check, `tls_ca`); HTTP basic, `api_key` or `bearer_token`; gzip both ways (`compression`: request bodies of 1 KiB or more packed, answers unpacked as read); sniffing the cluster's nodes (`sniff`, `sniff_on_start`, `sniff_interval`); connect, read and dead-node timeouts, a bound on responses. Its own HTTP/1.1: one kept-alive connection to one node, clients spread over the nodes; a node that cannot be reached is passed over and the request sent to the next (any request that never left; a GET, HEAD, PUT or DELETE also on a failed connection or a 502, 503 or 504; never a POST twice) |
| **Documents** | `index` (with an id or the cluster's), `create`, `get` (the `_source`, or `None`), `update` (with upsert), `delete`, all with `Refresh`; `create_index`, `delete_index`, `index_exists`, `refresh` |
| **Search** | `search` with the query DSL (hits with index, id, score, `_source` and the whole hit's JSON; total and its relation, max score, aggregations), `count`, `knn` (Elasticsearch's `knn` or OpenSearch's `knn` query, whichever the cluster is), `scroll` a page at a time, cleared at its end or before the next request if left |
| **More search** | `pit_search`: every hit of a search, a page at a time, in a point in time paged by `search_after` (the shard's doc order on Elasticsearch, doc then `_id` on OpenSearch, unless the body sorts), closed at its end or before the next request if left; `open_pit` and `close_pit` for your own; `mget` and `mget_docs` (`_mget`), and a reusable `MultiSearch` sent as one `_msearch`, each answer read when asked for, a failed one as its error; `Json`, a typed reader for a hit's or a document's `_source` (`get`, `at`, `path`, `as_str`, `as_i64`, `as_f64`, `as_bool`, `iter`, `entries`), in place |
| **Bulk** | a reusable `Bulk` of index, create, update and delete writes as NDJSON, sent in one request; each write's action, id, status, result and error |
| **SQL** | Elasticsearch SQL or OpenSearch's SQL plugin: `query` (pages read by the cursor, rows read in place; the cursor closed if the rows are dropped), `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`, parameters as tuples or `&[&dyn ToSql]` (Elasticsearch) |
| **Change data capture** | `poll_stream`: an index's new documents by polling, in the order of a cursor field (an indexing time, a sequence) and a `tiebreak` field, with `search_after`, a `batch` at a time, waiting an `interval` after an empty poll; from now, `from_beginning` or `after` a saved position (the hit's `sort` values, as JSON); `query` to follow some documents only, `replacing` and a `deleted` flag for soft deletes, `lag` to wait out the refresh. Each change has its op, index, id, `_source` and position. Allocation-free once warm. Deletes that remove a document, and updates that leave the cursor, are not seen |
| **More** | `request` for any other API, `info`, `ping`, `check_conn`, a pool. Documents and queries are JSON text, so any JSON writer will do; answers borrow the response until the next request |

### Performance

One client, one caller, Elasticsearch 8.17 (one node, in Docker) on the same
4-core machine, against caduceus's `elastic` package. Medians of three
rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 946 µs | **652 µs** | 660 µs | 286 µs | **34.5 µs** (−88%) | 40.2 µs | 72 / **0** |
| Index | 1.50 ms | 1.33 ms | **1.24 ms** | 302 µs | **42.3 µs** (−86%) | 53.6 µs | 78 / **0** |
| Search10 | 2.05 ms | **1.78 ms** | **1.78 ms** | 373 µs | **58.0 µs** (−84%) | 66.3 µs | 110 / **0** |
| Count | 1.06 ms | **806 µs** | 811 µs | 267 µs | **37.2 µs** (−86%) | 44.3 µs | 68 / **0** |
| Bulk100 | 4.53 ms | 3.00 ms | **2.84 ms** | 2.10 ms | **164 µs** (−92%) | 177 µs | 3505 / **0** |
| SQL1000 | 16.3 ms | 12.9 ms | **12.5 ms** | 4.93 ms | **343 µs** (−93%) | 344 µs | 15229 / **0** |

## Benchmarks

Elasticsearch 8.17.0 (the `elasticsearch:8.17.0` image, one node, security
on over plain HTTP) on the same 4-core Linux machine, over 127.0.0.1.
caduceus e297ee3 on Go 1.27.5; dbio-elastic from this repository, one
client, blocking and on kinetio (`KINETIO_SPIN_US=0`). Three rounds; each
cell is the median. The index `dbio_bench` has 1000 documents
`{id, name, amount}` in one shard. dbio hands out the `_source` and the
other strings as `&str` borrowed from the response; caduceus decodes the
answer with `encoding/json`, the `_source` kept raw (`json.RawMessage`).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Get | 946 µs | **652 µs** | 660 µs | 286 µs | **34.5 µs** (−88%) | 40.2 µs | 72 / **0** |
| Index | 1.50 ms | 1.33 ms | **1.24 ms** | 302 µs | **42.3 µs** (−86%) | 53.6 µs | 78 / **0** |
| Search10 | 2.05 ms | **1.78 ms** | **1.78 ms** | 373 µs | **58.0 µs** (−84%) | 66.3 µs | 110 / **0** |
| Count | 1.06 ms | **806 µs** | 811 µs | 267 µs | **37.2 µs** (−86%) | 44.3 µs | 68 / **0** |
| Bulk100 | 4.53 ms | 3.00 ms | **2.84 ms** | 2.10 ms | **164 µs** (−92%) | 177 µs | 3505 / **0** |
| SQL1000 | 16.3 ms | 12.9 ms | **12.5 ms** | 4.93 ms | **343 µs** (−93%) | 344 µs | 15229 / **0** |

Get reads one document's `_source` by id; Index writes one by id; Search10
is a range query for 10 hits, each hit's id and `_source` read; Count counts
the index; Bulk100 sends 100 index writes in one `_bulk`; SQL1000 reads the
whole index with SQL, a page of 1000, scanning each row (caduceus's
`SQLRows.Scan`). The wall time is mostly the cluster's; the driver's cost is
the CPU column. caduceus goes through `net/http`; dbio writes the request
into a buffer it keeps and reads the response where it lies.

### Running it

    # dbio: loads the index
    ELASTIC_URL='http://elastic:secret@127.0.0.1:9200' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-elastic --example bench Elastic

    # caduceus: save the file below as elastic/zz_elastic_bench_test.go in
    # its repository, then
    cd elastic && ELASTIC_URL='http://elastic:secret@127.0.0.1:9200' \
        go test -run x -bench ZZElastic -benchtime 1s .

```go
package elastic

import (
	"encoding/json"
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

type zzDoc struct {
	ID     int     `json:"id"`
	Name   string  `json:"name"`
	Amount float64 `json:"amount"`
}

func BenchmarkZZElastic(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("ELASTIC_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	const index = "dbio_bench"
	ids := make([]string, 1000)
	docs := make([]json.RawMessage, 1000)
	for i := range ids {
		ids[i] = fmt.Sprint(i)
		docs[i] = json.RawMessage(fmt.Sprintf(`{"id":%d,"name":"customer","amount":%g}`, i, float64(i)*1.5))
	}
	b.Run("Get", func(b *testing.B) {
		zzRun(b, func(i int) {
			var src json.RawMessage
			ok, err := c.Get(ctx, index, ids[i%1000], &src)
			if err != nil || !ok || len(src) == 0 {
				b.Fatal(err, ok)
			}
		})
	})
	b.Run("Index", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.Index(ctx, index, ids[i%1000], docs[i%1000], RefreshDefault); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Search10", func(b *testing.B) {
		body := json.RawMessage(`{"query":{"range":{"id":{"lt":500}}},"size":10}`)
		zzRun(b, func(i int) {
			r, err := c.Search(ctx, index, body)
			if err != nil || len(r.Hits.Hits) != 10 {
				b.Fatal(err)
			}
			n := 0
			for _, h := range r.Hits.Hits {
				n += len(h.ID) + len(h.Source)
			}
			if n == 0 {
				b.Fatal("no hits")
			}
		})
	})
	b.Run("Count", func(b *testing.B) {
		zzRun(b, func(i int) {
			n, err := c.Count(ctx, index, nil)
			if err != nil || n != 1000 {
				b.Fatal(err, n)
			}
		})
	})
	b.Run("Bulk100", func(b *testing.B) {
		bulk := c.Bulk()
		zzRun(b, func(i int) {
			for j := 0; j < 100; j++ {
				k := (i*100 + j) % 1000
				bulk.Index(index, ids[k], docs[k])
			}
			r, err := bulk.Do(ctx, RefreshDefault)
			if err != nil || r.Errors || len(r.Items) != 100 {
				b.Fatal(err)
			}
		})
	})
	b.Run("SQL1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			r, err := c.SQL(ctx, "SELECT id, name, amount FROM dbio_bench", 1000)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			var id int32
			var name string
			var amount float64
			for r.Next(ctx) {
				if err := r.Scan(&id, &name, &amount); err != nil {
					b.Fatal(err)
				}
				n += len(name)
			}
			if r.Err() != nil || n != 8000 {
				b.Fatal(r.Err(), n)
			}
			_ = r.Close(ctx)
		})
	})
}
```
