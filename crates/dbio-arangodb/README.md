# dbio-arangodb

ArangoDB, part of [dbio](../../README.md): written from the wire protocol up, on the blocking API and on [kinetio](https://github.com/gsoultan/kinetio)'s, from one protocol implementation.

## What it does

```rust
use dbio_arangodb::{Conn, WriteOptions};

let mut conn = Conn::connect("arangodb://root:secret@localhost:8529/shop")?;
conn.create_document("books", r#"{"_key":"rust","title":"The Rust Book","year":2018}"#, &WriteOptions::default())?;
let mut books = conn.query("FOR b IN books FILTER b.year > @y RETURN b", &(("y", 2000),))?;
while let Some(book) = books.next()? {
    let title: &str = book.get("title")?; // points into the response: no copy
    println!("{title}");
}
```

| | |
| :--- | :--- |
| **Connect** | `arangodb://user:pass@host:8529/database` (`http://` too; `arangodbs://` or `https://` with the `tls` feature, `tls=insecure` to skip the certificate check, `tls_ca`); HTTP basic; connect and read timeouts, a bound on responses; `format=velocypack` for answers in VelocyPack. Its own HTTP/1.1, one kept-alive connection |
| **AQL** | `query` with bind variables (`@name`, `@@collection`) as tuples or `&[(&str, &dyn ToJson)]`, results read a batch at a time by the cursor and in place, the cursor deleted if the results are dropped; `query_with` (batch size, count, full count, streaming, max runtime, memory limit, TTL), `execute`, `query_one`, `query_opt`, `query_scalar`, `query_all`, `for_each`. A result that is an object is read by attribute name or place; any other is one value |
| **Documents** | `create_document`, `read_document`, `replace_document`, `update_document`, `remove_document`, with `If-Match` revisions, `waitForSync` and `returnNew`; the key, id and revision borrowed from the response |
| **Many at once** | `create_documents`, `replace_documents`, `update_documents`, `remove_documents` with a JSON array, one request, each document succeeding or failing on its own (`Batched::errors`); `import` of JSON lines through `/_api/import` (on duplicates: error, replace, update or ignore; overwrite, all or nothing) |
| **Transactions** | stream transactions (`begin_transaction` with read, write and exclusive collections, lock timeout and size; every request after carries its id until `commit` or `abort`; a pool aborts one left open), and JavaScript transactions (`js_transaction`, with parameters) |
| **Views** | `create_view` (`arangosearch` or `search-alias`, with links or indexes), `drop_view`, `views`, `view_properties`, `update_view`, `replace_view`; searched with AQL's `SEARCH` |
| **Cluster** | several coordinators (`host1:8529,host2:8529` or `failover`): when the one in use cannot be reached, the next is opened, in turn |
| **Change data capture** | `poll_stream`: a collection's new documents by polling, one AQL query a poll, in the order of a cursor attribute (a time, a sequence) and a tie-break (`_key` by default), a `batch` at a time, waiting an `interval` after an empty poll; from now, `from_beginning` or `after` a saved position (the two values as a JSON array); a `filter` condition, `replacing` and a `deleted` flag for soft deletes. Each change has its op, collection, document and position. A persistent index on the two attributes keeps polls short. Allocation-free once warm. Removed documents, and updates that leave the cursor, are not seen |
| **More** | collections (of documents or edges), databases, named graphs, `use_database`, `request` for any other API, `version`, `ping`, `check_conn`, a pool |
| **VelocyPack** | `format=velocypack` (or `Config::format(Format::VelocyPack)`) asks for every answer in ArangoDB's binary JSON: about a quarter smaller, and written by the server with no JSON step. A batch of results is read where it lies, with no parsing: strings in place, numbers read when asked for, every length checked; arrays, objects and whole results are written as JSON only when asked for, into buffers the client keeps. A write's key, id and revision are read the same way; any other answer (a document read, errors, `request`) is written as JSON whole and read as before. Values are the same as from JSON: a double that is a whole number is an integer, as the server's JSON writes it. On the 1000-document queries it takes 14 to 29% less client CPU than JSON (31% fewer instructions); reading or writing one document takes 2 to 7% more, for its JSON. Allocation-free once warm, fuzzed, and the live and kinetio suites run in both formats in CI |

### Performance

One client, one caller, ArangoDB 3.12 (one server, in Docker) on the same
4-core machine, against caduceus's `arangodb` package. Medians of three
rounds; details in [BENCHMARKS.md](#benchmarks).

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Read | 468 µs | 218 µs | **212 µs** | 227 µs | **22.0 µs** (−90%) | 23.7 µs | 84 / **0** |
| Replace | 630 µs | 320 µs | **281 µs** | 262 µs | **25.0 µs** (−90%) | 26.2 µs | 98 / **0** |
| Query1 | 930 µs | 686 µs | **671 µs** | 315 µs | **39.2 µs** (−88%) | 43.1 µs | 118 / **0** |
| Query1000 | 19.9 ms | **6.78 ms** | 8.95 ms | 6.12 ms | **560 µs** (−91%) | 595 µs | 8155 / **0** |
| Query1000Batch100 | 22.2 ms | **10.0 ms** | 11.0 ms | 9.59 ms | **892 µs** (−91%) | 915 µs | 9134 / **0** |

## Benchmarks

ArangoDB 3.12 (the `arangodb:3.12` image, one server, authentication on)
on the same 4-core Linux machine, over 127.0.0.1. caduceus e297ee3 on
Go 1.27.5; dbio-arangodb from this repository, one client, blocking and on
kinetio (`KINETIO_SPIN_US=0`). Three rounds; each cell is the median. The
collection `bench` of the database `dbio_bench` has 1000 documents
`{id, name, amount}`. dbio hands out values as `&str`, numbers and booleans
read where they lie in the response; caduceus decodes with `encoding/json`.

| workload | caduceus wall | dbio wall | dbio-kinetio wall | caduceus CPU | dbio CPU | dbio-kinetio CPU | allocs: caduceus / dbio |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Read | 468 µs | 218 µs | **212 µs** | 227 µs | **22.0 µs** (−90%) | 23.7 µs | 84 / **0** |
| Replace | 630 µs | 320 µs | **281 µs** | 262 µs | **25.0 µs** (−90%) | 26.2 µs | 98 / **0** |
| Query1 | 930 µs | 686 µs | **671 µs** | 315 µs | **39.2 µs** (−88%) | 43.1 µs | 118 / **0** |
| Query1000 | 19.9 ms | **6.78 ms** | 8.95 ms | 6.12 ms | **560 µs** (−91%) | 595 µs | 8155 / **0** |
| Query1000Batch100 | 22.2 ms | **10.0 ms** | 11.0 ms | 9.59 ms | **892 µs** (−91%) | 915 µs | 9134 / **0** |

Read reads one document by key (caduceus into a `json.RawMessage`); Replace
replaces one; Query1 finds one document by a bind variable; Query1000 reads
the whole collection in one batch, and Query1000Batch100 in batches of 100,
ten round trips; each result's `id`, `name` and `amount` are read (caduceus's
`Cursor.Scan` into a struct). The wall time is mostly the server's; the
driver's cost is the CPU column. caduceus goes through `net/http`; dbio
writes the request into a buffer it keeps and reads the response where it
lies.

### Running it

    # dbio: loads the collection, in a database dbio_bench that must exist
    ARANGO_URL='arangodb://root:secret@127.0.0.1:8529/dbio_bench' KINETIO_SPIN_US=0 \
        cargo run --release -p dbio-arangodb --example bench Arango

    # caduceus: save the file below as arangodb/zz_arangodb_bench_test.go in
    # its repository, then
    cd arangodb && ARANGO_URL='arangodb://root:secret@127.0.0.1:8529/dbio_bench' \
        go test -run x -bench ZZArango -benchtime 2s .

```go
package arangodb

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

func BenchmarkZZArango(b *testing.B) {
	ctx := b.Context()
	c, err := Connect(ctx, os.Getenv("ARANGO_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	keys := make([]string, 1000)
	docs := make([]json.RawMessage, 1000)
	for i := range keys {
		keys[i] = fmt.Sprint(i)
		docs[i] = json.RawMessage(fmt.Sprintf(`{"id":%d,"name":"customer","amount":%g}`, i, float64(i)*1.5))
	}
	b.Run("Read", func(b *testing.B) {
		zzRun(b, func(i int) {
			var d json.RawMessage
			if _, err := c.ReadDocument(ctx, "bench", keys[i%1000], &d); err != nil || len(d) == 0 {
				b.Fatal(err)
			}
		})
	})
	b.Run("Replace", func(b *testing.B) {
		zzRun(b, func(i int) {
			if _, err := c.ReplaceDocument(ctx, "bench", keys[i%1000], docs[i%1000], nil); err != nil {
				b.Fatal(err)
			}
		})
	})
	b.Run("Query1", func(b *testing.B) {
		zzRun(b, func(i int) {
			cur, err := c.Query(ctx, "FOR d IN bench FILTER d._key == @k RETURN d", map[string]any{"k": keys[i%1000]})
			if err != nil {
				b.Fatal(err)
			}
			var d zzDoc
			n := 0
			for cur.Next() {
				if err := cur.Scan(&d); err != nil {
					b.Fatal(err)
				}
				n += len(d.Name)
			}
			if cur.Err() != nil || n != 8 {
				b.Fatal(cur.Err(), n)
			}
			_ = cur.Close()
		})
	})
	b.Run("Query1000", func(b *testing.B) {
		zzRun(b, func(i int) {
			cur, err := c.Query(ctx, "FOR d IN bench RETURN d", nil)
			if err != nil {
				b.Fatal(err)
			}
			var d zzDoc
			n := 0
			for cur.Next() {
				if err := cur.Scan(&d); err != nil {
					b.Fatal(err)
				}
				n += len(d.Name)
			}
			if cur.Err() != nil || n != 8000 {
				b.Fatal(cur.Err(), n)
			}
			_ = cur.Close()
		})
	})
	b.Run("Query1000Batch100", func(b *testing.B) {
		zzRun(b, func(i int) {
			cur, err := c.QueryWith(ctx, "FOR d IN bench RETURN d", nil, &QueryOptions{BatchSize: 100})
			if err != nil {
				b.Fatal(err)
			}
			var d zzDoc
			n := 0
			for cur.Next() {
				if err := cur.Scan(&d); err != nil {
					b.Fatal(err)
				}
				n += len(d.Name)
			}
			if cur.Err() != nil || n != 8000 {
				b.Fatal(cur.Err(), n)
			}
			_ = cur.Close()
		})
	})
}
```

## Not supported

VelocyStream: ArangoDB 3.12 dropped it. VelocyPack over HTTP is supported
(`format=velocypack`).
