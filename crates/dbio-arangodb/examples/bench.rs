//! dbio-arangodb on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `bench` collection of 1000 `{id, name, amount}`
//! documents; a document read by key, a replace, a query for one document by
//! a bind variable, a query reading all 1000 in one batch, and in batches of
//! 100, on the blocking API and on kinetio's.
//!
//!     ARANGO_URL=... cargo run --release -p dbio-arangodb --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_arangodb::{CollectionOptions, Conn, QueryOptions, Row, WriteOptions};

const ONE: &str = "FOR d IN bench FILTER d._key == @k RETURN d";
const ALL: &str = "FOR d IN bench RETURN d";

/// Every attribute, the string borrowed from the batch.
#[inline]
fn read(r: &Row<'_>) -> (i32, usize, f64) {
    (r.get("id").unwrap(), r.get::<&str, _>("name").unwrap().len(), r.get("amount").unwrap())
}

struct Fixture {
    keys: Vec<String>,
    docs: Vec<String>,
}

/// Loads the collection, if it is not there with its documents.
fn fixture(c: &mut Conn) -> Fixture {
    let keys: Vec<String> = (0..1000).map(|i| i.to_string()).collect();
    let docs: Vec<String> =
        (0..1000).map(|i| format!(r#"{{"id":{i},"name":"customer","amount":{}}}"#, i as f64 * 1.5)).collect();
    if c.query_scalar::<i64, _>("RETURN LENGTH(bench)", &()).ok() != Some(1000) {
        let _ = c.drop_collection("bench");
        c.create_collection("bench", &CollectionOptions::default()).unwrap();
        c.execute(
            "FOR i IN 0..999 INSERT {_key: TO_STRING(i), id: i, name: 'customer', amount: i * 1.5} INTO bench",
            &(),
        )
        .unwrap();
    }
    Fixture { keys, docs }
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let k = |i: i64| (i % 1000) as usize;
    let none = WriteOptions::default();
    let batch100 = QueryOptions { batch_size: 100, ..Default::default() };
    if want("ArangoRead") {
        bench("ArangoRead/dbio", |i| {
            assert!(!c.read_document("bench", &f.keys[k(i)]).unwrap().json.is_empty());
        });
    }
    if want("ArangoReplace") {
        bench("ArangoReplace/dbio", |i| {
            c.replace_document("bench", &f.keys[k(i)], &f.docs[k(i)], &none).unwrap();
        });
    }
    if want("ArangoQuery1") {
        bench("ArangoQuery1/dbio", |i| {
            let mut cur = c.query(ONE, &(("k", f.keys[k(i)].as_str()),)).unwrap();
            let mut n = 0;
            while let Some(r) = cur.next().unwrap() {
                n += read(&r).1;
            }
            assert_eq!(n, 8);
        });
    }
    if want("ArangoQuery1000") {
        bench("ArangoQuery1000/dbio", |_| {
            let mut cur = c.query(ALL, &()).unwrap();
            let mut n = 0;
            while let Some(r) = cur.next().unwrap() {
                n += read(&r).1;
            }
            assert_eq!(n, 8000);
        });
    }
    if want("ArangoQuery1000Batch100") {
        bench("ArangoQuery1000Batch100/dbio", |_| {
            let mut cur = c.query_with(ALL, &(), &batch100).unwrap();
            let mut n = 0;
            while let Some(r) = cur.next().unwrap() {
                n += read(&r).1;
            }
            assert_eq!(n, 8000);
        });
    }
    drop(c);
    kinetio(url, want, &f);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, f: &Fixture) {
    runtime().block_on(async {
        let mut c = dbio_arangodb::kinetio::Conn::connect(url).await.unwrap();
        let k = |i: i64| (i % 1000) as usize;
        let none = WriteOptions::default();
        let batch100 = QueryOptions { batch_size: 100, ..Default::default() };
        if want("ArangoRead") {
            bench_async!("ArangoRead/dbio-kinetio", |i| {
                assert!(!c.read_document("bench", &f.keys[k(i)]).await.unwrap().json.is_empty());
            });
        }
        if want("ArangoReplace") {
            bench_async!("ArangoReplace/dbio-kinetio", |i| {
                c.replace_document("bench", &f.keys[k(i)], &f.docs[k(i)], &none).await.unwrap();
            });
        }
        if want("ArangoQuery1") {
            bench_async!("ArangoQuery1/dbio-kinetio", |i| {
                let mut cur = c.query(ONE, &(("k", f.keys[k(i)].as_str()),)).await.unwrap();
                let mut n = 0;
                while let Some(r) = cur.next().await.unwrap() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8);
            });
        }
        if want("ArangoQuery1000") {
            bench_async!("ArangoQuery1000/dbio-kinetio", |_i| {
                let mut cur = c.query(ALL, &()).await.unwrap();
                let mut n = 0;
                while let Some(r) = cur.next().await.unwrap() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8000);
            });
        }
        if want("ArangoQuery1000Batch100") {
            bench_async!("ArangoQuery1000Batch100/dbio-kinetio", |_i| {
                let mut cur = c.query_with(ALL, &(), &batch100).await.unwrap();
                let mut n = 0;
                while let Some(r) = cur.next().await.unwrap() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8000);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("ARANGO_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set ARANGO_URL to the server to measure"),
    }
}
