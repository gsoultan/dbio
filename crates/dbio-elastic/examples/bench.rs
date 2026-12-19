//! dbio-elastic on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `dbio_bench` index of 1000 `{id, name, amount}`
//! documents; a get by id, an index by id, a search for 10 hits, a count, a
//! bulk of 100 writes, and SQL reading all 1000, on the blocking API and on
//! kinetio's.
//!
//!     ELASTIC_URL=... cargo run --release -p dbio-elastic --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_elastic::{Bulk, Conn, Refresh, Row};

const INDEX: &str = "dbio_bench";
const SEARCH: &str = r#"{"query":{"range":{"id":{"lt":500}}},"size":10}"#;
const SQL: &str = "SELECT id, name, amount FROM dbio_bench";

/// Every column, the string borrowed from the page.
#[inline]
fn read(r: &Row<'_>) -> (i32, usize, f64) {
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap())
}

struct Fixture {
    ids: Vec<String>,
    docs: Vec<String>,
}

/// Loads the index, if it is not there with its documents.
fn fixture(c: &mut Conn) -> Fixture {
    let ids: Vec<String> = (0..1000).map(|i| i.to_string()).collect();
    let docs: Vec<String> =
        (0..1000).map(|i| format!(r#"{{"id":{i},"name":"customer","amount":{}}}"#, i as f64 * 1.5)).collect();
    if c.count(INDEX, "").ok() != Some(1000) {
        let _ = c.delete_index(INDEX);
        c.create_index(
            INDEX,
            r#"{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"id":{"type":"integer"},"name":{"type":"keyword"},"amount":{"type":"double"}}}}"#,
        )
        .unwrap();
        let mut bulk = Bulk::new();
        for (id, doc) in ids.iter().zip(&docs) {
            bulk.index(INDEX, id, doc);
        }
        assert!(!c.bulk(&mut bulk, Refresh::Yes).unwrap().errors());
    }
    Fixture { ids, docs }
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let k = |i: i64| (i % 1000) as usize;
    if want("ElasticGet") {
        bench("ElasticGet/dbio", |i| {
            assert!(!c.get(INDEX, &f.ids[k(i)]).unwrap().unwrap().is_empty());
        });
    }
    if want("ElasticIndex") {
        bench("ElasticIndex/dbio", |i| {
            c.index(INDEX, &f.ids[k(i)], &f.docs[k(i)], Refresh::No).unwrap();
        });
    }
    if want("ElasticSearch10") {
        bench("ElasticSearch10/dbio", |_| {
            let r = c.search(INDEX, SEARCH).unwrap();
            assert_eq!(r.len(), 10);
            assert!(r.hits().map(|h| h.id.len() + h.source.len()).sum::<usize>() > 0);
        });
    }
    if want("ElasticCount") {
        bench("ElasticCount/dbio", |_| assert_eq!(c.count(INDEX, "").unwrap(), 1000));
    }
    let mut bulk = Bulk::new();
    if want("ElasticBulk100") {
        bench("ElasticBulk100/dbio", |i| {
            for j in 0..100 {
                let n = k(i * 100 + j);
                bulk.index(INDEX, &f.ids[n], &f.docs[n]);
            }
            let r = c.bulk(&mut bulk, Refresh::No).unwrap();
            assert!(!r.errors() && r.len() == 100);
        });
    }
    if want("ElasticSQL1000") {
        bench("ElasticSQL1000/dbio", |_| {
            let mut rows = c.query(SQL, &()).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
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
        let mut c = dbio_elastic::kinetio::Conn::connect(url).await.unwrap();
        let k = |i: i64| (i % 1000) as usize;
        if want("ElasticGet") {
            bench_async!("ElasticGet/dbio-kinetio", |i| {
                assert!(!c.get(INDEX, &f.ids[k(i)]).await.unwrap().unwrap().is_empty());
            });
        }
        if want("ElasticIndex") {
            bench_async!("ElasticIndex/dbio-kinetio", |i| {
                c.index(INDEX, &f.ids[k(i)], &f.docs[k(i)], Refresh::No).await.unwrap();
            });
        }
        if want("ElasticSearch10") {
            bench_async!("ElasticSearch10/dbio-kinetio", |_i| {
                let r = c.search(INDEX, SEARCH).await.unwrap();
                assert_eq!(r.len(), 10);
                assert!(r.hits().map(|h| h.id.len() + h.source.len()).sum::<usize>() > 0);
            });
        }
        if want("ElasticCount") {
            bench_async!("ElasticCount/dbio-kinetio", |_i| {
                assert_eq!(c.count(INDEX, "").await.unwrap(), 1000);
            });
        }
        let mut bulk = Bulk::new();
        if want("ElasticBulk100") {
            bench_async!("ElasticBulk100/dbio-kinetio", |i| {
                for j in 0..100 {
                    let n = k(i * 100 + j);
                    bulk.index(INDEX, &f.ids[n], &f.docs[n]);
                }
                let r = c.bulk(&mut bulk, Refresh::No).await.unwrap();
                assert!(!r.errors() && r.len() == 100);
            });
        }
        if want("ElasticSQL1000") {
            bench_async!("ElasticSQL1000/dbio-kinetio", |_i| {
                let mut rows = c.query(SQL, &()).await.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8000);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("ELASTIC_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set ELASTIC_URL to the server to measure"),
    }
}
