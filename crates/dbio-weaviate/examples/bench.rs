//! dbio-weaviate on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `Bench` class of 1000 objects `{n, name, amount}` with
//! 8-dimensional vectors; an object read by id, a replace, a near-vector
//! search for 10 hits, one for 100 hits under a filter, a count under a
//! filter and a batch of 100 objects, on the blocking API and on kinetio's.
//!
//!     WEAVIATE_URL=... cargo run --release -p dbio-weaviate --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_weaviate::{Batch, Conn, GetRequest, Hits, NearVector, Object, Where};

const CLASS: &str = "Bench";
const PROPS: &[&str] = &["n", "name", "amount"];
const DISTANCE: &[&str] = &["distance"];

struct Fixture {
    ids: Vec<String>,
    props: Vec<String>,
    vectors: Vec<[f32; 8]>,
}

impl Fixture {
    fn object(&self, i: usize) -> Object<'_> {
        Object {
            class: CLASS,
            id: &self.ids[i],
            properties: &self.props[i],
            vector: &self.vectors[i],
            ..Default::default()
        }
    }
}

fn vector(i: usize) -> [f32; 8] {
    let mut v = [0f32; 8];
    for (j, x) in v.iter_mut().enumerate() {
        *x = (((i * 31 + j * 17) % 97) as f32) / 97.0;
    }
    v
}

/// Loads the class, if it is not there with its objects.
fn fixture(c: &mut Conn) -> Fixture {
    let f = Fixture {
        ids: (0..1000).map(|i| format!("00000000-0000-0000-0000-{i:012}")).collect(),
        props: (0..1000).map(|i| format!(r#"{{"n":{i},"name":"customer","amount":{}}}"#, i as f64 * 1.5)).collect(),
        vectors: (0..1000).map(vector).collect(),
    };
    if c.count(CLASS, None, "").ok() != Some(1000) {
        let _ = c.delete_class(CLASS);
        c.create_class(
            r#"{"class":"Bench","vectorizer":"none","properties":[{"name":"n","dataType":["int"]},{"name":"name","dataType":["text"]},{"name":"amount","dataType":["number"]}]}"#,
        )
        .unwrap();
        let mut batch = Batch::new();
        for chunk in 0..10 {
            for i in chunk * 100..chunk * 100 + 100 {
                batch.add(&f.object(i)).unwrap();
            }
            assert_eq!(c.batch_create(&mut batch).unwrap().failed(), 0);
        }
    }
    f
}

fn search<'a>(v: &'a [f32], filter: Option<&'a Where<'a>>, limit: u32) -> GetRequest<'a> {
    GetRequest {
        class: CLASS,
        properties: PROPS,
        additional: DISTANCE,
        near_vector: Some(NearVector { vector: v, ..Default::default() }),
        filter,
        limit,
        ..Default::default()
    }
}

/// Every property and the distance of each hit, the name borrowed.
fn read(hits: &mut Hits<'_>) -> usize {
    let mut n = 0;
    while let Some(h) = hits.next().unwrap() {
        let (_, name, _): (i64, &str, f64) = (h.get("n").unwrap(), h.get("name").unwrap(), h.get("amount").unwrap());
        assert!(h.distance.is_some());
        n += name.len();
    }
    n
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let k = |i: i64| (i % 1000) as usize;
    let half = Where::lt(&["n"], 500);
    let mut batch = Batch::with_capacity(64 << 10);
    if want("WeaviateGet") {
        bench("WeaviateGet/dbio", |i| {
            assert!(!c.get(CLASS, &f.ids[k(i)], "", false).unwrap().unwrap().properties.is_empty());
        });
    }
    if want("WeaviateReplace") {
        bench("WeaviateReplace/dbio", |i| c.replace(&f.object(k(i))).unwrap());
    }
    if want("WeaviateSearch10") {
        bench("WeaviateSearch10/dbio", |i| {
            assert_eq!(read(&mut c.search(&search(&f.vectors[k(i)], None, 10)).unwrap()), 80);
        });
    }
    if want("WeaviateSearch100Filter") {
        bench("WeaviateSearch100Filter/dbio", |i| {
            assert_eq!(read(&mut c.search(&search(&f.vectors[k(i)], Some(&half), 100)).unwrap()), 800);
        });
    }
    if want("WeaviateCount") {
        bench("WeaviateCount/dbio", |_| assert_eq!(c.count(CLASS, Some(&half), "").unwrap(), 500));
    }
    if want("WeaviateBatch100") {
        bench("WeaviateBatch100/dbio", |i| {
            for j in 0..100 {
                batch.add(&f.object(k(i * 100 + j))).unwrap();
            }
            assert_eq!(c.batch_create(&mut batch).unwrap().failed(), 0);
        });
    }
    drop(c);
    kinetio(url, want, &f);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, f: &Fixture) {
    runtime().block_on(async {
        let mut c = dbio_weaviate::kinetio::Conn::connect(url).await.unwrap();
        let k = |i: i64| (i % 1000) as usize;
        let half = Where::lt(&["n"], 500);
        let mut batch = Batch::with_capacity(64 << 10);
        if want("WeaviateGet") {
            bench_async!("WeaviateGet/dbio-kinetio", |i| {
                assert!(!c.get(CLASS, &f.ids[k(i)], "", false).await.unwrap().unwrap().properties.is_empty());
            });
        }
        if want("WeaviateReplace") {
            bench_async!("WeaviateReplace/dbio-kinetio", |i| {
                c.replace(&f.object(k(i))).await.unwrap();
            });
        }
        if want("WeaviateSearch10") {
            bench_async!("WeaviateSearch10/dbio-kinetio", |i| {
                assert_eq!(read(&mut c.search(&search(&f.vectors[k(i)], None, 10)).await.unwrap()), 80);
            });
        }
        if want("WeaviateSearch100Filter") {
            bench_async!("WeaviateSearch100Filter/dbio-kinetio", |i| {
                assert_eq!(read(&mut c.search(&search(&f.vectors[k(i)], Some(&half), 100)).await.unwrap()), 800);
            });
        }
        if want("WeaviateCount") {
            bench_async!("WeaviateCount/dbio-kinetio", |_i| {
                assert_eq!(c.count(CLASS, Some(&half), "").await.unwrap(), 500);
            });
        }
        if want("WeaviateBatch100") {
            bench_async!("WeaviateBatch100/dbio-kinetio", |i| {
                for j in 0..100 {
                    batch.add(&f.object(k(i * 100 + j))).unwrap();
                }
                assert_eq!(c.batch_create(&mut batch).await.unwrap().failed(), 0);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("WEAVIATE_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set WEAVIATE_URL to the server to measure"),
    }
}
