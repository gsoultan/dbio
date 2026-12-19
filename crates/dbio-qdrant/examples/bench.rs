//! dbio-qdrant on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `bench` collection of 1000 points with 8-dimensional
//! vectors and payloads `{n, name, amount}`, `n` indexed; a point read by
//! id, an upsert of one, a search for the 10 nearest, one for the 100
//! nearest under a filter, a count under a filter and an upsert of 100, on
//! the blocking API and on kinetio's.
//!
//!     QDRANT_URL=... cargo run --release -p dbio-qdrant --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_qdrant::{
    Batch, CollectionConfig, Condition, Conn, Distance, FieldType, Filter, Point, PointId, Points, Range, Search,
    Value, VectorParams,
};

const COLL: &str = "bench";

struct Fixture {
    vectors: Vec<[f32; 8]>,
}

fn vector(i: usize) -> [f32; 8] {
    let mut v = [0f32; 8];
    for (j, x) in v.iter_mut().enumerate() {
        *x = (((i * 31 + j * 17) % 97) as f32) / 97.0 + 0.01;
    }
    v
}

fn add(batch: &mut Batch, f: &Fixture, i: usize) {
    let payload =
        [("n", Value::Int(i as i64)), ("name", Value::Str("customer")), ("amount", Value::Float(i as f64 * 1.5))];
    batch
        .add(&Point { id: PointId::Num(i as u64), vector: &f.vectors[i], payload: &payload, ..Default::default() })
        .unwrap();
}

/// Loads the collection, if it is not there with its points.
fn fixture(c: &mut Conn) -> Fixture {
    let f = Fixture { vectors: (0..1000).map(vector).collect() };
    if c.count(COLL, None, true).ok() != Some(1000) {
        let _ = c.delete_collection(COLL);
        c.create_collection(&CollectionConfig {
            name: COLL,
            vectors: Some(VectorParams { size: 8, distance: Distance::Cosine, ..Default::default() }),
            ..Default::default()
        })
        .unwrap();
        c.create_field_index(COLL, "n", FieldType::Integer).unwrap();
        let mut batch = Batch::new();
        for i in 0..1000 {
            add(&mut batch, &f, i);
        }
        c.upsert_batch(COLL, &mut batch, true).unwrap();
    }
    f
}

fn search<'a>(v: &'a [f32], filter: Option<&'a Filter<'a>>, limit: u64) -> Search<'a> {
    Search { vector: v, filter, limit, with_payload: true, ..Default::default() }
}

/// Every payload field and the score of each hit, the name borrowed.
fn read(hits: &mut Points<'_>) -> usize {
    let mut n = 0;
    while let Some(h) = hits.next().unwrap() {
        let (_, name, _): (i64, &str, f64) = (h.get("n").unwrap(), h.get("name").unwrap(), h.get("amount").unwrap());
        assert!(h.score > -2.0);
        n += name.len();
    }
    n
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let k = |i: i64| (i % 1000) as usize;
    let lt = [Condition::range("n", Range { lt: Some(500.0), ..Default::default() })];
    let half = Filter { must: &lt, ..Default::default() };
    let mut one = Batch::with_capacity(1 << 10);
    let mut batch = Batch::with_capacity(64 << 10);
    if want("QdrantGet") {
        bench("QdrantGet/dbio", |i| {
            let mut p = c.get(COLL, &[PointId::Num(k(i) as u64)], false).unwrap();
            assert_eq!(p.next().unwrap().unwrap().get::<&str>("name").unwrap().len(), 8);
        });
    }
    if want("QdrantUpsert") {
        bench("QdrantUpsert/dbio", |i| {
            add(&mut one, &f, k(i));
            c.upsert_batch(COLL, &mut one, true).unwrap();
        });
    }
    if want("QdrantSearch10") {
        bench("QdrantSearch10/dbio", |i| {
            assert_eq!(read(&mut c.search(COLL, &search(&f.vectors[k(i)], None, 10)).unwrap()), 80);
        });
    }
    if want("QdrantSearch100Filter") {
        bench("QdrantSearch100Filter/dbio", |i| {
            assert_eq!(read(&mut c.search(COLL, &search(&f.vectors[k(i)], Some(&half), 100)).unwrap()), 800);
        });
    }
    if want("QdrantCount") {
        bench("QdrantCount/dbio", |_| assert_eq!(c.count(COLL, Some(&half), true).unwrap(), 500));
    }
    if want("QdrantBatch100") {
        bench("QdrantBatch100/dbio", |i| {
            for j in 0..100 {
                add(&mut batch, &f, k(i * 100 + j));
            }
            c.upsert_batch(COLL, &mut batch, true).unwrap();
        });
    }
    drop(c);
    kinetio(url, want, &f);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, f: &Fixture) {
    runtime().block_on(async {
        let mut c = dbio_qdrant::kinetio::Conn::connect(url).await.unwrap();
        let k = |i: i64| (i % 1000) as usize;
        let lt = [Condition::range("n", Range { lt: Some(500.0), ..Default::default() })];
        let half = Filter { must: &lt, ..Default::default() };
        let mut one = Batch::with_capacity(1 << 10);
        let mut batch = Batch::with_capacity(64 << 10);
        if want("QdrantGet") {
            bench_async!("QdrantGet/dbio-kinetio", |i| {
                let mut p = c.get(COLL, &[PointId::Num(k(i) as u64)], false).await.unwrap();
                assert_eq!(p.next().unwrap().unwrap().get::<&str>("name").unwrap().len(), 8);
            });
        }
        if want("QdrantUpsert") {
            bench_async!("QdrantUpsert/dbio-kinetio", |i| {
                add(&mut one, f, k(i));
                c.upsert_batch(COLL, &mut one, true).await.unwrap();
            });
        }
        if want("QdrantSearch10") {
            bench_async!("QdrantSearch10/dbio-kinetio", |i| {
                assert_eq!(read(&mut c.search(COLL, &search(&f.vectors[k(i)], None, 10)).await.unwrap()), 80);
            });
        }
        if want("QdrantSearch100Filter") {
            bench_async!("QdrantSearch100Filter/dbio-kinetio", |i| {
                assert_eq!(read(&mut c.search(COLL, &search(&f.vectors[k(i)], Some(&half), 100)).await.unwrap()), 800);
            });
        }
        if want("QdrantCount") {
            bench_async!("QdrantCount/dbio-kinetio", |_i| {
                assert_eq!(c.count(COLL, Some(&half), true).await.unwrap(), 500);
            });
        }
        if want("QdrantBatch100") {
            bench_async!("QdrantBatch100/dbio-kinetio", |i| {
                for j in 0..100 {
                    add(&mut batch, f, k(i * 100 + j));
                }
                c.upsert_batch(COLL, &mut batch, true).await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("QDRANT_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set QDRANT_URL to the server to measure"),
    }
}
