//! dbio-milvus on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `bench` collection of 1000 rows `{id, n, name, amount}`
//! with 8-dimensional vectors under an HNSW index; a row queried by id, an
//! upsert of one, a search for the 10 nearest, one for the 100 nearest
//! under a filter, a count under a filter and an upsert of 100, each read
//! whole, on the blocking API and on kinetio's.
//!
//!     MILVUS_URL=... cargo run --release -p dbio-milvus --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_milvus::{CollectionOptions, Column, Conn, DataType, Field, Hits, Index, Query, Results, Schema, Search};

const COLL: &str = "bench";
const OUT: &[&str] = &["name", "n", "amount"];

struct Fixture {
    ids: Vec<i64>,
    names: Vec<&'static str>,
    amounts: Vec<f64>,
    flat: Vec<f32>,
    by_id: Vec<String>,
}

fn vector(i: usize) -> [f32; 8] {
    let mut v = [0f32; 8];
    for (j, x) in v.iter_mut().enumerate() {
        *x = (((i * 31 + j * 17) % 97) as f32) / 97.0 + 0.01;
    }
    v
}

impl Fixture {
    fn new() -> Self {
        Fixture {
            ids: (0..1000).collect(),
            names: vec!["customer"; 1000],
            amounts: (0..1000).map(|i| i as f64 * 1.5).collect(),
            flat: (0..1000).flat_map(vector).collect(),
            by_id: (0..1000).map(|i| format!("id == {i}")).collect(),
        }
    }

    /// Rows `s..s + n`.
    fn columns(&self, s: usize, n: usize) -> [Column<'_>; 5] {
        [
            Column::int64("id", &self.ids[s..s + n]),
            Column::int64("n", &self.ids[s..s + n]),
            Column::varchar("name", &self.names[s..s + n]),
            Column::double("amount", &self.amounts[s..s + n]),
            Column::float_vector("v", 8, &self.flat[s * 8..(s + n) * 8]),
        ]
    }

    fn vector(&self, i: usize) -> &[f32] {
        &self.flat[i * 8..i * 8 + 8]
    }
}

/// Loads the collection, if it is not there with its rows.
fn fixture(c: &mut Conn) -> Fixture {
    let f = Fixture::new();
    let count = |c: &mut Conn| -> Option<i64> {
        let rs = c.query(COLL, &Query { output_fields: &["count(*)"], ..Default::default() }).ok()?;
        rs.row(0).get("count(*)").ok()
    };
    if count(c) != Some(1000) {
        let _ = c.drop_collection(COLL);
        let fields = [
            Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
            Field { name: "n", data_type: DataType::INT64, ..Default::default() },
            Field { name: "name", data_type: DataType::VARCHAR, max_length: 64, ..Default::default() },
            Field { name: "amount", data_type: DataType::DOUBLE, ..Default::default() },
            Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 8, ..Default::default() },
        ];
        c.create_collection(
            &Schema { name: COLL, fields: &fields, ..Default::default() },
            &CollectionOptions::default(),
        )
        .unwrap();
        let hnsw = Index {
            index_type: "HNSW",
            metric: "COSINE",
            params: r#"{"M": 16, "efConstruction": 64}"#,
            ..Default::default()
        };
        c.create_index(COLL, "v", &hnsw).unwrap();
        c.load_collection(COLL).unwrap();
        c.insert(COLL, "", &f.columns(0, 1000)).unwrap();
        c.flush(&[COLL]).unwrap();
        while count(c) != Some(1000) {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }
    f
}

fn search<'a>(v: &'a [&'a [f32]], filter: &'a str, limit: u64) -> Search<'a> {
    Search { vectors: v, limit, filter, output_fields: OUT, ..Default::default() }
}

/// Every output field and the score of each hit, the name borrowed.
fn read(hits: &mut Hits<'_>) -> usize {
    let mut n = 0;
    while let Some(h) = hits.next() {
        let r = &h.fields;
        let (_, name, _): (i64, &str, f64) = (r.get("n").unwrap(), r.get("name").unwrap(), r.get("amount").unwrap());
        assert!(h.score > -2.0);
        n += name.len();
    }
    n
}

fn one(rs: &Results<'_>) -> usize {
    assert_eq!(rs.len(), 1);
    let r = rs.row(0);
    let (_, name, _): (i64, &str, f64) = (r.get("n").unwrap(), r.get("name").unwrap(), r.get("amount").unwrap());
    name.len()
}

fn count(rs: &Results<'_>) -> i64 {
    rs.row(0).get("count(*)").unwrap()
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let k = |i: i64| (i % 1000) as usize;
    if want("MilvusQuery") {
        bench("MilvusQuery/dbio", |i| {
            let q = Query { filter: &f.by_id[k(i)], output_fields: OUT, ..Default::default() };
            assert_eq!(one(&c.query(COLL, &q).unwrap()), 8);
        });
    }
    if want("MilvusUpsert") {
        bench("MilvusUpsert/dbio", |i| {
            assert_eq!(c.upsert(COLL, "", &f.columns(k(i), 1)).unwrap().count, 1);
        });
    }
    if want("MilvusSearch10") {
        bench("MilvusSearch10/dbio", |i| {
            assert_eq!(read(&mut c.search(COLL, &search(&[f.vector(k(i))], "", 10)).unwrap()), 80);
        });
    }
    if want("MilvusSearch100Filter") {
        bench("MilvusSearch100Filter/dbio", |i| {
            assert_eq!(read(&mut c.search(COLL, &search(&[f.vector(k(i))], "n < 500", 100)).unwrap()), 800);
        });
    }
    if want("MilvusCount") {
        let q = Query { filter: "n < 500", output_fields: &["count(*)"], ..Default::default() };
        bench("MilvusCount/dbio", |_| assert_eq!(count(&c.query(COLL, &q).unwrap()), 500));
    }
    if want("MilvusBatch100") {
        bench("MilvusBatch100/dbio", |i| {
            assert_eq!(c.upsert(COLL, "", &f.columns(k(i * 100), 100)).unwrap().count, 100);
        });
    }
    drop(c);
    kinetio(url, want, &f);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, f: &Fixture) {
    runtime().block_on(async {
        let mut c = dbio_milvus::kinetio::Conn::connect(url).await.unwrap();
        let k = |i: i64| (i % 1000) as usize;
        if want("MilvusQuery") {
            bench_async!("MilvusQuery/dbio-kinetio", |i| {
                let q = Query { filter: &f.by_id[k(i)], output_fields: OUT, ..Default::default() };
                assert_eq!(one(&c.query(COLL, &q).await.unwrap()), 8);
            });
        }
        if want("MilvusUpsert") {
            bench_async!("MilvusUpsert/dbio-kinetio", |i| {
                assert_eq!(c.upsert(COLL, "", &f.columns(k(i), 1)).await.unwrap().count, 1);
            });
        }
        if want("MilvusSearch10") {
            bench_async!("MilvusSearch10/dbio-kinetio", |i| {
                assert_eq!(read(&mut c.search(COLL, &search(&[f.vector(k(i))], "", 10)).await.unwrap()), 80);
            });
        }
        if want("MilvusSearch100Filter") {
            bench_async!("MilvusSearch100Filter/dbio-kinetio", |i| {
                assert_eq!(read(&mut c.search(COLL, &search(&[f.vector(k(i))], "n < 500", 100)).await.unwrap()), 800);
            });
        }
        if want("MilvusCount") {
            let q = Query { filter: "n < 500", output_fields: &["count(*)"], ..Default::default() };
            bench_async!("MilvusCount/dbio-kinetio", |_i| {
                assert_eq!(count(&c.query(COLL, &q).await.unwrap()), 500);
            });
        }
        if want("MilvusBatch100") {
            bench_async!("MilvusBatch100/dbio-kinetio", |i| {
                assert_eq!(c.upsert(COLL, "", &f.columns(k(i * 100), 100)).await.unwrap().count, 100);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("MILVUS_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set MILVUS_URL to the server to measure"),
    }
}
