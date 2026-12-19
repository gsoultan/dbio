//! dbio-mongo on the workloads of caduceus/mongo/bench_live_test.go: the
//! same collection (bench.docs), documents and counts, on the blocking API
//! and on kinetio's.
//!
//!     MONGO_URL=... cargo run --release -p dbio-mongo --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_mongo::bson::{Array, Doc, Document, FromDoc, Writer};
use dbio_mongo::{Conn, doc};

/// caduceus's benchDoc, read in place.
struct BenchDoc<'a> {
    id: i32,
    name: &'a str,
    amount: f64,
    tags: [&'a str; 2],
}

impl<'a> BenchDoc<'a> {
    #[inline]
    fn read(d: Doc<'a>) -> Self {
        let mut tags = [""; 2];
        let a: Array = d.get("tags").unwrap();
        for (t, v) in tags.iter_mut().zip(a.iter_as::<&str>()) {
            *t = v.unwrap();
        }
        BenchDoc { id: d.get("_id").unwrap(), name: d.get("name").unwrap(), amount: d.get("amount").unwrap(), tags }
    }
}

impl Document for BenchDoc<'_> {
    #[inline]
    fn write_fields(&self, w: &mut Writer<'_>) {
        w.int32("_id", self.id);
        w.string("name", self.name);
        w.double("amount", self.amount);
        w.array("tags", self.tags);
    }
}

/// caduceus's benchDoc decoded as Go decodes it: strings copied out.
#[allow(dead_code)]
struct Owned {
    id: i32,
    name: String,
    amount: f64,
    tags: Vec<String>,
}

impl FromDoc for Owned {
    fn from_doc(d: Doc<'_>) -> dbio_mongo::Result<Self> {
        Ok(Owned { id: d.get("_id")?, name: d.get("name")?, amount: d.get("amount")?, tags: d.get("tags")? })
    }
}

fn fixture_one(c: &mut Conn) {
    let mut t = c.collection("bench", "docs");
    t.delete_many(&doc! {}).unwrap();
    t.insert_one(&BenchDoc { id: 1, name: "x", amount: 1.5, tags: ["a", "b"] }).unwrap();
}

fn fixture_1000(c: &mut Conn) {
    let mut t = c.collection("bench", "docs");
    t.delete_many(&doc! {}).unwrap();
    t.insert_many((0..1000).map(|i| BenchDoc { id: i, name: "customer", amount: 1.5, tags: ["a", "b"] })).unwrap();
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    if want("MongoFindOne") {
        fixture_one(&mut c);
        let mut t = c.collection("bench", "docs");
        bench("MongoFindOne/dbio", |_| {
            let d = BenchDoc::read(t.find_one(&doc! { "_id": 1 }).unwrap().unwrap());
            assert_eq!(d.id, 1);
        });
        bench("MongoFindOneOwned/dbio", |_| {
            let d: Owned = t.find_one_as(&doc! { "_id": 1 }).unwrap().unwrap();
            assert_eq!(d.id, 1);
        });
    }
    if want("MongoFind1000") {
        fixture_1000(&mut c);
        let mut t = c.collection("bench", "docs");
        bench("MongoFind1000/dbio", |_| {
            let mut cur = t.find(&doc! {}).unwrap();
            let mut n = 0;
            while let Some(d) = cur.next().unwrap() {
                let d = BenchDoc::read(d);
                assert_eq!(d.tags.len(), 2);
                n += 1;
            }
            assert_eq!(n, 1000);
        });
        bench("MongoFind1000Owned/dbio", |_| {
            let mut cur = t.find(&doc! {}).unwrap();
            let mut n = 0;
            while let Some(d) = cur.next_as::<Owned>().unwrap() {
                assert_eq!(d.tags.len(), 2);
                n += 1;
            }
            assert_eq!(n, 1000);
        });
    }
    if want("MongoInsertMany1000") {
        let mut t = c.collection("bench", "docs");
        let mut k = 0;
        bench("MongoInsertMany1000/dbio", |_| {
            t.delete_many(&doc! {}).unwrap();
            let start = k;
            k += 1000;
            let docs = (start..start + 1000).map(|id| BenchDoc { id, name: "customer", amount: 1.5, tags: ["a", "b"] });
            assert_eq!(t.insert_many(docs).unwrap(), 1000);
        });
    }
    kinetio(url, want);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    runtime().block_on(async {
        let mut c = dbio_mongo::kinetio::Conn::connect(url).await.unwrap();
        if want("MongoFindOne") {
            let mut t = c.collection("bench", "docs");
            t.delete_many(&doc! {}).await.unwrap();
            t.insert_one(&BenchDoc { id: 1, name: "x", amount: 1.5, tags: ["a", "b"] }).await.unwrap();
            bench_async!("MongoFindOne/dbio-kinetio", |_i| {
                let d = BenchDoc::read(t.find_one(&doc! { "_id": 1 }).await.unwrap().unwrap());
                assert_eq!(d.id, 1);
            });
        }
        if want("MongoFind1000") {
            let mut t = c.collection("bench", "docs");
            t.delete_many(&doc! {}).await.unwrap();
            t.insert_many((0..1000).map(|i| BenchDoc { id: i, name: "customer", amount: 1.5, tags: ["a", "b"] }))
                .await
                .unwrap();
            bench_async!("MongoFind1000/dbio-kinetio", |_i| {
                let mut cur = t.find(&doc! {}).await.unwrap();
                let mut n = 0;
                while let Some(d) = cur.next().await.unwrap() {
                    let d = BenchDoc::read(d);
                    assert_eq!(d.tags.len(), 2);
                    n += 1;
                }
                assert_eq!(n, 1000);
            });
        }
        if want("MongoInsertMany1000") {
            let mut t = c.collection("bench", "docs");
            let mut k = 0;
            bench_async!("MongoInsertMany1000/dbio-kinetio", |_i| {
                t.delete_many(&doc! {}).await.unwrap();
                let start = k;
                k += 1000;
                let docs =
                    (start..start + 1000).map(|id| BenchDoc { id, name: "customer", amount: 1.5, tags: ["a", "b"] });
                assert_eq!(t.insert_many(docs).await.unwrap(), 1000);
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("MONGO_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set MONGO_URL to the server to measure"),
    }
}
