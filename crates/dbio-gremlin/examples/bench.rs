//! dbio-gremlin on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: 1000 `bench` vertices of `(bid, name, amount)`, one read
//! by id as a projected map, 100 at once as vertices, 1000 maps the server
//! makes up, and an update, on the blocking API and on kinetio's.
//!
//!     GREMLIN_URL=... cargo run --release -p dbio-gremlin --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_gremlin::{Conn, Map, Vertex};

const FIXTURE: &str = "g.V().hasLabel('bench').drop().iterate(); \
    (0..999).collect { g.addV('bench').property('bid', it).property('name', 'customer').property('amount', 1.5d).next().id() }";
const ONE: &str = "g.V(vid).project('bid', 'name', 'amount').by('bid').by('name').by('amount')";
const ROWS: &str = "(0..999).collect { [i: it, name: 'customer', amount: it * 1.5d] }";
const VERTICES: &str = "g.V(vids)";
const SET: &str = "g.V(vid).property('amount', a).iterate()";

/// Every entry of a map, the string borrowed from the reply.
#[inline]
fn read(m: Map<'_>, k: &str) -> (i64, usize, f64) {
    (m.get(k).unwrap(), m.get::<&str>("name").unwrap().len(), m.get("amount").unwrap())
}

/// A vertex's properties, the string borrowed.
#[inline]
fn vertex(v: Vertex<'_>) -> (i64, usize, f64) {
    (v.value("bid").unwrap(), v.value::<&str>("name").unwrap().len(), v.value("amount").unwrap())
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    let ids: Vec<i64> = c.query_all(FIXTURE, &()).unwrap();
    assert_eq!(ids.len(), 1000);
    let first: Vec<i64> = ids[..100].to_vec();
    if want("GremlinQueryOne") {
        bench("GremlinQueryOne/dbio", |i| {
            let k = i % 1000;
            let mut r = c.submit(ONE, &(("vid", ids[k as usize]),)).unwrap();
            assert_eq!(read(r.next_as().unwrap().unwrap(), "bid").0, k);
        });
    }
    if want("GremlinRows1000") {
        bench("GremlinRows1000/dbio", |_| {
            let mut r = c.submit(ROWS, &()).unwrap();
            let mut n = 0;
            while let Some(m) = r.next_as().unwrap() {
                n += read(m, "i").1;
            }
            assert_eq!(n, 8000);
        });
    }
    if want("GremlinVertices100") {
        bench("GremlinVertices100/dbio", |_| {
            let mut r = c.submit(VERTICES, &(("vids", &first),)).unwrap();
            let mut n = 0;
            while let Some(v) = r.next_as().unwrap() {
                n += vertex(v).1;
            }
            assert_eq!(n, 800);
        });
    }
    if want("GremlinWrite") {
        bench("GremlinWrite/dbio", |_| {
            c.execute(SET, &(("vid", ids[1]), ("a", 2.5))).unwrap();
        });
    }
    drop(c);
    kinetio(url, want, &ids, &first);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, ids: &[i64], first: &Vec<i64>) {
    runtime().block_on(async {
        let mut c = dbio_gremlin::kinetio::Conn::connect(url).await.unwrap();
        if want("GremlinQueryOne") {
            bench_async!("GremlinQueryOne/dbio-kinetio", |i| {
                let k = i % 1000;
                let mut r = c.submit(ONE, &(("vid", ids[k as usize]),)).await.unwrap();
                assert_eq!(read(r.next_as().await.unwrap().unwrap(), "bid").0, k);
            });
        }
        if want("GremlinRows1000") {
            bench_async!("GremlinRows1000/dbio-kinetio", |_i| {
                let mut r = c.submit(ROWS, &()).await.unwrap();
                let mut n = 0;
                while let Some(m) = r.next_as().await.unwrap() {
                    n += read(m, "i").1;
                }
                assert_eq!(n, 8000);
            });
        }
        if want("GremlinVertices100") {
            bench_async!("GremlinVertices100/dbio-kinetio", |_i| {
                let mut r = c.submit(VERTICES, &(("vids", first),)).await.unwrap();
                let mut n = 0;
                while let Some(v) = r.next_as().await.unwrap() {
                    n += vertex(v).1;
                }
                assert_eq!(n, 800);
            });
        }
        if want("GremlinWrite") {
            bench_async!("GremlinWrite/dbio-kinetio", |_i| {
                c.execute(SET, &(("vid", ids[1]), ("a", 2.5))).await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("GREMLIN_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set GREMLIN_URL to the server to measure"),
    }
}
