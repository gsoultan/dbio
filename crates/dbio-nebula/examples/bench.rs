//! dbio-nebula on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: 1000 `bench` vertices of `(id, name, amount)` read by
//! id, 100 at once as vertices, 1000 rows the server makes up, and an
//! update, on the blocking API and on kinetio's.
//!
//!     NEBULA_URL=... cargo run --release -p dbio-nebula --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_nebula::{Conn, Row, Vertex};

const ONE: &str = "MATCH (v:bench) WHERE id(v) == $id RETURN v.bench.id, v.bench.name, v.bench.amount";
const ROWS: &str = "UNWIND range(0, 999) AS i RETURN i, 'customer' AS name, i * 1.5 AS amount";
const SET: &str = "UPDATE VERTEX ON bench 'b1' SET amount = $amount";

/// Every column of a row, the string borrowed from the reply.
#[inline]
fn read(r: &Row<'_>) -> (i64, usize, f64) {
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap())
}

/// A vertex's properties, the string borrowed.
#[inline]
fn vertex(r: &Row<'_>) -> (i64, usize, f64) {
    let v: Vertex = r.get(0).unwrap();
    let p = v.tag("bench").unwrap().unwrap().props;
    (p.get("id").unwrap(), p.get::<&str>("name").unwrap().len(), p.get("amount").unwrap())
}

fn ids() -> Vec<String> {
    (0..1000).map(|i| format!("b{i}")).collect()
}

fn fetch100() -> String {
    let ids: Vec<String> = (0..100).map(|i| format!("'b{i}'")).collect();
    format!("FETCH PROP ON bench {} YIELD vertex AS v", ids.join(", "))
}

fn fixture(c: &mut Conn) {
    c.execute("CREATE TAG IF NOT EXISTS bench(id int, name string, amount double)", &()).unwrap();
    let values: Vec<String> = (0..1000).map(|i| format!("'b{i}':({i}, 'customer', 1.5)")).collect();
    let insert = format!("INSERT VERTEX bench(id, name, amount) VALUES {}", values.join(", "));
    // A new tag reaches the storage service with its next heartbeat.
    let start = std::time::Instant::now();
    while let Err(e) = c.execute(&insert, &()) {
        assert!(start.elapsed().as_secs() < 60, "{e}");
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c);
    let ids = ids();
    let fetch = fetch100();
    if want("NebulaQueryOne") {
        bench("NebulaQueryOne/dbio", |i| {
            let k = i % 1000;
            let rs = c.execute(ONE, &(("id", ids[k as usize].as_str()),)).unwrap();
            assert_eq!(read(&rs.row(0).unwrap()).0, k);
        });
    }
    if want("NebulaRows1000") {
        bench("NebulaRows1000/dbio", |_| {
            let rs = c.execute(ROWS, &()).unwrap();
            let mut n = 0;
            for r in rs.rows() {
                n += read(&r).1;
            }
            assert_eq!(n, 8000);
        });
    }
    if want("NebulaVertices100") {
        bench("NebulaVertices100/dbio", |_| {
            let rs = c.execute(&fetch, &()).unwrap();
            let mut n = 0;
            for r in rs.rows() {
                n += vertex(&r).1;
            }
            assert_eq!(n, 800);
        });
    }
    if want("NebulaWrite") {
        bench("NebulaWrite/dbio", |_| {
            c.execute(SET, &(("amount", 2.5),)).unwrap();
        });
    }
    drop(c);
    kinetio(url, want, &ids, &fetch);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool, ids: &[String], fetch: &str) {
    runtime().block_on(async {
        let mut c = dbio_nebula::kinetio::Conn::connect(url).await.unwrap();
        if want("NebulaQueryOne") {
            bench_async!("NebulaQueryOne/dbio-kinetio", |i| {
                let k = i % 1000;
                let rs = c.execute(ONE, &(("id", ids[k as usize].as_str()),)).await.unwrap();
                assert_eq!(read(&rs.row(0).unwrap()).0, k);
            });
        }
        if want("NebulaRows1000") {
            bench_async!("NebulaRows1000/dbio-kinetio", |_i| {
                let rs = c.execute(ROWS, &()).await.unwrap();
                let mut n = 0;
                for r in rs.rows() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8000);
            });
        }
        if want("NebulaVertices100") {
            bench_async!("NebulaVertices100/dbio-kinetio", |_i| {
                let rs = c.execute(fetch, &()).await.unwrap();
                let mut n = 0;
                for r in rs.rows() {
                    n += vertex(&r).1;
                }
                assert_eq!(n, 800);
            });
        }
        if want("NebulaWrite") {
            bench_async!("NebulaWrite/dbio-kinetio", |_i| {
                c.execute(SET, &(("amount", 2.5),)).await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("NEBULA_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set NEBULA_URL to the server to measure"),
    }
}
