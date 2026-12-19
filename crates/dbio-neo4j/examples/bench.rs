//! dbio-neo4j on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: 1000 `:Bench` nodes of `{id, name, amount, tags}` with an
//! index on `id`, read by key and all at once, updated one by one and two
//! in a transaction, on the blocking API and on kinetio's.
//!
//!     NEO4J_URL=... cargo run --release -p dbio-neo4j --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_neo4j::{Conn, List, Row};

const ONE: &str = "MATCH (n:Bench {id: $id}) RETURN n.id, n.name, n.amount, n.tags";
const ALL: &str = "MATCH (n:Bench) RETURN n.id, n.name, n.amount, n.tags";
const SET: &str = "MATCH (n:Bench {id: $id}) SET n.amount = $amount";

/// Every column of a record, the strings borrowed from the read buffer.
#[inline]
fn read(r: &Row<'_>) -> (i64, usize, f64, usize) {
    let tags: List = r.get(3).unwrap();
    let mut n = 0;
    for t in tags.iter_as::<&str>() {
        n += t.unwrap().len();
    }
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap(), n)
}

fn fixture(c: &mut Conn) {
    c.execute("MATCH (n:Bench) DELETE n", &()).unwrap();
    c.execute(
        "UNWIND range(0, 999) AS i CREATE (:Bench {id: i, name: 'customer', amount: 1.5, tags: ['a', 'b']})",
        &(),
    )
    .unwrap();
    c.execute("CREATE INDEX bench_id IF NOT EXISTS FOR (n:Bench) ON (n.id)", &()).unwrap();
    c.execute("CALL db.awaitIndexes()", &()).unwrap();
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c);
    if want("Neo4jQueryOne") {
        bench("Neo4jQueryOne/dbio", |i| {
            let k = i % 1000;
            let mut rows = c.query(ONE, &(("id", k),)).unwrap();
            assert_eq!(read(&rows.next().unwrap().unwrap()).0, k);
        });
    }
    if want("Neo4jRows1000") {
        bench("Neo4jRows1000/dbio", |_| {
            let mut rows = c.query(ALL, &()).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                assert_eq!(read(&r).3, 2);
                n += 1;
            }
            assert_eq!(n, 1000);
        });
    }
    if want("Neo4jWrite") {
        bench("Neo4jWrite/dbio", |i| {
            c.execute(SET, &(("id", i % 1000), ("amount", 2.5))).unwrap();
        });
    }
    if want("Neo4jTx") {
        bench("Neo4jTx/dbio", |i| {
            let mut tx = c.begin().unwrap();
            tx.execute(SET, &(("id", i % 1000), ("amount", 3.5))).unwrap();
            tx.execute(SET, &(("id", (i + 500) % 1000), ("amount", 3.5))).unwrap();
            tx.commit().unwrap();
        });
    }
    drop(c);
    kinetio(url, want);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    runtime().block_on(async {
        let mut c = dbio_neo4j::kinetio::Conn::connect(url).await.unwrap();
        if want("Neo4jQueryOne") {
            bench_async!("Neo4jQueryOne/dbio-kinetio", |i| {
                let k = i % 1000;
                let mut rows = c.query(ONE, &(("id", k),)).await.unwrap();
                assert_eq!(read(&rows.next().await.unwrap().unwrap()).0, k);
            });
        }
        if want("Neo4jRows1000") {
            bench_async!("Neo4jRows1000/dbio-kinetio", |_i| {
                let mut rows = c.query(ALL, &()).await.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    assert_eq!(read(&r).3, 2);
                    n += 1;
                }
                assert_eq!(n, 1000);
            });
        }
        if want("Neo4jWrite") {
            bench_async!("Neo4jWrite/dbio-kinetio", |i| {
                c.execute(SET, &(("id", i % 1000), ("amount", 2.5))).await.unwrap();
            });
        }
        if want("Neo4jTx") {
            bench_async!("Neo4jTx/dbio-kinetio", |i| {
                let mut tx = c.begin().await.unwrap();
                tx.execute(SET, &(("id", i % 1000), ("amount", 3.5))).await.unwrap();
                tx.execute(SET, &(("id", (i + 500) % 1000), ("amount", 3.5))).await.unwrap();
                tx.commit().await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("NEO4J_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set NEO4J_URL to the server to measure"),
    }
}
