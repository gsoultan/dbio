//! dbio-cassandra on the workloads of caduceus's cassandra package: a table
//! of `(p int, c int, name text, amount double, tags list<text>)`, rows read
//! by key and by partition, single inserts and unlogged batches, on the
//! blocking API and on kinetio's.
//!
//!     CASSANDRA_URL=... cargo run --release -p dbio-cassandra --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_cassandra::{BatchKind, Conn, List, Row};

const ONE: &str = "SELECT c, name, amount, tags FROM bench WHERE p = ? AND c = ?";
const ALL: &str = "SELECT c, name, amount, tags FROM bench WHERE p = ?";
const INS: &str = "INSERT INTO bench (p, c, name, amount, tags) VALUES (?, ?, ?, ?, ?)";

/// Every column of a row, the strings borrowed from the read buffer.
#[inline]
fn read(r: &Row<'_>) -> (i32, usize, f64, usize) {
    let tags: List<&str> = r.get(3).unwrap();
    let mut n = 0;
    for t in tags {
        n += t.unwrap().len();
    }
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap(), n)
}

fn fixture(c: &mut Conn) {
    c.execute("DROP TABLE IF EXISTS bench", &()).unwrap();
    c.execute("CREATE TABLE bench (p int, c int, name text, amount double, tags list<text>, PRIMARY KEY (p, c))", &())
        .unwrap();
    for i in (0..1000).step_by(100) {
        let mut b = c.batch(BatchKind::Unlogged);
        for j in i..i + 100 {
            b.add(INS, &(1, j, "customer", 1.5, ["a", "b"]));
        }
        b.send().unwrap();
    }
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c);
    if want("CassQueryRow") {
        bench("CassQueryRow/dbio", |i| {
            let k = (i % 1000) as i32;
            let mut rows = c.query(ONE, &(1, k)).unwrap();
            assert_eq!(read(&rows.next().unwrap().unwrap()).0, k);
        });
    }
    if want("CassRows1000") {
        bench("CassRows1000/dbio", |_| {
            let mut rows = c.query(ALL, &(1,)).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                assert_eq!(read(&r).3, 2);
                n += 1;
            }
            assert_eq!(n, 1000);
        });
    }
    if want("CassInsert") {
        bench("CassInsert/dbio", |i| {
            c.execute(INS, &(2, (i % 1000) as i32, "customer", 1.5, ["a", "b"])).unwrap();
        });
    }
    if want("CassBatch100") {
        bench("CassBatch100/dbio", |_| {
            let mut b = c.batch(BatchKind::Unlogged);
            for j in 0..100 {
                b.add(INS, &(3, j, "customer", 1.5, ["a", "b"]));
            }
            b.send().unwrap();
        });
    }
    drop(c);
    kinetio(url, want);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    runtime().block_on(async {
        let mut c = dbio_cassandra::kinetio::Conn::connect(url).await.unwrap();
        if want("CassQueryRow") {
            bench_async!("CassQueryRow/dbio-kinetio", |i| {
                let k = (i % 1000) as i32;
                let mut rows = c.query(ONE, &(1, k)).await.unwrap();
                assert_eq!(read(&rows.next().await.unwrap().unwrap()).0, k);
            });
        }
        if want("CassRows1000") {
            bench_async!("CassRows1000/dbio-kinetio", |_i| {
                let mut rows = c.query(ALL, &(1,)).await.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    assert_eq!(read(&r).3, 2);
                    n += 1;
                }
                assert_eq!(n, 1000);
            });
        }
        if want("CassInsert") {
            bench_async!("CassInsert/dbio-kinetio", |i| {
                c.execute(INS, &(2, (i % 1000) as i32, "customer", 1.5, ["a", "b"])).await.unwrap();
            });
        }
        if want("CassBatch100") {
            bench_async!("CassBatch100/dbio-kinetio", |_i| {
                let mut b = c.batch(BatchKind::Unlogged);
                for j in 0..100 {
                    b.add(INS, &(3, j, "customer", 1.5, ["a", "b"])).await;
                }
                b.send().await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("CASSANDRA_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set CASSANDRA_URL to the server to measure"),
    }
}
