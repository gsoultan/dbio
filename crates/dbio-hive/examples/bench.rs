//! dbio-hive on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `dbio_bench` table of 1000 `(id, name, amount)` rows,
//! one read by id, all 1000 read, a scalar with no table, and a statement
//! with no rows, on the blocking API and on kinetio's.
//!
//!     HIVE_URL=... cargo run --release -p dbio-hive --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_hive::{Conn, Row};

const ONE: &str = "SELECT id, name, amount FROM dbio_bench WHERE id = ?";
const ROWS: &str = "SELECT id, name, amount FROM dbio_bench";
const SCALAR: &str = "SELECT ? + 1";
const EXEC: &str = "SET hive.exec.parallel=true";

/// Every column, the string borrowed from the reply.
#[inline]
fn read(r: &Row<'_>) -> (i32, usize, f64) {
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap())
}

/// Makes the table, if it is not there with its rows.
fn fixture(c: &mut Conn) {
    let n: Result<i64, _> = c.query_scalar("SELECT count(*) FROM dbio_bench", &());
    if n.ok() == Some(1000) {
        return;
    }
    c.execute("DROP TABLE IF EXISTS dbio_bench", &()).unwrap();
    c.execute("CREATE TABLE dbio_bench (id INT, name STRING, amount DOUBLE)", &()).unwrap();
    c.execute(
        "INSERT INTO dbio_bench SELECT pos, 'customer', pos * 1.5 \
         FROM (SELECT posexplode(split(space(999), ' ')) AS (pos, v)) t",
        &(),
    )
    .unwrap();
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    // The statements last: a burst of them leaves HiveServer2 slow to
    // compile the next query for a while, which would land on whichever
    // workload came next.
    let queries = |n: &str| !n.contains("Exec") && want(n);
    let execs = |n: &str| n.contains("Exec") && want(n);
    blocking(url, &queries);
    kinetio(url, &queries);
    blocking(url, &execs);
    kinetio(url, &execs);
}

fn blocking(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c);
    if want("HiveScalar") {
        bench("HiveScalar/dbio", |i| {
            let v: i64 = c.query_scalar(SCALAR, &(i,)).unwrap();
            assert_eq!(v, i + 1);
        });
    }
    if want("HiveQueryOne") {
        bench("HiveQueryOne/dbio", |i| {
            let k = (i % 1000) as i32;
            let mut rows = c.query(ONE, &(k,)).unwrap();
            assert_eq!(read(&rows.next().unwrap().unwrap()).0, k);
            assert!(rows.next().unwrap().is_none());
        });
    }
    if want("HiveRows1000") {
        bench("HiveRows1000/dbio", |_| {
            let mut rows = c.query(ROWS, &()).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                n += read(&r).1;
            }
            assert_eq!(n, 8000);
        });
    }
    if want("HiveExec") {
        bench("HiveExec/dbio", |_| c.execute(EXEC, &()).unwrap());
    }
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    runtime().block_on(async {
        let mut c = dbio_hive::kinetio::Conn::connect(url).await.unwrap();
        if want("HiveScalar") {
            bench_async!("HiveScalar/dbio-kinetio", |i| {
                let v: i64 = c.query_scalar(SCALAR, &(i,)).await.unwrap();
                assert_eq!(v, i + 1);
            });
        }
        if want("HiveQueryOne") {
            bench_async!("HiveQueryOne/dbio-kinetio", |i| {
                let k = (i % 1000) as i32;
                let mut rows = c.query(ONE, &(k,)).await.unwrap();
                assert_eq!(read(&rows.next().await.unwrap().unwrap()).0, k);
                assert!(rows.next().await.unwrap().is_none());
            });
        }
        if want("HiveRows1000") {
            bench_async!("HiveRows1000/dbio-kinetio", |_i| {
                let mut rows = c.query(ROWS, &()).await.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8000);
            });
        }
        if want("HiveExec") {
            bench_async!("HiveExec/dbio-kinetio", |_i| {
                c.execute(EXEC, &()).await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("HIVE_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set HIVE_URL to the server to measure"),
    }
}
