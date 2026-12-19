//! dbio-druid on the workloads of the temporary caduceus benchmark in
//! BENCHMARKS.md: a `dbio_bench` datasource of 1000 `(id, name, amount)`
//! rows, one read by id, all 1000 read, a scalar with no table, and a
//! statement whose one row is read past, on the blocking API and on
//! kinetio's.
//!
//!     DRUID_URL=... cargo run --release -p dbio-druid --example bench [filter]

use dbio_bench_harness::{bench, bench_async, runtime};

use dbio_druid::{Conn, Row};
use std::time::Duration;

const ONE: &str = "SELECT id, name, amount FROM dbio_bench WHERE id = ?";
const ROWS: &str = "SELECT id, name, amount FROM dbio_bench";
const SCALAR: &str = "SELECT ? + 1";
const EXEC: &str = "SELECT 1";

/// Every column, the string borrowed from the line.
#[inline]
fn read(r: &Row<'_>) -> (i32, usize, f64) {
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap())
}

/// Loads the datasource, if it is not there with its rows.
fn fixture(c: &mut Conn) {
    let n: Result<i64, _> = c.query_scalar("SELECT COUNT(*) FROM dbio_bench", &());
    if n.ok() == Some(1000) {
        return;
    }
    let ids = (0..1000).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    let sql = format!(
        "REPLACE INTO dbio_bench OVERWRITE ALL SELECT TIMESTAMP '2026-01-01 00:00:00' AS __time, x AS id, \
         'customer' AS name, x * 1.5 AS amount FROM UNNEST(ARRAY[{ids}]) AS t(x) PARTITIONED BY ALL"
    );
    let task = c.submit_sql_task(&sql, &()).unwrap();
    c.wait_task(&task, Duration::from_secs(300)).unwrap();
    for _ in 0..300 {
        if c.query_scalar::<i64, _>("SELECT COUNT(*) FROM dbio_bench", &()).ok() == Some(1000) {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("dbio_bench never loaded");
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c);
    if want("DruidScalar") {
        bench("DruidScalar/dbio", |i| {
            let v: i64 = c.query_scalar(SCALAR, &(i,)).unwrap();
            assert_eq!(v, i + 1);
        });
    }
    if want("DruidQueryOne") {
        bench("DruidQueryOne/dbio", |i| {
            let k = (i % 1000) as i32;
            let mut rows = c.query(ONE, &(k,)).unwrap();
            assert_eq!(read(&rows.next().unwrap().unwrap()).0, k);
            assert!(rows.next().unwrap().is_none());
        });
    }
    if want("DruidRows1000") {
        bench("DruidRows1000/dbio", |_| {
            let mut rows = c.query(ROWS, &()).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                n += read(&r).1;
            }
            assert_eq!(n, 8000);
        });
    }
    if want("DruidExec") {
        bench("DruidExec/dbio", |_| {
            c.execute(EXEC, &()).unwrap();
        });
    }
    drop(c);
    kinetio(url, want);
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    runtime().block_on(async {
        let mut c = dbio_druid::kinetio::Conn::connect(url).await.unwrap();
        if want("DruidScalar") {
            bench_async!("DruidScalar/dbio-kinetio", |i| {
                let v: i64 = c.query_scalar(SCALAR, &(i,)).await.unwrap();
                assert_eq!(v, i + 1);
            });
        }
        if want("DruidQueryOne") {
            bench_async!("DruidQueryOne/dbio-kinetio", |i| {
                let k = (i % 1000) as i32;
                let mut rows = c.query(ONE, &(k,)).await.unwrap();
                assert_eq!(read(&rows.next().await.unwrap().unwrap()).0, k);
                assert!(rows.next().await.unwrap().is_none());
            });
        }
        if want("DruidRows1000") {
            bench_async!("DruidRows1000/dbio-kinetio", |_i| {
                let mut rows = c.query(ROWS, &()).await.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    n += read(&r).1;
                }
                assert_eq!(n, 8000);
            });
        }
        if want("DruidExec") {
            bench_async!("DruidExec/dbio-kinetio", |_i| {
                c.execute(EXEC, &()).await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("DRUID_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set DRUID_URL to the server to measure"),
    }
}
