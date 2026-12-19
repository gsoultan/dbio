//! dbio-oracle on the workloads of caduceus/oracle's benchmark (the same
//! table, SQL and row counts), on the blocking API and on kinetio's.
//!
//!     ORACLE_URL=... cargo run --release -p dbio-oracle --example bench [filter]

use dbio_bench_harness::{bench, bench_async};

use dbio_oracle::{Conn, Timestamp};

const COLUMNS: &str = "SELECT id, name, created, amount FROM dbio_bench_customers";
const READ: &str = "SELECT amount FROM dbio_bench_customers WHERE id = :1";
const WRITE: &str = "UPDATE dbio_bench_customers SET amount = :1 WHERE id = :2";

/// n rows of an id, a name, a time and an amount.
pub(crate) fn fixture(c: &mut Conn, n: usize) {
    c.execute("DROP TABLE IF EXISTS dbio_bench_customers PURGE", &()).unwrap();
    c.execute(
        "CREATE TABLE dbio_bench_customers (id NUMBER(10) PRIMARY KEY, name VARCHAR2(64) NOT NULL, \
         created TIMESTAMP(6) NOT NULL, amount BINARY_DOUBLE NOT NULL)",
        &(),
    )
    .unwrap();
    c.execute(
        &format!(
            "INSERT INTO dbio_bench_customers SELECT level, 'customer-' || level, \
             TIMESTAMP '2026-01-02 03:04:05' + NUMTODSINTERVAL(level, 'SECOND'), level + 0.5 \
             FROM dual CONNECT BY level <= {n}"
        ),
        &(),
    )
    .unwrap();
}

fn rows(c: &mut Conn, name: &str, n: usize, with_arg: bool) {
    let q = if with_arg { format!("{COLUMNS} WHERE id > :1") } else { COLUMNS.to_owned() };
    bench(name, |_| {
        let mut rows = if with_arg { c.query(&q, &(0i32,)) } else { c.query(&q, &()) }.unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            let _id: i64 = r.get(0).unwrap();
            let _name: &str = r.get(1).unwrap();
            let _at: Timestamp = r.get(2).unwrap();
            let _amount: f64 = r.get(3).unwrap();
            k += 1;
        }
        assert_eq!(k, n);
    });
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c, 1000);
    if want("OracleQueryRow") {
        let q = format!("{COLUMNS} WHERE id = :1");
        bench("OracleQueryRow/dbio", |i| {
            let (id, _, _, _): (i64, String, Timestamp, f64) = c.query_one(&q, &(i % 1000 + 1,)).unwrap();
            assert_eq!(id, i % 1000 + 1);
        });
    }
    if want("OracleRows1000") {
        rows(&mut c, "OracleRows1000/dbio", 1000, false);
        rows(&mut c, "OracleRows1000Arg/dbio", 1000, true);
    }
    if want("OracleExec") {
        bench("OracleExec/dbio", |i| {
            c.execute(WRITE, &(i as f64, i % 1000 + 1)).unwrap();
        });
    }
    if want("OracleTransaction") {
        bench("OracleTransaction/dbio", |i| {
            let id = i % 1000 + 1;
            let mut tx = c.transaction().unwrap();
            let amount: f64 = tx.query_scalar(READ, &(id,)).unwrap();
            tx.execute(WRITE, &(amount + 1.0, id)).unwrap();
            tx.commit().unwrap();
        });
    }
    if want("OracleRows10") {
        fixture(&mut c, 10);
        rows(&mut c, "OracleRows10/dbio", 10, true);
        fixture(&mut c, 1000);
    }
    kinetio(url, want);
    c.execute("DROP TABLE dbio_bench_customers PURGE", &()).unwrap();
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut b = Conn::connect(url).unwrap();
    kinetio::block_on(async {
        let mut c = dbio_oracle::kinetio::Conn::connect(url).await.unwrap();
        if want("OracleQueryRow") {
            let q = format!("{COLUMNS} WHERE id = :1");
            bench_async!("OracleQueryRow/dbio-kinetio", |i| {
                let (id, _, _, _): (i64, String, Timestamp, f64) = c.query_one(&q, &(i % 1000 + 1,)).await.unwrap();
                assert_eq!(id, i % 1000 + 1);
            });
        }
        for (name, with_arg, n) in
            [("OracleRows1000", false, 1000), ("OracleRows1000Arg", true, 1000), ("OracleRows10", true, 10)]
        {
            if !want(name) {
                continue;
            }
            if n == 10 {
                fixture(&mut b, 10);
            }
            let q = if with_arg { format!("{COLUMNS} WHERE id > :1") } else { COLUMNS.to_owned() };
            bench_async!(&format!("{name}/dbio-kinetio"), |_i| {
                let mut rows = if with_arg { c.query(&q, &(0i32,)).await } else { c.query(&q, &()).await }.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    let _id: i64 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: Timestamp = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    k += 1;
                }
                assert_eq!(k, n);
            });
            if n == 10 {
                fixture(&mut b, 1000);
            }
        }
        if want("OracleExec") {
            bench_async!("OracleExec/dbio-kinetio", |i| {
                c.execute(WRITE, &(i as f64, i % 1000 + 1)).await.unwrap();
            });
        }
        if want("OracleTransaction") {
            bench_async!("OracleTransaction/dbio-kinetio", |i| {
                let id = i % 1000 + 1;
                let mut tx = c.transaction().await.unwrap();
                let amount: f64 = tx.query_scalar(READ, &(id,)).await.unwrap();
                tx.execute(WRITE, &(amount + 1.0, id)).await.unwrap();
                tx.commit().await.unwrap();
            });
        }
    });
}

fn main() {
    let want = dbio_bench_harness::filter();
    match std::env::var("ORACLE_URL") {
        Ok(url) => run(&url, &want),
        Err(_) => eprintln!("set ORACLE_URL to the server to measure"),
    }
}
