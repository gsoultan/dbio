//! The dbio drivers on the workloads of caduceus/benchmarks (driver_test.go
//! for PostgreSQL, mysql_test.go for MySQL, mssql_test.go for SQL Server): one connection, one caller, the
//! same SQL. Reports wall ns/op, client CPU ns/op (user + system, from
//! /proc/self/task/*/schedstat) and heap allocations per op, as caduceus's benchmarks do.
//!
//!     DATABASE_URL=postgres://user:pass@127.0.0.1:5432/db cargo run --release -p dbio-bench [filter]
//!     MYSQL_URL=mysql://user:pass@127.0.0.1:3306/db cargo run --release -p dbio-bench [filter]
//!     MSSQL_URL=sqlserver://sa:pass@127.0.0.1:1433?database=db&TrustServerCertificate=true cargo run --release -p dbio-bench [filter]
//!
//! Each driver runs when its variable is set, on its blocking API and then on
//! its kinetio API (one core; KINETIO_SPIN_US sets kinetio's idle spin).
use dbio_postgres::Conn;
use dbio_postgres::types::Timestamp;

#[macro_use]
extern crate dbio_bench_harness;
pub(crate) use dbio_bench_harness::bench;

const ROWS_SQL: &str = "SELECT g, 'customer-' || g, now(), g * 1.5 FROM generate_series(1, $1::int4) AS g";

mod kinetio_bench;
mod mssql;
mod mysql;

fn main() {
    let only = std::env::args().nth(1).unwrap_or_default();
    let want = |n: &str| only.is_empty() || n.contains(only.as_str());
    if let Ok(url) = std::env::var("DATABASE_URL") {
        postgres(&url, &want);
        kinetio_bench::postgres(&url, &want);
    }
    if let Ok(url) = std::env::var("MYSQL_URL") {
        mysql::run(&url, &want);
        kinetio_bench::mysql(&url, &want);
    }
    if let Ok(url) = std::env::var("MSSQL_URL") {
        mssql::run(&url, &want);
    }
}

pub(crate) const PG_ROWS_SQL: &str = ROWS_SQL;

fn postgres(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();

    if want("QueryRow") {
        bench("QueryRow/dbio", |i| {
            let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).unwrap();
            assert_eq!(v, i + 1);
        });
    }
    if want("Rows100") {
        bench("Rows100/dbio", |_| {
            let mut rows = c.query(ROWS_SQL, &(100i32,)).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                let _id: i32 = r.get(0).unwrap();
                let _name: &str = r.get(1).unwrap();
                let _at: Timestamp = r.get(2).unwrap();
                let _amount: f64 = r.get(3).unwrap();
                n += 1;
            }
            assert_eq!(n, 100);
        });
        bench("Rows100Owned/dbio", |_| {
            let mut rows = c.query(ROWS_SQL, &(100i32,)).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                let _id: i32 = r.get(0).unwrap();
                let _name: String = r.get(1).unwrap();
                let _at: std::time::SystemTime = r.get(2).unwrap();
                let _amount: f64 = r.get(3).unwrap();
                n += 1;
            }
            assert_eq!(n, 100);
        });
    }

    let table = format!("dbio_bench_{}", std::process::id());
    c.batch_execute(&format!("CREATE UNLOGGED TABLE {table} (id int8, note text)")).unwrap();
    let insert = format!("INSERT INTO {table} VALUES ($1, $2)");

    if want("Transaction") {
        bench("Transaction/dbio", |i| {
            let mut tx = c.transaction().unwrap();
            tx.execute(insert.as_str(), &(i, "note")).unwrap();
            tx.commit().unwrap();
        });
        bench("TransactionBatch10/dbio", |_| {
            let mut tx = c.transaction().unwrap();
            let mut b = tx.batch();
            for i in 0..10i64 {
                b.add(insert.as_str(), &(i, "note"));
            }
            b.send().unwrap().finish().unwrap();
            tx.commit().unwrap();
        });
    }
    if want("Batch10") {
        bench("Batch10/dbio", |_| {
            let mut b = c.batch();
            for i in 0..10i64 {
                b.add("SELECT $1::int8 * 2", &(i,));
            }
            let mut r = b.send().unwrap();
            for _ in 0..10 {
                let _v: i64 = r.query_scalar().unwrap();
            }
            r.finish().unwrap();
        });
    }
    // A hundred queries per round trip: the throughput a pipeline buys.
    if want("Pipeline100") {
        bench("Pipeline100/dbio-batch", |_| {
            let mut b = c.batch();
            for i in 0..100i64 {
                b.add("SELECT $1::int8 + 1", &(i,));
            }
            let mut r = b.send().unwrap();
            for _ in 0..100 {
                let _v: i64 = r.query_scalar().unwrap();
            }
            r.finish().unwrap();
        });
        bench("Pipeline100/dbio-pipeline", |_| {
            let mut b = c.pipeline();
            for i in 0..100i64 {
                b.add("SELECT $1::int8 + 1", &(i,));
            }
            let mut r = b.send().unwrap();
            for _ in 0..100 {
                let _v: i64 = r.query_scalar().unwrap();
            }
            r.finish().unwrap();
        });
        bench("Pipeline100/dbio-serial", |_| {
            for i in 0..100i64 {
                let _v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).unwrap();
            }
        });
    }
    let rows: Vec<(i64, String)> = (0..1000).map(|i| (i, format!("row {i}"))).collect();
    if want("Copy1000") {
        bench("Copy1000/dbio", |_| {
            let n = c.copy_in_rows(&[&table], &["id", "note"], rows.iter().map(|(i, s)| (*i, s.as_str()))).unwrap();
            assert_eq!(n, 1000);
        });
    }
    if want("Insert1000InTransaction") {
        bench("Insert1000InTransaction/dbio", |_| {
            let mut tx = c.transaction().unwrap();
            let mut b = tx.batch();
            for (i, s) in &rows {
                b.add(insert.as_str(), &(*i, s.as_str()));
            }
            b.send().unwrap().finish().unwrap();
            tx.commit().unwrap();
        });
    }
    c.batch_execute(&format!("DROP TABLE {table}")).unwrap();
}
