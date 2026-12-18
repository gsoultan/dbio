//! The same workloads on the kinetio API: one connection, one task on one
//! core, every await completing on io_uring readiness.

use crate::PG_ROWS_SQL;
use dbio_mysql::DateTime;
use dbio_postgres::types::Timestamp;
use std::time::Duration;

/// A one-core runtime. KINETIO_SPIN_US sets how long an idle core polls
/// before it sleeps (kinetio's default is 50 µs: lower latency, more CPU);
/// 0 sleeps at once.
pub(crate) fn runtime() -> kinetio::Runtime {
    let mut b = kinetio::Builder::new();
    if let Some(us) = std::env::var("KINETIO_SPIN_US").ok().and_then(|v| v.parse().ok()) {
        b = b.spin(Duration::from_micros(us));
    }
    b.build().expect("kinetio runtime")
}

pub(crate) fn postgres(url: &str, want: &dyn Fn(&str) -> bool) {
    runtime().block_on(async {
        let mut c = dbio_postgres::kinetio::Conn::connect(url).await.unwrap();
        if want("QueryRow") {
            bench_async!("QueryRow/dbio-kinetio", |i| {
                let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).await.unwrap();
                assert_eq!(v, i + 1);
            });
        }
        if want("Rows100") {
            bench_async!("Rows100/dbio-kinetio", |_i| {
                let mut rows = c.query(PG_ROWS_SQL, &(100i32,)).await.unwrap();
                let mut n = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    let _id: i32 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: Timestamp = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    n += 1;
                }
                assert_eq!(n, 100);
            });
        }
        let table = format!("dbio_kbench_{}", std::process::id());
        c.batch_execute(&format!("CREATE UNLOGGED TABLE {table} (id int8, note text)")).await.unwrap();
        let insert = format!("INSERT INTO {table} VALUES ($1, $2)");
        if want("Transaction") {
            bench_async!("Transaction/dbio-kinetio", |i| {
                let mut tx = c.transaction().await.unwrap();
                tx.execute(insert.as_str(), &(i, "note")).await.unwrap();
                tx.commit().await.unwrap();
            });
        }
        if want("Batch10") {
            bench_async!("Batch10/dbio-kinetio", |_i| {
                let mut b = c.batch();
                for i in 0..10i64 {
                    b.add("SELECT $1::int8 * 2", &(i,)).await;
                }
                let mut r = b.send().await.unwrap();
                for _ in 0..10 {
                    let _v: i64 = r.query_scalar().await.unwrap();
                }
                r.finish().await.unwrap();
            });
        }
        if want("Pipeline100") {
            bench_async!("Pipeline100/dbio-kinetio-batch", |_i| {
                let mut b = c.batch();
                for i in 0..100i64 {
                    b.add("SELECT $1::int8 + 1", &(i,)).await;
                }
                let mut r = b.send().await.unwrap();
                for _ in 0..100 {
                    let _v: i64 = r.query_scalar().await.unwrap();
                }
                r.finish().await.unwrap();
            });
            bench_async!("Pipeline100/dbio-kinetio-pipeline", |_i| {
                let mut b = c.pipeline();
                for i in 0..100i64 {
                    b.add("SELECT $1::int8 + 1", &(i,)).await;
                }
                let mut r = b.send().await.unwrap();
                for _ in 0..100 {
                    let _v: i64 = r.query_scalar().await.unwrap();
                }
                r.finish().await.unwrap();
            });
        }
        c.batch_execute(&format!("DROP TABLE {table}")).await.unwrap();
    });
}

pub(crate) fn mysql(url: &str, want: &dyn Fn(&str) -> bool) {
    const COLUMNS: &str = "SELECT id, name, created, amount FROM dbio_bench_customers";
    // The fixture of mysql_test.go, made with the blocking API.
    let mut b = dbio_mysql::Conn::connect(url).unwrap();
    crate::mysql::fixture(&mut b, 1000);
    runtime().block_on(async {
        let mut c = dbio_mysql::kinetio::Conn::connect(url).await.unwrap();
        if want("MySQLQueryRow") {
            let q = format!("{COLUMNS} WHERE id = ?");
            bench_async!("MySQLQueryRow/dbio-kinetio", |i| {
                let (id, _, _, _): (i64, String, DateTime, f64) =
                    c.query_one(q.as_str(), &(i % 1000 + 1,)).await.unwrap();
                assert_eq!(id, i % 1000 + 1);
            });
        }
        for (name, with_arg) in [("MySQLRows1000Text", false), ("MySQLRows1000Binary", true)] {
            if !want(name) {
                continue;
            }
            let q = if with_arg { format!("{COLUMNS} WHERE id > ?") } else { COLUMNS.to_owned() };
            bench_async!(&format!("{name}/dbio-kinetio"), |_i| {
                let mut rows =
                    if with_arg { c.query(q.as_str(), &(0i32,)).await } else { c.query(q.as_str(), &()).await }
                        .unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    let _id: i64 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: DateTime = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    k += 1;
                }
                assert_eq!(k, 1000);
            });
        }
        if want("MySQLExec") {
            let q = "UPDATE dbio_bench_customers SET amount = ? WHERE id = ?";
            bench_async!("MySQLExec/dbio-kinetio", |i| {
                c.execute(q, &(i as f64, i % 1000 + 1)).await.unwrap();
            });
        }
        if want("MySQLTransaction") {
            let read = "SELECT amount FROM dbio_bench_customers WHERE id = ?";
            let write = "UPDATE dbio_bench_customers SET amount = ? WHERE id = ?";
            bench_async!("MySQLTransaction/dbio-kinetio", |i| {
                let id = i % 1000 + 1;
                let mut tx = c.transaction().await.unwrap();
                let amount: f64 = tx.query_scalar(read, &(id,)).await.unwrap();
                tx.execute(write, &(amount + 1.0, id)).await.unwrap();
                tx.commit().await.unwrap();
            });
        }
        if want("MySQLRows10") {
            crate::mysql::fixture(&mut b, 10);
            let q = format!("{COLUMNS} WHERE id > ?");
            bench_async!("MySQLRows10/dbio-kinetio", |_i| {
                let mut rows = c.query(q.as_str(), &(0i32,)).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    let _id: i64 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: DateTime = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    k += 1;
                }
                assert_eq!(k, 10);
            });
        }
    });
    b.execute("DROP TABLE dbio_bench_customers", &()).unwrap();
}
