//! dbio-mssql on caduceus/benchmarks/mssql_test.go's workloads, on the
//! blocking API and on kinetio's.

use crate::bench;
use dbio_mssql::{Conn, DateTime};

const COLUMNS: &str = "SELECT id, name, created, amount FROM dbio_bench_customers";

/// The fixture of mssql_test.go: n rows of an id, a name, a time and an amount.
pub(crate) fn fixture(c: &mut Conn, n: usize) {
    c.execute("DROP TABLE IF EXISTS dbio_bench_customers", &()).unwrap();
    c.execute(
        "CREATE TABLE dbio_bench_customers (id int PRIMARY KEY, name nvarchar(64) NOT NULL, \
         created datetime2(6) NOT NULL, amount float NOT NULL)",
        &(),
    )
    .unwrap();
    for from in (1..=n).step_by(1000) {
        let values: Vec<String> = (from..(from + 1000).min(n + 1))
            .map(|i| format!("({i},N'customer-{i}','2026-01-02 03:04:05.{i:06}',{i}.5)"))
            .collect();
        c.execute(&format!("INSERT INTO dbio_bench_customers VALUES {}", values.join(",")), &()).unwrap();
    }
}

fn rows(c: &mut Conn, name: &str, n: usize, with_arg: bool) {
    let q = if with_arg { format!("{COLUMNS} WHERE id > @p1") } else { COLUMNS.to_owned() };
    bench(name, |_| {
        let mut rows = if with_arg { c.query(&q, &(0i32,)) } else { c.query(&q, &()) }.unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            let _id: i64 = r.get(0).unwrap();
            let _name: &str = r.get(1).unwrap();
            let _at: DateTime = r.get(2).unwrap();
            let _amount: f64 = r.get(3).unwrap();
            k += 1;
        }
        assert_eq!(k, n);
    });
}

pub(crate) fn run(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();
    fixture(&mut c, 1000);
    if want("MSSQLQueryRow") {
        let q = format!("{COLUMNS} WHERE id = @p1");
        bench("MSSQLQueryRow/dbio", |i| {
            let (id, _, _, _): (i64, String, DateTime, f64) = c.query_one(&q, &(i % 1000 + 1,)).unwrap();
            assert_eq!(id, i % 1000 + 1);
        });
    }
    if want("MSSQLRows1000Batch") {
        rows(&mut c, "MSSQLRows1000Batch/dbio", 1000, false);
    }
    if want("MSSQLRows1000RPC") {
        rows(&mut c, "MSSQLRows1000RPC/dbio", 1000, true);
    }
    if want("MSSQLExec") {
        let q = "UPDATE dbio_bench_customers SET amount = @p1 WHERE id = @p2";
        bench("MSSQLExec/dbio", |i| {
            c.execute(q, &(i as f64, i % 1000 + 1)).unwrap();
        });
    }
    if want("MSSQLTransaction") {
        let read = "SELECT amount FROM dbio_bench_customers WHERE id = @p1";
        let write = "UPDATE dbio_bench_customers SET amount = @p1 WHERE id = @p2";
        bench("MSSQLTransaction/dbio", |i| {
            let id = i % 1000 + 1;
            let mut tx = c.transaction().unwrap();
            let amount: f64 = tx.query_scalar(read, &(id,)).unwrap();
            tx.execute(write, &(amount + 1.0, id)).unwrap();
            tx.commit().unwrap();
        });
    }
    if want("MSSQLRows10") {
        fixture(&mut c, 10);
        rows(&mut c, "MSSQLRows10/dbio", 10, true);
        fixture(&mut c, 1000);
    }
    kinetio(url, want);
    c.execute("DROP TABLE dbio_bench_customers", &()).unwrap();
}

fn kinetio(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut b = Conn::connect(url).unwrap();
    kinetio::block_on(async {
        let mut c = dbio_mssql::kinetio::Conn::connect(url).await.unwrap();
        if want("MSSQLQueryRow") {
            let q = format!("{COLUMNS} WHERE id = @p1");
            bench_async!("MSSQLQueryRow/dbio-kinetio", |i| {
                let (id, _, _, _): (i64, String, DateTime, f64) = c.query_one(&q, &(i % 1000 + 1,)).await.unwrap();
                assert_eq!(id, i % 1000 + 1);
            });
        }
        for (name, with_arg, n) in
            [("MSSQLRows1000Batch", false, 1000), ("MSSQLRows1000RPC", true, 1000), ("MSSQLRows10", true, 10)]
        {
            if !want(name) {
                continue;
            }
            if n == 10 {
                fixture(&mut b, 10);
            }
            let q = if with_arg { format!("{COLUMNS} WHERE id > @p1") } else { COLUMNS.to_owned() };
            bench_async!(&format!("{name}/dbio-kinetio"), |_i| {
                let mut rows = if with_arg { c.query(&q, &(0i32,)).await } else { c.query(&q, &()).await }.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    let _id: i64 = r.get(0).unwrap();
                    let _name: &str = r.get(1).unwrap();
                    let _at: DateTime = r.get(2).unwrap();
                    let _amount: f64 = r.get(3).unwrap();
                    k += 1;
                }
                assert_eq!(k, n);
            });
            if n == 10 {
                fixture(&mut b, 1000);
            }
        }
        if want("MSSQLExec") {
            let q = "UPDATE dbio_bench_customers SET amount = @p1 WHERE id = @p2";
            bench_async!("MSSQLExec/dbio-kinetio", |i| {
                c.execute(q, &(i as f64, i % 1000 + 1)).await.unwrap();
            });
        }
        if want("MSSQLTransaction") {
            let read = "SELECT amount FROM dbio_bench_customers WHERE id = @p1";
            let write = "UPDATE dbio_bench_customers SET amount = @p1 WHERE id = @p2";
            bench_async!("MSSQLTransaction/dbio-kinetio", |i| {
                let id = i % 1000 + 1;
                let mut tx = c.transaction().await.unwrap();
                let amount: f64 = tx.query_scalar(read, &(id,)).await.unwrap();
                tx.execute(write, &(amount + 1.0, id)).await.unwrap();
                tx.commit().await.unwrap();
            });
        }
    });
}
