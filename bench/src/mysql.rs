//! dbio-mysql on caduceus/benchmarks/mysql_test.go's workloads.

use crate::bench;
use dbio_mysql::{Conn, DateTime};

const COLUMNS: &str = "SELECT id, name, created, amount FROM dbio_bench_customers";

/// The fixture of mysql_test.go: n rows of an id, a name, a time and an amount.
pub(crate) fn fixture(c: &mut Conn, n: usize) {
    c.execute("DROP TABLE IF EXISTS dbio_bench_customers", &()).unwrap();
    c.execute(
        "CREATE TABLE dbio_bench_customers (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, \
         created DATETIME(6) NOT NULL, amount DOUBLE NOT NULL)",
        &(),
    )
    .unwrap();
    let values: Vec<String> =
        (1..=n).map(|i| format!("({i},'customer-{i}','2026-01-02 03:04:05.{i:06}',{i}.5)")).collect();
    c.execute(format!("INSERT INTO dbio_bench_customers VALUES {}", values.join(",")).as_str(), &()).unwrap();
}

fn rows(c: &mut Conn, name: &str, n: usize, with_arg: bool) {
    let q = if with_arg { format!("{COLUMNS} WHERE id > ?") } else { COLUMNS.to_owned() };
    bench(name, |_| {
        let mut rows = if with_arg { c.query(q.as_str(), &(0i32,)) } else { c.query(q.as_str(), &()) }.unwrap();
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
    if want("MySQLQueryRow") {
        let q = format!("{COLUMNS} WHERE id = ?");
        bench("MySQLQueryRow/dbio", |i| {
            let (id, _, _, _): (i64, String, DateTime, f64) = c.query_one(q.as_str(), &(i % 1000 + 1,)).unwrap();
            assert_eq!(id, i % 1000 + 1);
        });
    }
    if want("MySQLRows1000Text") {
        rows(&mut c, "MySQLRows1000Text/dbio", 1000, false);
    }
    if want("MySQLRows1000Binary") {
        rows(&mut c, "MySQLRows1000Binary/dbio", 1000, true);
    }
    if want("MySQLExec") {
        let q = "UPDATE dbio_bench_customers SET amount = ? WHERE id = ?";
        bench("MySQLExec/dbio", |i| {
            c.execute(q, &(i as f64, i % 1000 + 1)).unwrap();
        });
    }
    if want("MySQLTransaction") {
        let read = "SELECT amount FROM dbio_bench_customers WHERE id = ?";
        let write = "UPDATE dbio_bench_customers SET amount = ? WHERE id = ?";
        bench("MySQLTransaction/dbio", |i| {
            let id = i % 1000 + 1;
            let mut tx = c.transaction().unwrap();
            let amount: f64 = tx.query_scalar(read, &(id,)).unwrap();
            tx.execute(write, &(amount + 1.0, id)).unwrap();
            tx.commit().unwrap();
        });
    }
    if want("MySQLRows10") {
        fixture(&mut c, 10);
        rows(&mut c, "MySQLRows10/dbio", 10, true);
    }
    c.execute("DROP TABLE dbio_bench_customers", &()).unwrap();
}
