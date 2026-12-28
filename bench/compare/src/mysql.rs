//! MySQL and MariaDB: dbio, mysql, mysql_async, sqlx.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;

const ONE: &str = "SELECT id, name, created, amount FROM cmp WHERE id = ?";
const TEXT: &str = "SELECT id, name, created, amount FROM cmp";
const BINARY: &str = "SELECT id, name, created, amount FROM cmp WHERE id > ?";
const READ: &str = "SELECT amount FROM cmp WHERE id = ?";
const WRITE: &str = "UPDATE cmp SET amount = ? WHERE id = ?";

fn fixture(u: &str) {
    let mut c = dbio_mysql::Conn::connect(u).unwrap();
    c.execute("DROP TABLE IF EXISTS cmp", &()).unwrap();
    c.execute(
        "CREATE TABLE cmp (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, created DATETIME(6) NOT NULL, \
         amount DOUBLE NOT NULL)",
        &(),
    )
    .unwrap();
    let v: Vec<String> =
        (1..=1000).map(|i| format!("({i},'customer-{i}','2026-01-02 03:04:05.{i:06}',{i}.5)")).collect();
    c.execute(format!("INSERT INTO cmp VALUES {}", v.join(",")).as_str(), &()).unwrap();
}

pub fn run(driver: &str) {
    let u = url("MYSQL_URL");
    fixture(&u);
    match driver {
        "dbio" => dbio(&u),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u)),
        "mysql" => mysql(&u),
        "mysql_async" => tokio_block_on(mysql_async(&u)),
        "sqlx" => tokio_block_on(sqlx(&u)),
        _ => panic!("unknown driver {driver}"),
    }
}

macro_rules! dbio_workloads {
    ($c:ident $(, $aw:tt)?) => {
        use dbio_mysql::DateTime;
        bench!("QueryRow", |i| {
            let id = i % 1000 + 1;
            let r: (i64, String, DateTime, f64) = $c.query_one(ONE, &(id,))$(.$aw)?.unwrap();
            assert_eq!(r.0, id);
        });
        bench!("Rows1000Text", |_i| {
            let mut rows = $c.query(TEXT, &())$(.$aw)?.unwrap();
            dbio_workloads!(@rows rows $(, $aw)?);
        });
        bench!("Rows1000Binary", |_i| {
            let mut rows = $c.query(BINARY, &(0i64,))$(.$aw)?.unwrap();
            dbio_workloads!(@rows rows $(, $aw)?);
        });
        bench!("Exec", |i| {
            $c.execute(WRITE, &(i as f64, i % 1000 + 1))$(.$aw)?.unwrap();
        });
        bench!("Transaction", |i| {
            let id = i % 1000 + 1;
            let mut tx = $c.transaction()$(.$aw)?.unwrap();
            let amount: f64 = tx.query_scalar(READ, &(id,))$(.$aw)?.unwrap();
            tx.execute(WRITE, &(amount + 1.0, id))$(.$aw)?.unwrap();
            tx.commit()$(.$aw)?.unwrap();
        });
    };
    (@rows $rows:ident $(, $aw:tt)?) => {
        let mut n = 0;
        while let Some(r) = $rows.next()$(.$aw)?.unwrap() {
            let _id: i64 = r.get(0).unwrap();
            let _name: &str = r.get(1).unwrap();
            let _at: DateTime = r.get(2).unwrap();
            let _amount: f64 = r.get(3).unwrap();
            n += 1;
        }
        assert_eq!(n, 1000);
    };
}

fn dbio(u: &str) {
    let mut c = dbio_mysql::Conn::connect(u).unwrap();
    dbio_workloads!(c);
}

async fn dbio_kinetio(u: &str) {
    let mut c = dbio_mysql::kinetio::Conn::connect(u).await.unwrap();
    dbio_workloads!(c, await);
}

type Row = (i64, String, time::PrimitiveDateTime, f64);

fn mysql(u: &str) {
    use mysql::prelude::Queryable;
    let mut c = mysql::Conn::new(mysql::Opts::from_url(u).unwrap()).unwrap();
    bench!("QueryRow", |i| {
        let id = i % 1000 + 1;
        let r: Row = c.exec_first(ONE, (id,)).unwrap().unwrap();
        assert_eq!(r.0, id);
    });
    bench!("Rows1000Text", |_i| {
        let mut n = 0;
        for r in c.query_iter(TEXT).unwrap() {
            let _: Row = mysql::from_row(r.unwrap());
            n += 1;
        }
        assert_eq!(n, 1000);
    });
    bench!("Rows1000Binary", |_i| {
        let mut n = 0;
        for r in c.exec_iter(BINARY, (0i64,)).unwrap() {
            let _: Row = mysql::from_row(r.unwrap());
            n += 1;
        }
        assert_eq!(n, 1000);
    });
    bench!("Exec", |i| {
        c.exec_drop(WRITE, (i as f64, i % 1000 + 1)).unwrap();
    });
    bench!("Transaction", |i| {
        let id = i % 1000 + 1;
        let mut tx = c.start_transaction(mysql::TxOpts::default()).unwrap();
        let amount: f64 = tx.exec_first(READ, (id,)).unwrap().unwrap();
        tx.exec_drop(WRITE, (amount + 1.0, id)).unwrap();
        tx.commit().unwrap();
    });
}

async fn mysql_async(u: &str) {
    use mysql_async::prelude::Queryable;
    let mut c = mysql_async::Conn::new(mysql_async::Opts::from_url(u).unwrap()).await.unwrap();
    bench!("QueryRow", |i| {
        let id = i % 1000 + 1;
        let r: Row = c.exec_first(ONE, (id,)).await.unwrap().unwrap();
        assert_eq!(r.0, id);
    });
    bench!("Rows1000Text", |_i| {
        let mut n = 0;
        let mut res = c.query_iter(TEXT).await.unwrap();
        while let Some(r) = res.next().await.unwrap() {
            let _: Row = mysql_async::from_row(r);
            n += 1;
        }
        assert_eq!(n, 1000);
    });
    bench!("Rows1000Binary", |_i| {
        let mut n = 0;
        let mut res = c.exec_iter(BINARY, (0i64,)).await.unwrap();
        while let Some(r) = res.next().await.unwrap() {
            let _: Row = mysql_async::from_row(r);
            n += 1;
        }
        assert_eq!(n, 1000);
    });
    bench!("Exec", |i| {
        c.exec_drop(WRITE, (i as f64, i % 1000 + 1)).await.unwrap();
    });
    bench!("Transaction", |i| {
        let id = i % 1000 + 1;
        let mut tx = c.start_transaction(mysql_async::TxOpts::default()).await.unwrap();
        let amount: f64 = tx.exec_first(READ, (id,)).await.unwrap().unwrap();
        tx.exec_drop(WRITE, (amount + 1.0, id)).await.unwrap();
        tx.commit().await.unwrap();
    });
    c.disconnect().await.unwrap();
}

async fn sqlx(u: &str) {
    use futures_util::TryStreamExt;
    use sqlx::{Connection, Row as _};
    let mut c = sqlx::mysql::MySqlConnection::connect(&format!("{u}?ssl-mode=disabled")).await.unwrap();
    bench!("QueryRow", |i| {
        let id = i % 1000 + 1;
        let r: Row = sqlx::query_as(ONE).bind(id).fetch_one(&mut c).await.unwrap();
        assert_eq!(r.0, id);
    });
    macro_rules! rows {
        ($q:expr) => {
            let mut rows = $q;
            let mut n = 0;
            while let Some(r) = rows.try_next().await.unwrap() {
                let _id: i64 = r.get(0);
                let _name: &str = r.get(1);
                let _at: time::PrimitiveDateTime = r.get(2);
                let _amount: f64 = r.get(3);
                n += 1;
            }
            assert_eq!(n, 1000);
        };
    }
    bench!("Rows1000Text", |_i| {
        rows!(sqlx::raw_sql(TEXT).fetch(&mut c));
    });
    bench!("Rows1000Binary", |_i| {
        rows!(sqlx::query(BINARY).bind(0i64).fetch(&mut c));
    });
    bench!("Exec", |i| {
        sqlx::query(WRITE).bind(i as f64).bind(i % 1000 + 1).execute(&mut c).await.unwrap();
    });
    bench!("Transaction", |i| {
        let id = i % 1000 + 1;
        let mut tx = c.begin().await.unwrap();
        let amount: f64 = sqlx::query_scalar(READ).bind(id).fetch_one(&mut *tx).await.unwrap();
        sqlx::query(WRITE).bind(amount + 1.0).bind(id).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    });
}
