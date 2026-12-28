//! PostgreSQL: dbio, postgres, tokio-postgres, sqlx.
//!
//! postgres (blocking) and sqlx have no way to send several statements in
//! one round trip, so their Batch10 and Insert1000 run one at a time.

use crate::harness::{kinetio_block_on, tokio_block_on};
use crate::url;
use futures_util::future::try_join_all;
use std::time::SystemTime;

const ONE: &str = "SELECT $1::int8 + 1";
const DOUBLE: &str = "SELECT $1::int8 * 2";
const ROWS: &str = "SELECT g, 'customer-' || g, now(), g * 1.5::float8 FROM generate_series(1, $1::int4) AS g";
/// Unlogged and emptied at the start, so a run measures the driver.
const TABLE: &str = "DROP TABLE IF EXISTS cmp; CREATE UNLOGGED TABLE cmp (id int8, note text)";
const INSERT: &str = "INSERT INTO cmp VALUES ($1, $2)";
const COPY: &str = "COPY cmp (id, note) FROM STDIN (FORMAT binary)";
const CONNS: usize = 16;
const EACH: i64 = 20;
const TOGETHER: u32 = CONNS as u32 * EACH as u32;

fn notes() -> Vec<(i64, String)> {
    (0..1000).map(|i| (i, format!("row {i}"))).collect()
}

pub fn run(driver: &str) {
    let u = url("DATABASE_URL");
    match driver {
        "dbio" => dbio(&u),
        "dbio-kinetio" => kinetio_block_on(dbio_kinetio(&u)),
        "postgres" => postgres(&u),
        "tokio-postgres" => tokio_block_on(tokio_postgres(&u)),
        "sqlx" => tokio_block_on(sqlx(&u)),
        _ => panic!("unknown driver {driver}"),
    }
}

/// The dbio workloads, once for each of its APIs: `$aw` is `.await` or nothing.
macro_rules! dbio_workloads {
    ($c:ident $(, $aw:tt)?) => {
        $c.batch_execute(TABLE)$(.$aw)?.unwrap();
        bench!("QueryRow", |i| {
            let v: i64 = $c.query_scalar(ONE, &(i,))$(.$aw)?.unwrap();
            assert_eq!(v, i + 1);
        });
        bench!("Rows100", |_i| {
            let mut rows = $c.query(ROWS, &(100i32,))$(.$aw)?.unwrap();
            let mut n = 0;
            while let Some(r) = rows.next()$(.$aw)?.unwrap() {
                let _id: i32 = r.get(0).unwrap();
                let _name: &str = r.get(1).unwrap();
                let _at: SystemTime = r.get(2).unwrap();
                let _amount: f64 = r.get(3).unwrap();
                n += 1;
            }
            assert_eq!(n, 100);
        });
        bench!("Transaction", |i| {
            let mut tx = $c.transaction()$(.$aw)?.unwrap();
            tx.execute(INSERT, &(i, "note"))$(.$aw)?.unwrap();
            tx.commit()$(.$aw)?.unwrap();
        });
        bench!("Batch10", |_i| {
            let mut b = $c.batch();
            for i in 0..10i64 {
                let _ = b.add(DOUBLE, &(i,))$(.$aw)?;
            }
            let mut r = b.send()$(.$aw)?.unwrap();
            for i in 0..10 {
                let v: i64 = r.query_scalar()$(.$aw)?.unwrap();
                assert_eq!(v, i * 2);
            }
            r.finish()$(.$aw)?.unwrap();
        });
        let rows = notes();
        bench!("Copy1000", |_i| {
            let it = rows.iter().map(|(i, s)| (*i, s.as_str()));
            assert_eq!($c.copy_in_rows(&["cmp"], &["id", "note"], it)$(.$aw)?.unwrap(), 1000);
        });
        bench!("Insert1000InTransaction", |_i| {
            let mut tx = $c.transaction()$(.$aw)?.unwrap();
            let mut b = tx.batch();
            for (i, s) in &rows {
                let _ = b.add(INSERT, &(*i, s.as_str()))$(.$aw)?;
            }
            b.send()$(.$aw)?.unwrap().finish()$(.$aw)?.unwrap();
            tx.commit()$(.$aw)?.unwrap();
        });
    };
}

fn dbio(u: &str) {
    let mut c = dbio_postgres::Conn::connect(u).unwrap();
    dbio_workloads!(c);
}

async fn dbio_kinetio(u: &str) {
    use dbio_postgres::kinetio::Conn;
    let mut c = Conn::connect(u).await.unwrap();
    dbio_workloads!(c, await);
    let mut conns = Vec::new();
    for _ in 0..CONNS {
        conns.push(Conn::connect(u).await.unwrap());
    }
    bench!("Concurrent16", per = TOGETHER, |_i| {
        let tasks: Vec<_> = conns
            .drain(..)
            .map(|mut c| {
                kinetio::spawn(async move {
                    for i in 0..EACH {
                        let v: i64 = c.query_scalar(ONE, &(i,)).await.unwrap();
                        assert_eq!(v, i + 1);
                    }
                    c
                })
            })
            .collect();
        for t in tasks {
            conns.push(t.await.unwrap());
        }
    });
}

fn postgres(u: &str) {
    use postgres::binary_copy::BinaryCopyInWriter;
    use postgres::types::Type;
    let mut c = postgres::Client::connect(u, postgres::NoTls).unwrap();
    c.batch_execute(TABLE).unwrap();
    let (one, double, many, insert) =
        (c.prepare(ONE).unwrap(), c.prepare(DOUBLE).unwrap(), c.prepare(ROWS).unwrap(), c.prepare(INSERT).unwrap());
    bench!("QueryRow", |i| {
        let v: i64 = c.query_one(&one, &[&i]).unwrap().get(0);
        assert_eq!(v, i + 1);
    });
    bench!("Rows100", |_i| {
        let rows = c.query(&many, &[&100i32]).unwrap();
        for r in &rows {
            let _id: i32 = r.get(0);
            let _name: &str = r.get(1);
            let _at: SystemTime = r.get(2);
            let _amount: f64 = r.get(3);
        }
        assert_eq!(rows.len(), 100);
    });
    bench!("Transaction", |i| {
        let mut tx = c.transaction().unwrap();
        tx.execute(&insert, &[&i, &"note"]).unwrap();
        tx.commit().unwrap();
    });
    bench!("Batch10", |_i| {
        for i in 0..10i64 {
            let v: i64 = c.query_one(&double, &[&i]).unwrap().get(0);
            assert_eq!(v, i * 2);
        }
    });
    let rows = notes();
    bench!("Copy1000", |_i| {
        let mut w = BinaryCopyInWriter::new(c.copy_in(COPY).unwrap(), &[Type::INT8, Type::TEXT]);
        for (i, s) in &rows {
            w.write(&[i, s]).unwrap();
        }
        assert_eq!(w.finish().unwrap(), 1000);
    });
    bench!("Insert1000InTransaction", |_i| {
        let mut tx = c.transaction().unwrap();
        for (i, s) in &rows {
            tx.execute(&insert, &[i, s]).unwrap();
        }
        tx.commit().unwrap();
    });
}

async fn tokio_connect(u: &str) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(u, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(async move { conn.await.unwrap() });
    c
}

async fn tokio_postgres(u: &str) {
    use tokio_postgres::binary_copy::BinaryCopyInWriter;
    use tokio_postgres::types::Type;
    let mut c = tokio_connect(u).await;
    c.batch_execute(TABLE).await.unwrap();
    let (one, double, many, insert) = (
        c.prepare(ONE).await.unwrap(),
        c.prepare(DOUBLE).await.unwrap(),
        c.prepare(ROWS).await.unwrap(),
        c.prepare(INSERT).await.unwrap(),
    );
    bench!("QueryRow", |i| {
        let v: i64 = c.query_one(&one, &[&i]).await.unwrap().get(0);
        assert_eq!(v, i + 1);
    });
    bench!("Rows100", |_i| {
        let rows = c.query(&many, &[&100i32]).await.unwrap();
        for r in &rows {
            let _id: i32 = r.get(0);
            let _name: &str = r.get(1);
            let _at: SystemTime = r.get(2);
            let _amount: f64 = r.get(3);
        }
        assert_eq!(rows.len(), 100);
    });
    bench!("Transaction", |i| {
        let tx = c.transaction().await.unwrap();
        tx.execute(&insert, &[&i, &"note"]).await.unwrap();
        tx.commit().await.unwrap();
    });
    // Futures polled together are pipelined on the one connection.
    bench!("Batch10", |_i| {
        let (c, double) = (&c, &double);
        let got = try_join_all((0..10i64).map(|i| async move { c.query_one(double, &[&i]).await })).await.unwrap();
        for (i, r) in got.iter().enumerate() {
            assert_eq!(r.get::<_, i64>(0), i as i64 * 2);
        }
    });
    let rows = notes();
    bench!("Copy1000", |_i| {
        let w = BinaryCopyInWriter::new(c.copy_in(COPY).await.unwrap(), &[Type::INT8, Type::TEXT]);
        let mut w = std::pin::pin!(w);
        for (i, s) in &rows {
            w.as_mut().write(&[i, s]).await.unwrap();
        }
        assert_eq!(w.finish().await.unwrap(), 1000);
    });
    bench!("Insert1000InTransaction", |_i| {
        let tx = c.transaction().await.unwrap();
        {
            let (tx, insert) = (&tx, &insert);
            try_join_all(rows.iter().map(|(i, s)| async move { tx.execute(insert, &[i, s]).await })).await.unwrap();
        }
        tx.commit().await.unwrap();
    });
    let mut conns = Vec::new();
    for _ in 0..CONNS {
        let c = tokio_connect(u).await;
        let one = c.prepare(ONE).await.unwrap();
        conns.push((c, one));
    }
    bench!("Concurrent16", per = TOGETHER, |_i| {
        let tasks: Vec<_> = conns
            .drain(..)
            .map(|(c, one)| {
                tokio::spawn(async move {
                    for i in 0..EACH {
                        let v: i64 = c.query_one(&one, &[&i]).await.unwrap().get(0);
                        assert_eq!(v, i + 1);
                    }
                    (c, one)
                })
            })
            .collect();
        for t in tasks {
            conns.push(t.await.unwrap());
        }
    });
}

async fn sqlx(u: &str) {
    use futures_util::TryStreamExt;
    use sqlx::postgres::PgConnection;
    use sqlx::{Connection, Executor, Row};
    let mut c = PgConnection::connect(u).await.unwrap();
    c.execute(TABLE).await.unwrap();
    bench!("QueryRow", |i| {
        let v: i64 = sqlx::query_scalar(ONE).bind(i).fetch_one(&mut c).await.unwrap();
        assert_eq!(v, i + 1);
    });
    bench!("Rows100", |_i| {
        let mut rows = sqlx::query(ROWS).bind(100i32).fetch(&mut c);
        let mut n = 0;
        while let Some(r) = rows.try_next().await.unwrap() {
            let _id: i32 = r.get(0);
            let _name: &str = r.get(1);
            let _at: time::OffsetDateTime = r.get(2);
            let _amount: f64 = r.get(3);
            n += 1;
        }
        assert_eq!(n, 100);
    });
    bench!("Transaction", |i| {
        let mut tx = c.begin().await.unwrap();
        sqlx::query(INSERT).bind(i).bind("note").execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    });
    bench!("Batch10", |_i| {
        for i in 0..10i64 {
            let v: i64 = sqlx::query_scalar(DOUBLE).bind(i).fetch_one(&mut c).await.unwrap();
            assert_eq!(v, i * 2);
        }
    });
    let rows = notes();
    // sqlx sends COPY data the caller has encoded: text format here.
    let mut text = String::new();
    bench!("Copy1000", |_i| {
        use std::fmt::Write;
        text.clear();
        for (i, s) in &rows {
            writeln!(text, "{i}\t{s}").unwrap();
        }
        let mut w = c.copy_in_raw("COPY cmp (id, note) FROM STDIN").await.unwrap();
        w.send(text.as_bytes()).await.unwrap();
        assert_eq!(w.finish().await.unwrap(), 1000);
    });
    bench!("Insert1000InTransaction", |_i| {
        let mut tx = c.begin().await.unwrap();
        for (i, s) in &rows {
            sqlx::query(INSERT).bind(i).bind(s.as_str()).execute(&mut *tx).await.unwrap();
        }
        tx.commit().await.unwrap();
    });
    let mut conns = Vec::new();
    for _ in 0..CONNS {
        conns.push(PgConnection::connect(u).await.unwrap());
    }
    bench!("Concurrent16", per = TOGETHER, |_i| {
        let tasks: Vec<_> = conns
            .drain(..)
            .map(|mut c| {
                tokio::spawn(async move {
                    for i in 0..EACH {
                        let v: i64 = sqlx::query_scalar(ONE).bind(i).fetch_one(&mut c).await.unwrap();
                        assert_eq!(v, i + 1);
                    }
                    c
                })
            })
            .collect();
        for t in tasks {
            conns.push(t.await.unwrap());
        }
    });
}
