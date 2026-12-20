//! The kinetio API against a running server. Skipped unless MYSQL_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_mysql::kinetio::{Conn, pool};
use dbio_mysql::{Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("MYSQL_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("MYSQL_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

async fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_k_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(format!("DROP TABLE IF EXISTS {name}").as_str(), &()).await.unwrap();
    c.execute(format!("CREATE TABLE {name} ({ddl}) ENGINE=InnoDB").as_str(), &()).await.unwrap();
    name
}

/// More rows than a socket buffer holds, within MySQL's recursion limit of
/// 1000: the sequence crossed with itself.
const BIG: &str = "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000) \
                   SELECT a.n, CONCAT('n', a.n) FROM s a, s b LIMIT ?";

const SEQ: &str =
    "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < ?) SELECT n, CONCAT('n', n) FROM s";

#[test]
fn queries_and_rows() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let v: i64 = c.query_scalar("SELECT ? + 1", &(41i64,)).await.unwrap();
        assert_eq!(v, 42);
        let (a, b): (i64, String) = c.query_one("SELECT 7, CONCAT('x', ?)", &("y",)).await.unwrap();
        assert_eq!((a, b.as_str()), (7, "xy"));
        assert!(matches!(c.query_one::<(i32,), _, _>("SELECT 1 FROM DUAL WHERE false", &()).await, Err(Error::NoRows)));

        let mut rows = c.query(SEQ, &(1000i64,)).await.unwrap();
        let mut sum = 0i64;
        while let Some(r) = rows.next().await.unwrap() {
            let g: i64 = r.get(0).unwrap();
            let s: &str = r.get(1).unwrap();
            assert_eq!(s, format!("n{g}"));
            sum += g;
        }
        assert_eq!(sum, 500_500);
        assert_eq!(rows.finish().await.unwrap(), 1000);

        // Rows dropped part-way are read before the next command, both text
        // and binary.
        {
            let mut rows = c.query(BIG, &(50_000i64,)).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        {
            let mut rows = c.query("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3", &()).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        assert_eq!(c.query_scalar::<i64, _, _>("SELECT 5", &()).await.unwrap(), 5);

        let all: Vec<(i64, String)> = c.query_all(SEQ, &(5i64,)).await.unwrap();
        assert_eq!(all.len(), 5);
        let n = c.for_each(SEQ, &(7i64,), |_| Ok(())).await.unwrap();
        assert_eq!(n, 7);

        // A server error leaves the connection usable.
        assert!(matches!(c.execute("SELECT * FROM no_such_table_here", &()).await, Err(Error::Db(_))));
        let st = c.prepare("SELECT ? * 2").await.unwrap();
        assert_eq!(c.query_scalar::<i64, _, _>(&st, &(21i64,)).await.unwrap(), 42);
        c.close_statement(st).unwrap();
        c.ping().await.unwrap();
        c.reset().await.unwrap();
        c.ping().await.unwrap();
        c.close().await.unwrap();
    });
}

#[test]
fn transactions_and_drops() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = table(&mut c, "id INT PRIMARY KEY").await;
        let ins = format!("INSERT INTO {t} VALUES (?)");
        let count = format!("SELECT COUNT(*) FROM {t}");

        let mut tx = c.transaction().await.unwrap();
        tx.execute(ins.as_str(), &(1,)).await.unwrap();
        tx.commit().await.unwrap();

        let mut tx = c.transaction().await.unwrap();
        tx.execute(ins.as_str(), &(2,)).await.unwrap();
        {
            let mut sp = tx.savepoint().await.unwrap();
            sp.execute(ins.as_str(), &(3,)).await.unwrap();
            // Dropped: rolled back to the savepoint.
        }
        tx.execute(ins.as_str(), &(4,)).await.unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).await.unwrap(), 1);

        {
            let mut tx = c.transaction().await.unwrap();
            tx.execute(ins.as_str(), &(5,)).await.unwrap();
            // Dropped mid-transaction: the rollback goes out at once.
        }
        assert!(!c.in_transaction());
        assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).await.unwrap(), 1);
        assert!(!c.in_transaction());

        // A transaction that runs nothing sends nothing.
        c.transaction().await.unwrap().commit().await.unwrap();

        // Batches.
        let mut b = c.batch();
        b.add(ins.as_str(), &(10,)).await.add(ins.as_str(), &(11,)).await.add(count.as_str(), &()).await;
        let mut r = b.send().await.unwrap();
        assert_eq!(r.execute().await.unwrap(), 1);
        assert_eq!(r.execute().await.unwrap(), 1);
        assert_eq!(r.query_scalar::<i64>().await.unwrap(), 3);
        r.finish().await.unwrap();
        {
            let mut b = c.batch();
            b.add(count.as_str(), &()).await.add(count.as_str(), &()).await;
            let _unread = b.send().await.unwrap();
        }
        assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).await.unwrap(), 3);
        {
            // A batch dropped unsent sends nothing.
            let mut b = c.batch();
            b.add(ins.as_str(), &(12,)).await;
        }
        // A batch inside a transaction, its results dropped unread.
        {
            let mut tx = c.transaction().await.unwrap();
            let mut b = tx.batch();
            b.add(ins.as_str(), &(20,)).await.add(ins.as_str(), &(21,)).await;
            let _unread = b.send().await.unwrap();
        }
        assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).await.unwrap(), 3);

        // A batch larger than the socket buffers goes out a window at a time.
        let sql = "SELECT REPEAT('x', 1000), CAST(? AS SIGNED)";
        let mut b = c.batch();
        for i in 0..50_000i64 {
            b.add(sql, &(i,)).await;
        }
        let mut r = b.send().await.unwrap();
        for i in 0..50_000i64 {
            let (s, v): (String, i64) = r.query_one().await.unwrap();
            assert_eq!((s.len(), v), (1000, i));
        }
        r.finish().await.unwrap();
        c.execute(format!("DROP TABLE {t}").as_str(), &()).await.unwrap();
        {
            // Dropped with part of it unsent: nothing can finish it without
            // waiting, so the connection closes.
            let mut b = c.batch();
            for i in 0..50_000i64 {
                b.add(sql, &(i,)).await;
            }
            let _unread = b.send().await.unwrap();
        }
        assert!(matches!(c.query_scalar::<i64, _, _>("SELECT 1", &()).await, Err(dbio_mysql::Error::Closed)));
    });
}

#[test]
fn cancelled_futures_close_the_connection() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let r = kinetio::time::timeout(Duration::from_millis(50), c.execute("SELECT SLEEP(5)", &())).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.execute("SELECT 1", &()).await, Err(Error::Closed)));

        // The cancel token works from kinetio too: KILL QUERY ends the
        // SLEEP early (MariaDB reports error 1317, MySQL returns 1).
        let mut c = Conn::connect(&u).await.unwrap();
        let token = c.cancel_token();
        let h = kinetio::spawn(async move {
            kinetio::time::sleep(Duration::from_millis(200)).await;
            token.cancel_async().await.unwrap();
        });
        let t = std::time::Instant::now();
        let r = c.query_scalar::<i64, _, _>("SELECT SLEEP(10)", &()).await;
        assert!(matches!(&r, Ok(1)) || matches!(&r, Err(Error::Db(e)) if e.code == 1317), "{r:?}");
        assert!(t.elapsed() < Duration::from_secs(5));
        h.await.unwrap();
        assert_eq!(c.query_scalar::<i64, _, _>("SELECT 1", &()).await.unwrap(), 1);
    });
}

#[test]
fn pool_on_one_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        let mut tasks = Vec::new();
        for i in 0..20i64 {
            let p = p.clone();
            tasks.push(kinetio::spawn(async move {
                let mut c = p.get().await.unwrap();
                let v: i64 = c.query_scalar("SELECT ?", &(i,)).await.unwrap();
                assert_eq!(v, i);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(p.state().0, 2);
        // A transaction dropped open on a pooled connection is rolled back
        // before the connection is lent again.
        {
            let mut c = p.get().await.unwrap();
            let mut tx = c.transaction().await.unwrap();
            tx.execute("SELECT 1", &()).await.unwrap();
        }
        // So are rows dropped unread.
        {
            let mut c = p.get().await.unwrap();
            let mut rows = c.query(BIG, &(10_000i64,)).await.unwrap();
            rows.next().await.unwrap();
        }
        for _ in 0..2 {
            let mut c = p.get().await.unwrap();
            assert!(!c.in_transaction());
            c.ping().await.unwrap();
        }
    });
}

#[cfg(feature = "tls")]
#[test]
fn tls() {
    let Ok(ca) = std::env::var("DBIO_TEST_ROOT_CERT") else { return };
    run(|u| async move {
        let mut cfg: dbio_mysql::Config = u.parse().unwrap();
        cfg.ssl_mode(dbio_mysql::SslMode::VerifyIdentity).ssl_ca(&ca).host("localhost", 3306);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let (_, cipher): (String, String) = c.query_one("SHOW SESSION STATUS LIKE 'Ssl_cipher'", &()).await.unwrap();
        assert!(!cipher.is_empty());
        let big = "z".repeat(1 << 20);
        let back: String = c.query_scalar("SELECT ?", &(big.as_str(),)).await.unwrap();
        assert_eq!(back.len(), 1 << 20);
        let mut rows = c.query("WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000) SELECT REPEAT('a', 2000) FROM s", &()).await.unwrap();
        let mut n = 0;
        while rows.next().await.unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 1000);
    });
}

#[test]
fn binlog_stream() {
    use dbio_mysql::binlog::{BinlogOptions, Event};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = table(&mut c, "id BIGINT PRIMARY KEY, note VARCHAR(10)").await;
        let mut opts = BinlogOptions::new(0x6000_0000 | std::process::id() & 0xffff);
        opts.heartbeat(Duration::from_secs(1)).server_timeout(Duration::from_secs(20));
        let mut s = Conn::connect(&u).await.unwrap().binlog_stream(&opts).await.unwrap();
        c.execute(format!("INSERT INTO {t} VALUES (1, 'a'), (2, 'b')").as_str(), &()).await.unwrap();
        let mut ids = Vec::new();
        loop {
            match s.next_timeout(Duration::from_secs(10)).await.unwrap().expect("changes in time") {
                Event::Rows(rows) if rows.table().name() == t => {
                    for r in rows.iter() {
                        ids.push(r.after.unwrap().get::<i64, _>("id").unwrap());
                    }
                }
                Event::Commit(_) if !ids.is_empty() => break,
                _ => {}
            }
        }
        assert_eq!(ids, [1, 2]);
        assert!(s.position().pos() > 4);

        // A wait dropped part-way leaves the stream closed, not half-read.
        // (Other tests write meanwhile: an event already buffered makes the
        // poll ready, and then there is nothing to check.)
        let pending = {
            let fut = s.next();
            let mut fut = std::pin::pin!(fut);
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            fut.as_mut().poll(&mut cx).is_pending()
        };
        if pending {
            assert!(s.next_timeout(Duration::from_millis(10)).await.is_err());
            assert!(s.is_closed());
        }
        drop(s);
        c.execute(format!("DROP TABLE {t}").as_str(), &()).await.unwrap();
    });
}
