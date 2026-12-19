//! The kinetio API against a running server. Skipped unless MSSQL_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_mssql::kinetio::{Conn, pool};
use dbio_mssql::{Error, PoolConfig};
use std::time::Duration;

/// Ten thousand rows from constants. Reading the system catalog
/// (`sys.all_objects`) for rows instead deadlocks with the tests that create
/// and drop tables at the same time, and the reader is the victim.
macro_rules! tally {
    () => {
        "(VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) a(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) b(x) \
         CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) c(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) d(x)"
    };
}

fn url() -> Option<String> {
    std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("MSSQL_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

async fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_k_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(&format!("DROP TABLE IF EXISTS {name}"), &()).await.unwrap();
    c.execute(&format!("CREATE TABLE {name} ({ddl})"), &()).await.unwrap();
    name
}

/// More rows than a socket buffer holds.
const BIG: &str = concat!(
    "SELECT TOP (@p1) n, CONCAT(N'n', n) FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS n FROM ",
    tally!(),
    ") s"
);

const SEQ: &str = concat!(
    "SELECT TOP (@p1) CAST(ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS bigint) AS n, \
     CONCAT(N'n', ROW_NUMBER() OVER (ORDER BY (SELECT 1))) FROM ",
    tally!()
);

#[test]
fn queries_and_rows() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let v: i64 = c.query_scalar("SELECT @p1 + 1", &(41i64,)).await.unwrap();
        assert_eq!(v, 42);
        let (a, b): (i32, String) = c.query_one("SELECT 7, CONCAT('x', @p1)", &("y",)).await.unwrap();
        assert_eq!((a, b.as_str()), (7, "xy"));
        assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 WHERE 1 = 0", &()).await, Err(Error::NoRows)));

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

        // Rows dropped part-way are read before the next request, with
        // parameters and without.
        {
            let mut rows = c.query(BIG, &(50_000i64,)).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        {
            let mut rows = c.query("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3", &()).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        assert_eq!(c.query_scalar::<i32, _>("SELECT 5", &()).await.unwrap(), 5);

        let all: Vec<(i64, String)> = c.query_all(SEQ, &(5i64,)).await.unwrap();
        assert_eq!(all.len(), 5);
        let n = c.for_each(SEQ, &(7i64,), |_| Ok(())).await.unwrap();
        assert_eq!(n, 7);

        // A server error leaves the connection usable.
        assert!(matches!(c.execute("SELECT * FROM no_such_table_here", &()).await, Err(Error::Db(_))));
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
        let t = table(&mut c, "id int PRIMARY KEY").await;
        let ins = format!("INSERT INTO {t} VALUES (@p1)");
        let count = format!("SELECT COUNT(*) FROM {t}");

        let mut tx = c.transaction().await.unwrap();
        tx.execute(&ins, &(1,)).await.unwrap();
        tx.commit().await.unwrap();

        let mut tx = c.transaction().await.unwrap();
        tx.execute(&ins, &(2,)).await.unwrap();
        {
            let mut sp = tx.savepoint().await.unwrap();
            sp.execute(&ins, &(3,)).await.unwrap();
            // Dropped: rolled back to the savepoint.
        }
        tx.execute(&ins, &(4,)).await.unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(c.query_scalar::<i32, _>(&count, &()).await.unwrap(), 1);

        {
            let mut tx = c.transaction().await.unwrap();
            tx.execute(&ins, &(5,)).await.unwrap();
            // Dropped mid-transaction: the rollback goes out at once.
        }
        assert!(!c.in_transaction());
        assert_eq!(c.query_scalar::<i32, _>(&count, &()).await.unwrap(), 1);
        assert!(!c.in_transaction());

        // A transaction that runs nothing sends nothing.
        c.transaction().await.unwrap().commit().await.unwrap();

        // Batches.
        let mut b = c.batch();
        b.add(&ins, &(10,)).await.add(&ins, &(11,)).await.add(&count, &()).await;
        let mut r = b.send().await.unwrap();
        assert_eq!(r.execute().await.unwrap(), 1);
        assert_eq!(r.execute().await.unwrap(), 1);
        assert_eq!(r.query_scalar::<i32>().await.unwrap(), 3);
        r.finish().await.unwrap();
        {
            let mut b = c.batch();
            b.add(&count, &()).await.add(&count, &()).await;
            let _unread = b.send().await.unwrap();
        }
        assert_eq!(c.query_scalar::<i32, _>(&count, &()).await.unwrap(), 3);
        {
            // A batch dropped unsent sends nothing.
            let mut b = c.batch();
            b.add(&ins, &(12,)).await;
        }
        // A batch inside a transaction, its results dropped unread, then
        // the transaction dropped: the rollback goes behind the replies.
        {
            let mut tx = c.transaction().await.unwrap();
            let mut b = tx.batch();
            b.add(&ins, &(20,)).await.add(&ins, &(21,)).await;
            let _unread = b.send().await.unwrap();
        }
        assert_eq!(c.query_scalar::<i32, _>(&count, &()).await.unwrap(), 3);
        assert!(!c.in_transaction());

        // A batch larger than the socket buffers goes out a window at a time.
        let sql = "SELECT REPLICATE('x', 1000), CAST(@p1 AS bigint)";
        let mut b = c.batch();
        for i in 0..20_000i64 {
            b.add(sql, &(i,)).await;
        }
        let mut r = b.send().await.unwrap();
        for i in 0..20_000i64 {
            let (s, v): (String, i64) = r.query_one().await.unwrap();
            assert_eq!((s.len(), v), (1000, i));
        }
        r.finish().await.unwrap();
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
        {
            // Dropped with part of it unsent: nothing can finish it without
            // waiting, so the connection closes.
            let mut b = c.batch();
            for i in 0..20_000i64 {
                b.add(sql, &(i,)).await;
            }
            let _unread = b.send().await.unwrap();
        }
        assert!(matches!(c.query_scalar::<i32, _>("SELECT 1", &()).await, Err(Error::Closed)));
    });
}

#[test]
fn cancelled_futures_close_the_connection() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let r = kinetio::time::timeout(Duration::from_millis(50), c.execute("WAITFOR DELAY '00:00:05'", &())).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.execute("SELECT 1", &()).await, Err(Error::Closed)));
    });
}

#[test]
fn io_timeout_cancels_the_statement() {
    run(|u| async move {
        let mut cfg: dbio_mssql::Config = u.parse().unwrap();
        cfg.io_timeout(Some(Duration::from_millis(300)));
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let t = std::time::Instant::now();
        let r = c.execute("WAITFOR DELAY '00:00:05'", &()).await;
        assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
        assert!(t.elapsed() < Duration::from_secs(3));
        assert!(!c.is_closed());
        assert_eq!(c.query_scalar::<i32, _>("SELECT @@TRANCOUNT + 7", &()).await.unwrap(), 7);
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
                let v: i64 = c.query_scalar("SELECT @p1", &(i,)).await.unwrap();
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
fn whole_session_encrypted() {
    run(|u| async move {
        let mut cfg: dbio_mssql::Config = u.parse().unwrap();
        cfg.encrypt(dbio_mssql::Encrypt::On);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        assert!(c.is_encrypted());
        let big = "z".repeat(1 << 20);
        let back: String = c.query_scalar("SELECT @p1", &(big.as_str(),)).await.unwrap();
        assert_eq!(back.len(), 1 << 20);
        let mut rows = c.query(BIG, &(5000i64,)).await.unwrap();
        let mut n = 0;
        while rows.next().await.unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 5000);
    });
}

#[test]
fn cdc_stream() {
    run(|u| async move {
        use dbio_mssql::cdc::{CdcOptions, Event, Op};
        let mut c = Conn::connect(&u).await.unwrap();
        let agent: Option<i32> = c
            .query_scalar(
                "SELECT COUNT(*) FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%' AND status = 4",
                &(),
            )
            .await
            .ok();
        if agent != Some(1) {
            eprintln!("SQL Server Agent is not running; skipping");
            return;
        }
        let on: bool =
            c.query_scalar("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()", &()).await.unwrap();
        if !on {
            let _ = c.execute("EXEC sys.sp_cdc_enable_db", &()).await;
        }
        let t = table(&mut c, "id int PRIMARY KEY, name nvarchar(20) NULL").await;
        let sql =
            format!("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'{t}', @role_name = NULL");
        let mut tries = 0;
        while let Err(e) = c.execute(&sql, &()).await {
            tries += 1;
            assert!(tries < 10 && e.to_string().contains("deadlock"), "{e}");
            kinetio::time::sleep(Duration::from_millis(500)).await;
        }
        let inst = format!("dbo_{t}");
        let mut o = CdcOptions::new();
        o.capture_instances(&[&inst]).poll_interval(Duration::from_millis(100));
        let mut s = Conn::connect(&u).await.unwrap().cdc_stream(&o).await.unwrap();
        c.execute(&format!("INSERT INTO {t} VALUES (1, N'a')"), &()).await.unwrap();
        c.execute(&format!("UPDATE {t} SET name = N'b' WHERE id = 1"), &()).await.unwrap();
        let mut ops = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while ops.len() < 2 && std::time::Instant::now() < deadline {
            if let Some(Event::Change(ch)) = s.next_timeout(Duration::from_secs(1)).await.unwrap() {
                ops.push((ch.op, ch.after.map(|r| r.get::<String, _>("name").unwrap())));
            }
        }
        assert_eq!(ops, [(Op::Insert, Some("a".into())), (Op::Update, Some("b".into()))]);
        // A wait dropped part way closes the stream rather than leaving it half-read.
        let r = kinetio::time::timeout(Duration::from_millis(50), s.next()).await;
        if r.is_err() {
            assert!(s.is_closed());
            assert!(s.next().await.is_err());
        }
        let _ = c
            .execute(
                &format!("EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'{t}', @capture_instance = N'{inst}'"),
                &(),
            )
            .await;
        let _ = c.execute(&format!("DROP TABLE {t}"), &()).await;
    });
}

#[test]
fn bulk_insert() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let name = table(&mut c, "id INT NOT NULL, name NVARCHAR(50)").await;
        let mut b = c.bulk_insert(&name, &["id", "name"]).await.unwrap();
        for i in 0..10_000i32 {
            b.send(&(i, "row")).await.unwrap();
        }
        assert_eq!(b.finish().await.unwrap(), 10_000);
        // Dropped part-way: abandoned before the next request, nothing kept.
        {
            let mut b = c.bulk_insert(&name, &["id", "name"]).await.unwrap();
            for i in 0..10_000i32 {
                b.send(&(i, "dropped")).await.unwrap();
            }
        }
        let n: i32 = c.query_scalar(&format!("SELECT COUNT(*) FROM {name}"), &()).await.unwrap();
        assert_eq!(n, 10_000);
        c.execute(&format!("DROP TABLE {name}"), &()).await.unwrap();
    });
}
