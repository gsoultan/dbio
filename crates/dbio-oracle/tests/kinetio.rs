//! The kinetio API against a running server. Skipped unless ORACLE_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_oracle::kinetio::{Conn, pool};
use dbio_oracle::{Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("ORACLE_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

async fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_k_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(&format!("DROP TABLE IF EXISTS {name} PURGE"), &()).await.unwrap();
    c.execute(&format!("CREATE TABLE {name} ({ddl})"), &()).await.unwrap();
    name
}

const SEQ: &str = "SELECT level AS n, 'n' || level FROM dual CONNECT BY level <= :1";
/// More rows than a socket buffer holds.
const BIG: &str = "SELECT level, RPAD('x', 200, 'x') FROM dual CONNECT BY level <= :1";
const SLEEP: &str = "BEGIN DBMS_SESSION.SLEEP(5); END;";

#[test]
fn queries_and_rows() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &(41i64,)).await.unwrap();
        assert_eq!(v, 42);
        let (a, b): (i32, String) = c.query_one("SELECT 7, 'x' || :1 FROM dual", &("y",)).await.unwrap();
        assert_eq!((a, b.as_str()), (7, "xy"));
        assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 FROM dual WHERE 1 = 0", &()).await, Err(Error::NoRows)));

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

        // Rows dropped part-way are read before the next request.
        {
            let mut rows = c.query(BIG, &(50_000i64,)).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        {
            let mut rows = c.query("SELECT 1 FROM dual UNION ALL SELECT 2 FROM dual", &()).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        assert_eq!(c.query_scalar::<i32, _>("SELECT 5 FROM dual", &()).await.unwrap(), 5);

        let all: Vec<(i64, String)> = c.query_all(SEQ, &(5i64,)).await.unwrap();
        assert_eq!(all.len(), 5);
        let n = c.for_each(SEQ, &(7i64,), |_| Ok(())).await.unwrap();
        assert_eq!(n, 7);

        // A server error leaves the connection usable.
        assert!(matches!(c.execute("SELECT * FROM no_such_table_here", &()).await, Err(Error::Db(_))));
        c.ping().await.unwrap();
        c.close().await.unwrap();
    });
}

#[test]
fn transactions_and_drops() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = table(&mut c, "id NUMBER PRIMARY KEY").await;
        let ins = format!("INSERT INTO {t} VALUES (:1)");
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
        tx.commit().await.unwrap();
        let ids: Vec<(i64,)> = c.query_all(&format!("SELECT id FROM {t} ORDER BY id"), &()).await.unwrap();
        assert_eq!(ids, [(1,), (2,), (4,)]);

        {
            let mut tx = c.transaction().await.unwrap();
            tx.execute(&ins, &(5,)).await.unwrap();
            // Dropped mid-transaction: the rollback goes out at once.
        }
        assert!(!c.in_transaction());
        assert_eq!(c.query_scalar::<i32, _>(&count, &()).await.unwrap(), 3);
        // Rows dropped unread inside a transaction, then the transaction
        // dropped: the rollback goes behind the rest of the reply.
        {
            let mut tx = c.transaction().await.unwrap();
            tx.execute(&ins, &(6,)).await.unwrap();
            let mut rows = tx.query(BIG, &(20_000i64,)).await.unwrap();
            rows.next().await.unwrap();
        }
        assert_eq!(c.query_scalar::<i32, _>(&count, &()).await.unwrap(), 3);
        assert!(!c.in_transaction());
        c.execute(&format!("DROP TABLE {t} PURGE"), &()).await.unwrap();
    });
}

#[test]
fn cancelled_futures_close_the_connection() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let r = kinetio::time::timeout(Duration::from_millis(50), c.execute(SLEEP, &())).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.execute("SELECT 1 FROM dual", &()).await, Err(Error::Closed)));
    });
}

#[test]
fn io_timeout_bounds_a_silent_server() {
    run(|u| async move {
        let mut cfg: dbio_oracle::Config = u.parse().unwrap();
        cfg.io_timeout(Some(Duration::from_millis(300)));
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let t = std::time::Instant::now();
        let r = c.execute(SLEEP, &()).await;
        assert!(matches!(r, Err(Error::Io(_))), "{r:?}");
        assert!(t.elapsed() < Duration::from_secs(3));
        assert!(c.is_closed());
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
                let v: i64 = c.query_scalar("SELECT :1 FROM dual", &(i,)).await.unwrap();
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
            tx.execute("SELECT 1 FROM dual", &()).await.unwrap();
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

#[test]
fn logminer_stream() {
    let Some(mine_url) = std::env::var("ORACLE_LOGMINER_URL").ok().filter(|u| !u.is_empty()) else { return };
    kinetio::block_on(async {
        let mut o = dbio_oracle::logminer::LogMinerOptions::new();
        o.tables(&["NOBODY.NOTHING"]).poll_interval(Duration::from_millis(100));
        let mut s = Conn::connect(&mine_url).await.unwrap().logminer_stream(&o).await.unwrap();
        let t = std::time::Instant::now();
        assert!(s.next_timeout(Duration::from_millis(500)).await.unwrap().is_none());
        assert!(t.elapsed() < Duration::from_secs(20));
        assert!(s.scn() > 0);
        // A wait dropped part way closes the connection.
        let r = kinetio::time::timeout(Duration::from_millis(30), s.next()).await;
        if r.is_err() {
            assert!(s.is_closed());
            assert!(s.next().await.is_err());
        }
    });
}

#[test]
fn out_binds() {
    run(|u| async move {
        use dbio_oracle::Out;
        let mut c = Conn::connect(&u).await.unwrap();
        for i in 0..3i64 {
            let row = c
                .call("BEGIN :1 := UPPER(:2); :3 := :3 + :4; END;", &(Out::<String>::new(), "kin", i, 10i64))
                .await
                .unwrap();
            assert_eq!(row.get::<&str, _>(0).unwrap(), "KIN");
            assert_eq!(row.get::<i64, _>(1).unwrap(), i + 10);
        }
        assert!(matches!(c.call("BEGIN :1 := 1 / 0; END;", &(Out::<i64>::new(),)).await, Err(Error::Db(_))));
        assert_eq!(c.query_scalar::<i32, _>("SELECT 5 FROM dual", &()).await.unwrap(), 5);
    });
}

#[test]
fn ref_cursors_and_implicit_results() {
    run(|u| async move {
        use dbio_oracle::{Out, RefCursor};
        let mut c = Conn::connect(&u).await.unwrap();
        let open = "BEGIN OPEN :1 FOR SELECT level, RPAD('x', 200, 'x') FROM dual CONNECT BY level <= :2; END;";
        for _ in 0..3 {
            let cur: RefCursor = c.call(open, &(Out::<RefCursor>::new(), 20_000i64)).await.unwrap().get(0).unwrap();
            let mut rows = c.cursor_rows(cur).await.unwrap();
            let mut k = 0i64;
            while let Some(r) = rows.next().await.unwrap() {
                k += 1;
                assert_eq!(r.get::<i64, _>(0).unwrap(), k);
            }
            assert_eq!(k, 20_000);
        }
        // Dropped part-way: read before the next request.
        let cur: RefCursor = c.call(open, &(Out::<RefCursor>::new(), 20_000i64)).await.unwrap().get(0).unwrap();
        {
            let mut rows = c.cursor_rows(cur).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        assert!(matches!(c.cursor_rows(cur).await, Err(Error::CursorGone)));
        c.execute(
            "DECLARE x SYS_REFCURSOR; BEGIN OPEN x FOR SELECT 'i' FROM dual; DBMS_SQL.RETURN_RESULT(x); END;",
            &(),
        )
        .await
        .unwrap();
        let cur = c.implicit_results().next().unwrap();
        let mut rows = c.cursor_rows(cur).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().get::<&str, _>(0).unwrap(), "i");
        assert!(rows.next().await.unwrap().is_none());
        drop(rows);
        assert_eq!(c.query_scalar::<i32, _>("SELECT 5 FROM dual", &()).await.unwrap(), 5);
    });
}

#[test]
fn array_dml() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = table(&mut c, "id NUMBER PRIMARY KEY, name VARCHAR2(10)").await;
        let ins = format!("INSERT INTO {t} VALUES (:1, :2)");
        let rows: Vec<(i64, String)> = (1..=3000).map(|i| (i, format!("k{i}"))).collect();
        assert_eq!(c.execute_many(&ins, &rows).await.unwrap(), 3000);
        assert!(c.execute_many(&ins, &[(5000i64, "a"), (1, "dup")]).await.is_err());
        let (n, errs) = c.execute_many_with_errors(&ins, &[(5000i64, "a"), (1, "dup"), (5001, "b")]).await.unwrap();
        assert_eq!((n, errs.len(), errs[0].row), (2, 1, 1));
        let k: i64 = c.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &()).await.unwrap();
        assert_eq!(k, 3002);
        // Dropped part-way: the connection closes rather than leave the
        // reply half read.
        let more: Vec<(i64, String)> = (10_001..=60_000).map(|i| (i, format!("k{i}"))).collect();
        let r = kinetio::time::timeout(Duration::from_millis(1), c.execute_many(&ins, &more)).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        // The server may still be ending the dropped session's statement:
        // wait for its lock rather than fail.
        let mut d = Conn::connect(&u).await.unwrap();
        d.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT = 60", &()).await.unwrap();
        d.execute(&format!("DROP TABLE {t} PURGE"), &()).await.unwrap();
    });
}

#[test]
fn lob_streaming() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = table(&mut c, "id NUMBER, b BLOB, t CLOB").await;
        c.execute(&format!("INSERT INTO {t} VALUES (1, EMPTY_BLOB(), EMPTY_CLOB())"), &()).await.unwrap();
        let big: Vec<u8> = (0..200_000u32).map(|i| (i % 253) as u8).collect();
        let mut tx = c.transaction().await.unwrap();
        {
            let mut lob = tx.lob(&format!("SELECT b FROM {t} WHERE id = 1 FOR UPDATE"), &()).await.unwrap().unwrap();
            lob.write(0, &big).await.unwrap();
            assert_eq!(lob.len().await.unwrap(), big.len() as u64);
        }
        {
            let mut lob = tx.lob(&format!("SELECT t FROM {t} WHERE id = 1 FOR UPDATE"), &()).await.unwrap().unwrap();
            lob.write_str(0, "héllo €").await.unwrap();
            let mut out = Vec::new();
            assert_eq!(lob.read(1, 4, &mut out).await.unwrap(), 4);
            assert_eq!(out, "éllo".as_bytes());
        }
        tx.commit().await.unwrap();
        let mut out = Vec::new();
        {
            let mut lob = c.lob(&format!("SELECT b FROM {t} WHERE id = 1"), &()).await.unwrap().unwrap();
            assert_eq!(lob.read(0, 1 << 20, &mut out).await.unwrap(), big.len() as u64);
            assert!(out == big);
            // Dropped part-way: the connection closes rather than leave the
            // reply half read.
            let r = kinetio::time::timeout(Duration::from_micros(10), lob.read(0, 1 << 20, &mut out)).await;
            if r.is_ok() {
                // Too quick to drop: the connection goes on.
                c.execute(&format!("DROP TABLE {t} PURGE"), &()).await.unwrap();
                return;
            }
        }
        assert!(c.is_closed());
        // The server may still be ending the dropped session's statement:
        // wait for its lock rather than fail.
        let mut d = Conn::connect(&u).await.unwrap();
        d.execute("ALTER SESSION SET DDL_LOCK_TIMEOUT = 60", &()).await.unwrap();
        d.execute(&format!("DROP TABLE {t} PURGE"), &()).await.unwrap();
    });
}

/// As `cached_lob_query_parsed_again_by_the_server` in `live.rs`.
#[test]
fn cached_lob_query_parsed_again() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let mut other = Conn::connect(&u).await.unwrap();
        let t = table(&mut other, "id NUMBER, b BLOB, c CLOB").await;
        for id in 1..=3 {
            let sql = format!("INSERT INTO {t} VALUES (:1, HEXTORAW('00FF'), 'text')");
            other.execute(&sql, &(id,)).await.unwrap();
        }
        let q = format!("SELECT id, b, c FROM {t} ORDER BY id");
        for k in 0..3 {
            for _ in 0..2 {
                let read = c.query_all::<(i32, Vec<u8>, String), _>(&q, &());
                let rows = kinetio::time::timeout(Duration::from_secs(20), read).await.unwrap().unwrap();
                let want: Vec<_> = (1..=3).map(|id| (id, vec![0, 255], "text".to_string())).collect();
                assert_eq!(rows, want);
            }
            other.execute(&format!("ALTER TABLE {t} ADD x{k} NUMBER"), &()).await.unwrap();
        }
        c.close().await.unwrap();
        other.execute(&format!("DROP TABLE {t} PURGE"), &()).await.unwrap();
    });
}
