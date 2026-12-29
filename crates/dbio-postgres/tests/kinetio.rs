//! The kinetio API against a running server. Skipped unless DATABASE_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_postgres::kinetio::{Conn, pool};
use dbio_postgres::{Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

async fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_k_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.batch_execute(&format!("DROP TABLE IF EXISTS {name}; CREATE TABLE {name} ({ddl})")).await.unwrap();
    name
}

#[test]
fn queries_and_rows() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(41i64,)).await.unwrap();
        assert_eq!(v, 42);
        let (a, b): (i32, String) = c.query_one("SELECT 7, 'x' || $1::text", &("y",)).await.unwrap();
        assert_eq!((a, b.as_str()), (7, "xy"));
        assert!(matches!(c.query_one::<(i32,), _, _>("SELECT 1 WHERE false", &()).await, Err(Error::NoRows)));

        let mut rows = c.query("SELECT g, 'n' || g FROM generate_series(1, 1000) g", &()).await.unwrap();
        let mut sum = 0i64;
        while let Some(r) = rows.next().await.unwrap() {
            let g: i32 = r.get(0).unwrap();
            let s: &str = r.get(1).unwrap();
            assert_eq!(s, format!("n{g}"));
            sum += g as i64;
        }
        assert_eq!(sum, 500_500);
        assert_eq!(rows.finish().await.unwrap(), 1000);

        // Rows dropped part-way are skipped on the way to the next reply.
        {
            let mut rows = c.query("SELECT g FROM generate_series(1, 100000) g", &()).await.unwrap();
            assert!(rows.next().await.unwrap().is_some());
        }
        assert_eq!(c.query_scalar::<i32, _, _>("SELECT 5", &()).await.unwrap(), 5);

        let all: Vec<(i32,)> = c.query_all("SELECT g FROM generate_series(1, 5) g", &()).await.unwrap();
        assert_eq!(all.len(), 5);
        let n = c.for_each("SELECT g FROM generate_series(1, 7) g", &(), |_| Ok(())).await.unwrap();
        assert_eq!(n, 7);

        // A server error leaves the connection usable.
        assert!(matches!(c.execute("SELECT 1/0", &()).await, Err(Error::Db(_))));
        let st = c.prepare("SELECT $1::int4 * 2").await.unwrap();
        assert_eq!(c.query_scalar::<i32, _, _>(&st, &(21,)).await.unwrap(), 42);
        c.deallocate(st).await.unwrap();
        c.ping().await.unwrap();
        c.close().await.unwrap();
    });
}

#[test]
fn transactions_and_drops() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = table(&mut c, "id int primary key").await;
        let ins = format!("INSERT INTO {t} VALUES ($1)");
        let count = format!("SELECT count(*) FROM {t}");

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
        assert_eq!(c.query_scalar::<i64, _, _>(&count, &()).await.unwrap(), 1);

        {
            let mut tx = c.transaction().await.unwrap();
            tx.execute(&ins, &(5,)).await.unwrap();
            // Dropped mid-transaction: the rollback goes out at once.
        }
        assert_eq!(c.transaction_status(), b'I');
        assert_eq!(c.query_scalar::<i64, _, _>(&count, &()).await.unwrap(), 1);
        assert_eq!(c.transaction_status(), b'I');

        // A transaction that runs nothing sends nothing.
        c.transaction().await.unwrap().commit().await.unwrap();

        // Batches.
        let mut b = c.batch();
        b.add(&ins, &(10,)).await.add(&ins, &(11,)).await.add(&count, &()).await;
        let mut r = b.send().await.unwrap();
        assert_eq!(r.execute().await.unwrap(), 1);
        assert_eq!(r.execute().await.unwrap(), 1);
        assert_eq!(r.query_scalar::<i64>().await.unwrap(), 3);
        r.finish().await.unwrap();
        {
            let mut b = c.batch();
            b.add(&count, &()).await.add(&count, &()).await;
            let _unread = b.send().await.unwrap();
        }
        assert_eq!(c.query_scalar::<i64, _, _>(&count, &()).await.unwrap(), 3);

        // A pipeline: each statement on its own, results dropped part read.
        {
            let mut p = c.pipeline();
            p.add(&ins, &(10,)).await.add(&ins, &(12,)).await.add(&count, &()).await.add(&count, &()).await;
            let mut r = p.send().await.unwrap();
            assert_eq!(r.execute().await.unwrap_err().code(), Some("23505"));
            assert_eq!(r.execute().await.unwrap(), 1);
        }
        assert_eq!(c.query_scalar::<i64, _, _>(&count, &()).await.unwrap(), 4);
        assert_eq!(c.transaction_status(), b'I');

        // A batch larger than the socket buffers goes out a window at a time.
        let mut b = c.batch();
        for i in 0..50_000i32 {
            b.add("SELECT repeat('x', 1000), $1::int4", &(i,)).await;
        }
        let mut r = b.send().await.unwrap();
        for i in 0..50_000i32 {
            let (s, v): (String, i32) = r.query_one().await.unwrap();
            assert_eq!((s.len(), v), (1000, i));
        }
        r.finish().await.unwrap();
        {
            // Dropped with part of it unsent: nothing can finish it without
            // waiting, so the connection closes.
            let mut b = c.batch();
            for i in 0..50_000i32 {
                b.add("SELECT $1::int4", &(i,)).await;
            }
            let _unread = b.send().await.unwrap();
        }
        assert!(matches!(c.query_scalar::<i64, _, _>(&count, &()).await, Err(dbio_postgres::Error::Closed)));
        let mut c = Conn::connect(&u).await.unwrap();

        // COPY in and out.
        let n = c.copy_in_rows(&[t.as_str()], &["id"], (100..200).map(|i: i32| (i,))).await.unwrap();
        assert_eq!(n, 100);
        let mut out = Vec::new();
        let n = c
            .copy_out(&format!("COPY (SELECT id FROM {t} WHERE id >= 100 ORDER BY id) TO STDOUT"), &mut out)
            .await
            .unwrap();
        assert_eq!((n, out.len()), (100, out.len()));
        {
            let mut w = c.copy_in(&format!("COPY {t} (id) FROM STDIN")).unwrap();
            w.write_raw(b"1000\n").await.unwrap();
            // Dropped unfinished: CopyFail.
        }
        assert_eq!(c.query_scalar::<i64, _, _>(&count, &()).await.unwrap(), 104);
        c.batch_execute(&format!("DROP TABLE {t}")).await.unwrap();
    });
}

#[test]
fn cancelled_futures_close_the_connection() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let r = kinetio::time::timeout(Duration::from_millis(50), c.execute("SELECT pg_sleep(5)", &())).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.execute("SELECT 1", &()).await, Err(Error::Closed)));

        // The cancel token works from kinetio too.
        let mut c = Conn::connect(&u).await.unwrap();
        let token = c.cancel_token();
        let h = kinetio::spawn(async move {
            kinetio::time::sleep(Duration::from_millis(100)).await;
            token.cancel_async().await.unwrap();
        });
        let r = c.execute("SELECT pg_sleep(10)", &()).await;
        assert!(matches!(&r, Err(Error::Db(e)) if e.code == "57014"), "{r:?}");
        h.await.unwrap();
        assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).await.unwrap(), 1);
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
                let v: i64 = c.query_scalar("SELECT $1::int8", &(i,)).await.unwrap();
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
        let mut c = p.get().await.unwrap();
        assert_eq!(c.transaction_status(), b'I');
        c.ping().await.unwrap();
    });
}

/// A connection that the server ended while it was idle, as when the
/// database restarts, is replaced before a caller gets it.
#[test]
fn a_pooled_connection_the_server_ended_is_replaced() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 1, ..Default::default() }).unwrap();
        let ended: i32 = p.get().await.unwrap().query_scalar("SELECT pg_backend_pid()", &()).await.unwrap();
        let mut c = Conn::connect(&u).await.unwrap();
        c.execute("SELECT pg_terminate_backend($1)", &(ended,)).await.unwrap();
        // A connection is looked at once it has been idle for a second.
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let pid: i32 = p.get().await.unwrap().query_scalar("SELECT pg_backend_pid()", &()).await.unwrap();
        assert_ne!(pid, ended);
        assert_eq!(p.state(), (1, 1));
    });
}

#[cfg(feature = "tls")]
#[test]
fn tls() {
    let Ok(ca) = std::env::var("DBIO_TEST_ROOT_CERT") else { return };
    run(|u| async move {
        let mut cfg: dbio_postgres::Config = u.parse().unwrap();
        let port = u
            .split('@')
            .nth(1)
            .and_then(|a| a.split('/').next())
            .and_then(|h| h.rsplit_once(':'))
            .and_then(|(_, p)| p.parse().ok())
            .unwrap_or(5432);
        cfg.host("localhost", port).ssl_mode(dbio_postgres::SslMode::VerifyFull).ssl_root_cert(&ca);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let ssl: bool = c.query_scalar("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()", &()).await.unwrap();
        assert!(ssl);
        let big = "z".repeat(1 << 20);
        let back: String = c.query_scalar("SELECT $1::text", &(big.as_str(),)).await.unwrap();
        assert_eq!(back.len(), 1 << 20);
        let mut rows = c.query("SELECT repeat('a', 1000) FROM generate_series(1, 2000)", &()).await.unwrap();
        let mut n = 0;
        while rows.next().await.unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 2000);
    });
}

/// Logical replication on kinetio: the same stream, awaited; a future
/// dropped while it waits closes the stream rather than leaving it half-read.
#[test]
fn replication_stream() {
    use dbio_postgres::Config;
    use dbio_postgres::replication::{Event, ReplicationOptions};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let level: String = c.query_scalar("SELECT current_setting('wal_level')", &()).await.unwrap();
        if level != "logical" {
            return;
        }
        let t = table(&mut c, "id int8 PRIMARY KEY, note text").await;
        c.batch_execute(&format!("CREATE PUBLICATION {t}_pub FOR TABLE {t}")).await.unwrap();
        let mut cfg: Config = u.parse().unwrap();
        cfg.replication(true);
        let mut opts = ReplicationOptions::new(&format!("{t}_slot"));
        opts.publication(&format!("{t}_pub")).create_slot(true);
        let mut s = Conn::connect_config(&cfg).await.unwrap().start_replication(&opts).await.unwrap();
        c.execute(&format!("INSERT INTO {t} VALUES (1, 'a'), (2, 'b')"), &()).await.unwrap();
        let mut ids = Vec::new();
        loop {
            match s.next_timeout(Duration::from_secs(10)).await.unwrap().expect("changes in time") {
                Event::Change(ch) => ids.push(ch.after().unwrap().get::<i64, _>("id").unwrap()),
                Event::Commit(cm) => {
                    s.ack(cm.position());
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(ids, [1, 2]);
        s.send_status().await.unwrap();
        assert!(s.next_timeout(Duration::from_millis(50)).await.unwrap().is_none(), "nothing more");

        // A wait dropped part-way leaves the stream closed, not half-read.
        {
            let fut = s.next();
            let mut fut = std::pin::pin!(fut);
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(fut.as_mut().poll(&mut cx).is_pending());
        }
        assert!(s.next_timeout(Duration::from_millis(10)).await.is_err());
        assert!(s.is_closed());
        drop(s);
        c.batch_execute(&format!("DROP PUBLICATION {t}_pub; DROP TABLE {t}")).await.unwrap();
    });
}

#[test]
fn large_objects() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let data: Vec<u8> = (0..(1 << 20) + 5).map(|i| (i % 253) as u8).collect();
        let mut tx = c.transaction().await.unwrap();
        let oid = tx.lo_create(0).await.unwrap();
        let mut lo = tx.lo_open(oid, dbio_postgres::LoMode::ReadWrite).await.unwrap();
        assert_eq!(lo.write(&data).await.unwrap(), data.len());
        assert_eq!(lo.seek(std::io::SeekFrom::Current(-5)).await.unwrap(), 1 << 20);
        let mut back = vec![0; data.len()];
        assert_eq!(lo.read(&mut back).await.unwrap(), 5);
        assert_eq!(lo.tell().await.unwrap(), data.len() as u64);
        lo.seek(std::io::SeekFrom::Start(0)).await.unwrap();
        assert_eq!(lo.read(&mut back).await.unwrap(), data.len());
        assert_eq!(back, data);
        lo.truncate(3).await.unwrap();
        lo.close().await.unwrap();
        tx.lo_unlink(oid).await.unwrap();
        tx.commit().await.unwrap();
    });
}
