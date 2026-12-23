//! The kinetio API against a running Trino. Skipped unless TRINO_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_trino::kinetio::{Conn, pool};
use dbio_trino::{Config, Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("TRINO_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("TRINO_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

const MANY: &str =
    "SELECT a * 1000 + b, 'row' FROM UNNEST(sequence(0, 99)) AS s(a) CROSS JOIN UNNEST(sequence(1, 1000)) AS t(b)";

#[test]
fn statements_and_rows() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        assert!(!c.server_version().await.unwrap().is_empty());
        let mut rows = c.query(MANY, &()).await.unwrap();
        let mut n = 0i64;
        let mut sum = 0i64;
        while let Some(r) = rows.next().await.unwrap() {
            sum += r.get::<i64, _>(0).unwrap();
            assert_eq!(r.get::<&str, _>(1).unwrap(), "row");
            n += 1;
        }
        assert_eq!((n, sum), (100_000, 100_000 * 100_001 / 2));
        let v: i64 = c.query_scalar("SELECT ? + 1", &(6,)).await.unwrap();
        assert_eq!(v, 7);
        let rows: Vec<(i32,)> = c.query_all("SELECT * FROM (VALUES 3, 4)", &()).await.unwrap();
        assert_eq!(rows, [(3,), (4,)]);
        let mut sum = 0;
        c.for_each("SELECT * FROM (VALUES 1, 2, 3)", &(), |r| {
            sum += r.get::<i32, _>(0)?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(sum, 6);
        // Rows dropped part-way: cancelled before the next request.
        let mut rows = c.query(MANY, &()).await.unwrap();
        rows.next().await.unwrap().unwrap();
        let e = c.execute("SELEC 1", &()).await.unwrap_err();
        assert_eq!(e.name(), Some("SYNTAX_ERROR"));
        c.ping().await.unwrap();
        let mut states = 0;
        c.execute_with("SELECT count(*) FROM UNNEST(sequence(1, 9000))", &(), |_| states += 1).await.unwrap();
        assert!(states >= 1);
        assert_eq!(c.stats().state, dbio_trino::QueryState::Finished);
        let mut rows = c.query("SELECT ARRAY['a', 'b']", &()).await.unwrap();
        {
            let r = rows.next().await.unwrap().unwrap();
            let a: dbio_trino::Json = r.get(0).unwrap();
            assert_eq!(a.at(1).and_then(|v| v.as_str()).as_deref(), Some("b"));
        }
        assert!(rows.next().await.unwrap().is_none());
        assert_eq!(rows.stats().state, dbio_trino::QueryState::Finished);
        c.close().await.unwrap();
    });
}

/// A proxy that can stop passing the server's bytes on.
fn silent_proxy(target: &str) -> (u16, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let mute = std::sync::Arc::new(AtomicBool::new(false));
    let (target, mute2) = (target.to_string(), mute.clone());
    std::thread::spawn(move || {
        for client in l.incoming() {
            let Ok(client) = client else { return };
            let server = TcpStream::connect(&target).unwrap();
            let m = mute2.clone();
            let (mut c2, mut s2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            std::thread::spawn(move || {
                let mut b = [0u8; 65536];
                while let Ok(n @ 1..) = c2.read(&mut b) {
                    if s2.write_all(&b[..n]).is_err() {
                        break;
                    }
                }
            });
            std::thread::spawn(move || {
                let (mut client, mut server) = (client, server);
                let mut b = [0u8; 65536];
                while let Ok(n @ 1..) = server.read(&mut b) {
                    if !m.load(Ordering::SeqCst) && client.write_all(&b[..n]).is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, mute)
}

fn host_port(u: &str) -> String {
    let rest = u.split_once("://").map_or(u, |x| x.1);
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let addr = rest.split(['/', '?']).next().unwrap();
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:8080") }
}

#[test]
fn a_cancelled_future_drops_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        // The response never comes; a timeout drops the future while it
        // waits.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), c.query_scalar::<i32, _>("SELECT 1", &())).await;
        assert!(r.is_err());
        // The half-read connection is let go; the next request opens
        // another.
        mute.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!c.is_closed());
        assert_eq!(c.query_scalar::<i32, _>("SELECT 2", &()).await.unwrap(), 2);
    });
}

#[test]
fn a_silent_server_hits_the_poll_timeout() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port).poll_timeout(Duration::from_millis(300));
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let start = std::time::Instant::now();
        let e = c.ping().await.unwrap_err();
        assert!(matches!(e, Error::Io(_)), "{e}");
        assert!(start.elapsed() < Duration::from_secs(3));
        assert!(!c.is_closed());
    });
}

#[test]
fn a_pool_per_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        for i in 0..10_i32 {
            let mut c = p.get().await.unwrap();
            let v: i32 = c.query_scalar("SELECT ?", &(i,)).await.unwrap();
            assert_eq!(v, i);
            // Rows left part-way: the pool cancels the query.
            let mut rows = c.query(MANY, &()).await.unwrap();
            rows.next().await.unwrap();
        }
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let mut c = p.get().await.unwrap();
        assert_eq!(c.query_scalar::<i32, _>("SELECT 8", &()).await.unwrap(), 8);
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn poll_stream() {
    use dbio_trino::{Op, PollOptions};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = format!("dbio_kpoll_{}", std::process::id());
        c.execute(&format!("CREATE TABLE {t} (seq bigint, gone boolean)"), &()).await.unwrap();
        c.execute(&format!("INSERT INTO {t} VALUES (0, false), (1, false), (2, false), (3, true), (4, false)"), &())
            .await
            .unwrap();
        let mut o = PollOptions::new(&t, "seq");
        o.deleted("gone").from_beginning().batch(2).interval(Duration::from_millis(20));
        let mut s = c.poll_stream(&o).await.unwrap();
        for i in 0..5i64 {
            let ch = s.next().await.unwrap();
            assert_eq!(ch.op(), if i == 3 { Op::Delete } else { Op::Insert });
            assert_eq!(ch.get::<i64, _>("seq").unwrap(), i);
        }
        assert!(s.next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        s.conn().execute(&format!("INSERT INTO {t} VALUES (7, false)"), &()).await.unwrap();
        let ch = s.next_timeout(Duration::from_secs(10)).await.unwrap().unwrap();
        assert_eq!(ch.position().to_string(), "[7]");
        let mut c = s.into_conn();
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
    });
}
