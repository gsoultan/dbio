//! The kinetio API against a running Druid. Skipped unless DRUID_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_druid::kinetio::{Conn, pool};
use dbio_druid::{Config, Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("DRUID_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("DRUID_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

fn many() -> String {
    let list = |n: i64| (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    format!(
        "SELECT a.x * 1000 + b.y + 1, 'row' FROM UNNEST(ARRAY[{}]) AS a(x) CROSS JOIN UNNEST(ARRAY[{}]) AS b(y)",
        list(100),
        list(1000)
    )
}

#[test]
fn statements_and_rows() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        assert!(!c.server_version().await.unwrap().is_empty());
        let mut rows = c.query(&many(), &()).await.unwrap();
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
        let rows: Vec<(i32,)> = c.query_all("SELECT 3 UNION ALL SELECT 4", &()).await.unwrap();
        assert_eq!(rows, [(3,), (4,)]);
        let mut sum = 0;
        c.for_each("SELECT x FROM UNNEST(ARRAY[1, 2, 3]) AS t(x)", &(), |r| {
            sum += r.get::<i32, _>(0)?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(sum, 6);
        // Rows dropped part-way: closed and cancelled before the next
        // request.
        let mut rows = c.query(&many(), &()).await.unwrap();
        rows.next().await.unwrap().unwrap();
        let e = c.execute("SELEC 1", &()).await.unwrap_err();
        assert_eq!(e.code(), Some("invalidInput"));
        c.ping().await.unwrap();
        // An asynchronous statement and its results, with a context entry.
        c.set_context("sqlTimeZone", "Asia/Jakarta").unwrap();
        let id = c.submit("SELECT EXTRACT(HOUR FROM MILLIS_TO_TIMESTAMP(0)) AS h", &()).await.unwrap().id.clone();
        let st = c.wait_statement(&id, std::time::Duration::from_secs(240)).await.unwrap();
        assert_eq!(st.rows, 1);
        let mut rows = c.results(&id).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().get::<i64, _>(0).unwrap(), 7);
        assert!(rows.next().await.unwrap().is_none());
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
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:8888") }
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
fn a_silent_server_hits_the_read_timeout() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port).read_timeout(Duration::from_millis(300));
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
            let mut rows = c.query(&many(), &()).await.unwrap();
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
    use dbio_druid::{Op, PollOptions};
    run(|u| async move {
        let c = Conn::connect(&u).await.unwrap();
        let rows = "(SELECT MILLIS_TO_TIMESTAMP(1767225600000 + x * 1000) AS ts, x AS seq, \
                    CASE WHEN x = 3 THEN 1 ELSE 0 END AS gone FROM UNNEST(ARRAY[0, 1, 2, 3, 4]) AS u(x))";
        let mut o = PollOptions::new(rows, "ts");
        o.tiebreak("seq").columns(&["gone"]).deleted("gone").from_beginning().batch(2);
        o.interval(Duration::from_millis(20));
        let mut s = c.poll_stream(&o).await.unwrap();
        for i in 0..5i64 {
            let ch = s.next().await.unwrap();
            assert_eq!(ch.op(), if i == 3 { Op::Delete } else { Op::Insert });
            assert_eq!(ch.get::<i64, _>("seq").unwrap(), i);
            assert_eq!(ch.position().to_string(), format!("[{},{i}]", 1_767_225_600_000 + i * 1000));
        }
        assert!(s.next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        // Resumes after a position, a time sent back as a TIMESTAMP.
        let mut o2 = o.clone();
        o2.after("[1767225602000,2]".parse().unwrap());
        let mut s = s.into_conn().poll_stream(&o2).await.unwrap();
        assert_eq!(s.next().await.unwrap().get::<i64, _>("seq").unwrap(), 3);
        s.into_conn().close().await.unwrap();
    });
}
