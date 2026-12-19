//! The kinetio API against a running node. Skipped unless CASSANDRA_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_cassandra::kinetio::{Conn, pool};
use dbio_cassandra::{BatchKind, Config, Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a node is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("CASSANDRA_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

fn table() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("k_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn statements_pages_and_batches() {
    run(|u| async move {
        let mut cfg: Config = u.parse().unwrap();
        cfg.page_size(100);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        let t = table();
        c.execute(&format!("CREATE TABLE {t} (p int, c int, v text, PRIMARY KEY (p, c))"), &()).await.unwrap();
        let mut b = c.batch(BatchKind::Unlogged);
        for i in 0..1000 {
            b.add(&format!("INSERT INTO {t} (p, c, v) VALUES (?, ?, ?)"), &(1, i, "x".repeat(50))).await;
        }
        assert!(b.send().await.unwrap());
        let mut rows = c.query(&format!("SELECT c, v FROM {t} WHERE p = ?"), &(1,)).await.unwrap();
        let mut n = 0;
        while let Some(r) = rows.next().await.unwrap() {
            assert_eq!(r.get::<i32, _>(0).unwrap(), n);
            n += 1;
        }
        assert_eq!(n, 1000);
        let v: String = c.query_scalar(&format!("SELECT v FROM {t} WHERE p = ? AND c = ?"), &(1, 7)).await.unwrap();
        assert_eq!(v.len(), 50);
        assert!(c.execute(&format!("INSERT INTO {t} (p, c) VALUES (?, ?) IF NOT EXISTS"), &(2, 1)).await.unwrap());
        assert!(!c.execute(&format!("INSERT INTO {t} (p, c) VALUES (?, ?) IF NOT EXISTS"), &(2, 1)).await.unwrap());
        let e = c.execute("SELEC 1", &()).await.unwrap_err();
        assert!(e.as_db().is_some());
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
        c.close().unwrap();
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
    let (target, m) = (target.to_string(), mute.clone());
    std::thread::spawn(move || {
        let Ok((client, _)) = l.accept() else { return };
        let server = TcpStream::connect(target).unwrap();
        let (mut c2, mut s2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        std::thread::spawn(move || {
            let mut b = [0u8; 65536];
            while let Ok(n @ 1..) = c2.read(&mut b) {
                if s2.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });
        let (mut client, mut server) = (client, server);
        let mut b = [0u8; 65536];
        while let Ok(n @ 1..) = server.read(&mut b) {
            if !m.load(Ordering::SeqCst) && client.write_all(&b[..n]).is_err() {
                break;
            }
        }
    });
    (port, mute)
}

fn host_port(u: &str) -> String {
    let rest = u.split_once("://").map_or(u, |x| x.1);
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let addr = rest.split(['/', '?', ',']).next().unwrap();
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:9042") }
}

#[test]
fn a_cancelled_future_closes_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        // The server's reply never comes; a timeout drops the future while
        // it waits.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), c.ping()).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.ping().await, Err(Error::Closed)));
    });
}

#[test]
fn a_pool_per_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        for _ in 0..10 {
            let mut c = p.get().await.unwrap();
            c.ping().await.unwrap();
        }
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn cdc_stream() {
    let Some(u) = std::env::var("SCYLLA_URL").ok().filter(|u| !u.is_empty()) else {
        eprintln!("SCYLLA_URL not set; skipping");
        return;
    };
    use dbio_cassandra::cdc::{CdcOptions, ChangeKind, Event};
    kinetio::block_on(async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let rf = "{'class': 'SimpleStrategy', 'replication_factor': 1}";
        let tablets = format!(
            "CREATE KEYSPACE IF NOT EXISTS dbio_cdc WITH replication = {rf} AND tablets = {{'enabled': false}}"
        );
        if c.execute(&tablets, &()).await.is_err() {
            c.execute(&format!("CREATE KEYSPACE IF NOT EXISTS dbio_cdc WITH replication = {rf}"), &()).await.unwrap();
        }
        let t = format!("dbio_cdc.k_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).await.unwrap();
        c.execute(&format!("CREATE TABLE {t} (p int PRIMARY KEY, v text) WITH cdc = {{'enabled': true}}"), &())
            .await
            .unwrap();
        let mut o = CdcOptions::new(&[&t]);
        o.confidence_window(Duration::from_millis(300)).poll_interval(Duration::from_millis(50));
        let mut s = Conn::connect(&u).await.unwrap().cdc_stream(&o).await.unwrap();
        // A wait dropped part way: while it slept, the stream is as it was;
        // in the middle of a read, its connection is closed.
        assert!(kinetio::time::timeout(Duration::from_millis(100), s.next()).await.is_err());
        if s.is_closed() {
            assert!(s.next_timeout(Duration::from_millis(200)).await.is_err());
            s = Conn::connect(&u).await.unwrap().cdc_stream(&o).await.unwrap();
        }
        assert!(s.next_timeout(Duration::from_millis(200)).await.unwrap().is_none());
        c.execute(&format!("INSERT INTO {t} (p, v) VALUES (1, 'a')"), &()).await.unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let pos = loop {
            assert!(std::time::Instant::now() < deadline);
            match s.next_timeout(Duration::from_secs(5)).await.unwrap() {
                Some(Event::Change(ch)) => {
                    assert_eq!(ch.kind(), ChangeKind::Insert);
                    assert_eq!(ch.after().unwrap().get::<&str, _>("v").unwrap(), "a");
                }
                Some(Event::Commit(cm)) => break cm.position(),
                None => {}
            }
        };
        assert!(s.position().is_some());
        assert_eq!(pos.to_string().parse::<dbio_cassandra::cdc::CdcPosition>().unwrap(), pos);
        drop(s);
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
    });
}

#[test]
fn commitlog_stream() {
    let Some(dir) = std::env::var("CASSANDRA_CDC_DIR").ok().filter(|u| !u.is_empty()) else {
        eprintln!("CASSANDRA_CDC_DIR not set; skipping");
        return;
    };
    use dbio_cassandra::cdc::{CommitLogOptions, CommitLogPosition, LogEvent, Op};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let ks: String = c
            .query_scalar("SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'dbio_test'", &())
            .await
            .unwrap();
        let mut o = CommitLogOptions::new(&dir);
        o.tables(&[&format!("{ks}.*")]).poll_interval(Duration::from_millis(50));
        let mut s = Conn::connect(&u).await.unwrap().commitlog_stream(&o).await.unwrap();
        while s.next_timeout(Duration::from_millis(300)).await.unwrap().is_some() {}
        // A wait dropped part way leaves the stream as it was.
        assert!(kinetio::time::timeout(Duration::from_millis(100), s.next()).await.is_err());
        assert!(!s.is_closed());
        // A table made after the stream opened: its first mutation has the
        // stream read the schema again.
        let t = format!("klog_{}", std::process::id());
        c.execute(&format!("CREATE TABLE {t} (p int PRIMARY KEY, v text) WITH cdc = true"), &()).await.unwrap();
        c.execute(&format!("INSERT INTO {t} (p, v) VALUES (1, 'a')"), &()).await.unwrap();
        c.execute(&format!("DELETE FROM {t} WHERE p = 1"), &()).await.unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let mut ops = Vec::new();
        let mut pos: Option<CommitLogPosition> = None;
        while ops.len() < 2 || pos.is_none() {
            assert!(std::time::Instant::now() < deadline, "{ops:?}");
            match s.next_timeout(Duration::from_secs(5)).await.unwrap() {
                Some(LogEvent::Change(ch)) if ch.table().table == t => {
                    assert_eq!(ch.key::<i32>("p").unwrap(), 1);
                    if ch.op() == Op::Insert {
                        assert_eq!(ch.get::<&str>("v").unwrap(), "a");
                    }
                    ops.push(ch.op());
                    pos = None;
                }
                Some(LogEvent::Commit(cm)) if !ops.is_empty() => pos = Some(cm.position()),
                _ => {}
            }
        }
        assert_eq!(ops, [Op::Insert, Op::Delete]);
        assert_eq!(s.position(), pos);
        drop(s);
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
    });
}
