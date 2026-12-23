//! The kinetio API against a running server. Skipped unless NEO4J_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_neo4j::kinetio::{Conn, pool};
use dbio_neo4j::{Config, DbError, Error, PoolConfig};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("NEO4J_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("NEO4J_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

fn label() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("K{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn queries_batches_and_transactions() {
    run(|u| async move {
        let mut cfg: Config = u.parse().unwrap();
        cfg.fetch_size(100);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        let l = label();
        let s = c.execute(&format!("UNWIND range(1, 1000) AS i CREATE (:{l} {{i: i}})"), &()).await.unwrap();
        assert_eq!(s.nodes_created, 1000);
        let mut rows = c.query(&format!("MATCH (n:{l}) RETURN n.i ORDER BY n.i"), &()).await.unwrap();
        let mut n = 0;
        while let Some(r) = rows.next().await.unwrap() {
            n += 1;
            assert_eq!(r.get::<i64, _>(0).unwrap(), n);
        }
        assert_eq!(n, 1000);
        // Dropped part-way.
        let mut rows = c.query(&format!("MATCH (n:{l}) RETURN n.i"), &()).await.unwrap();
        rows.next().await.unwrap();
        let v: i64 = c.query_scalar("RETURN $v", &(("v", 7),)).await.unwrap();
        assert_eq!(v, 7);

        let mut tx = c.begin().await.unwrap();
        tx.execute(&format!("CREATE (:{l} {{i: 0}})"), &()).await.unwrap();
        tx.commit().await.unwrap();
        {
            let mut tx = c.begin().await.unwrap();
            tx.execute(&format!("CREATE (:{l} {{i: -1}})"), &()).await.unwrap();
        }
        let n: i64 = c.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &()).await.unwrap();
        assert_eq!(n, 1001);

        let mut runs = 0;
        let got = c
            .execute_write(async |tx| {
                runs += 1;
                if runs == 1 {
                    return Err(Error::Db(Box::new(DbError {
                        code: "Neo.TransientError.Transaction.DeadlockDetected".into(),
                        message: String::new(),
                        ..DbError::default()
                    })));
                }
                tx.query_scalar::<i64, _>(&format!("MATCH (n:{l}) RETURN count(n)"), &()).await
            })
            .await
            .unwrap();
        assert_eq!((runs, got), (2, 1001));
        let got: i64 = c.execute_read(async |tx| tx.query_scalar("RETURN 5", &()).await).await.unwrap();
        assert_eq!(got, 5);

        let e = c.execute("RETURN nope(", &()).await.unwrap_err();
        assert_eq!(e.code(), Some("Neo.ClientError.Statement.SyntaxError"));
        c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).await.unwrap();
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
    let addr = rest.split(['/', '?']).next().unwrap();
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:7687") }
}

#[test]
fn a_cancelled_future_closes_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        let l = label();
        let mut tx = c.begin().await.unwrap();
        tx.execute(&format!("CREATE (:{l})"), &()).await.unwrap();
        // The server's reply never comes; a timeout drops the future while
        // it waits, in a transaction.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), tx.execute("RETURN 1", &())).await;
        assert!(r.is_err());
        drop(tx);
        assert!(c.is_closed());
        assert!(matches!(c.ping().await, Err(Error::Closed)));
        drop(c);
        // The server rolled the transaction back.
        let mut c2 = Conn::connect(&u).await.unwrap();
        let n: i64 = c2.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &()).await.unwrap();
        assert_eq!(n, 0);
    });
}

#[test]
fn a_pool_per_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        for i in 0..10_i64 {
            let mut c = p.get().await.unwrap();
            let v: i64 = c.query_scalar("RETURN $i", &(("i", i),)).await.unwrap();
            assert_eq!(v, i);
        }
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn cluster_notifications_and_reauth() {
    run(|u| async move {
        let mut cl = dbio_neo4j::kinetio::Cluster::connect(&u.replacen("bolt", "neo4j", 1)).await.unwrap();
        let l = label();
        cl.execute_write("", async |tx| tx.execute(&format!("CREATE (:{l})"), &()).await).await.unwrap();
        let n: i64 = cl
            .execute_read("", async |tx| tx.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &()).await)
            .await
            .unwrap();
        assert_eq!(n, 1);
        let mut c = cl.acquire(dbio_neo4j::AccessMode::Write, "").await.unwrap();
        c.query("MATCH (a), (b) RETURN count(*) AS n", &()).await.unwrap().finish().await.unwrap();
        assert!(c.notifications().iter().any(|n| n.code.ends_with("CartesianProduct")));
        c.query("PROFILE RETURN 1", &()).await.unwrap().finish().await.unwrap();
        assert!(c.plan().is_some_and(|p| p.profile.is_some()));
        assert!(!c.route("").await.unwrap().writers.is_empty());
        if c.protocol_version() >= (5, 1) {
            // Same user again: the round trip, not a change of user.
            let pass = u.split_once(':').and_then(|(_, r)| r.split_once(':')).and_then(|(_, r)| r.split_once('@'));
            if let Some((pass, _)) = pass {
                let user = u.split("//").nth(1).and_then(|r| r.split(':').next()).unwrap_or("neo4j");
                c.reauth(user, pass).await.unwrap();
                c.ping().await.unwrap();
            }
        }
        cl.release(c);
    });
}

#[test]
fn poll_stream() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let l = format!("KPoll{}", std::process::id());
        c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).await.unwrap();
        let mut o = dbio_neo4j::PollOptions::nodes(&l, "seq");
        o.interval(std::time::Duration::from_millis(10));
        let mut s = Conn::connect(&u).await.unwrap().poll_stream(&o).await.unwrap();
        assert!(s.next_timeout(std::time::Duration::from_millis(50)).await.unwrap().is_none());
        c.execute(&format!("UNWIND range(0, 2) AS i CREATE (:{l} {{seq: i}})"), &()).await.unwrap();
        for i in 0..3 {
            let ch = s.next_timeout(std::time::Duration::from_secs(5)).await.unwrap().unwrap();
            assert!(ch.position().to_string().starts_with(&format!("[{i},")));
        }
        drop(s.next());
        assert!(s.next_timeout(std::time::Duration::from_millis(30)).await.unwrap().is_none());
        c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).await.unwrap();
    });
}
