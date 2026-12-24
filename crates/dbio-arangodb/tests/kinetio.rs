//! The kinetio API against a running server. Skipped unless ARANGO_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_arangodb::kinetio::{Conn, pool};
use dbio_arangodb::{CollectionOptions, Config, Error, PoolConfig, QueryOptions, WriteOptions};
use std::time::Duration;

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl Fn(String) -> F) {
    if let Some(u) = std::env::var("ARANGO_URL").ok().filter(|u| !u.is_empty()) {
        kinetio::block_on(f(u));
    }
}

fn db_name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_k{tag}_{nanos}")
}

#[test]
fn documents_and_queries() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        let db = db_name("docs");
        c.create_database(&db).await.unwrap();
        c.use_database(&db).await.unwrap();
        c.create_collection("n", &CollectionOptions::default()).await.unwrap();
        c.execute("FOR i IN 1..30 INSERT {_key: TO_STRING(i), i} INTO n", &()).await.unwrap();
        let m = c.create_document("n", r#"{"_key":"x","i":100}"#, &WriteOptions::default()).await.unwrap();
        assert_eq!(m.id, "n/x");
        assert!(c.read_document("n", "x").await.unwrap().json.contains("\"i\":100"));
        assert_eq!(c.query_scalar::<i64, _>("RETURN LENGTH(n)", &()).await.unwrap(), 31);
        let mut sum = 0;
        let n = c
            .for_each("FOR d IN n FILTER d.i <= @m RETURN d.i", &(("m", 30),), |r| {
                sum += r.get::<i64, _>(0)?;
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!((n, sum), (30, 465));
        // Many at once, a transaction, a view.
        let b = c.create_documents("n", r#"[{"_key":"y"},{"_key":"x"}]"#, &WriteOptions::default()).await.unwrap();
        assert_eq!(b.errors, 1);
        let st = c.import("n", "{\"_key\":\"z\"}\n", &dbio_arangodb::ImportOptions::default()).await.unwrap();
        assert_eq!(st.created, 1);
        let opts = dbio_arangodb::TransactionOptions { write: &["n"], ..Default::default() };
        c.begin_transaction(&opts).await.unwrap();
        c.execute("INSERT {_key: 't'} INTO n", &()).await.unwrap();
        c.abort().await.unwrap();
        c.begin_transaction(&opts).await.unwrap();
        c.execute("INSERT {_key: 't'} INTO n", &()).await.unwrap();
        c.commit().await.unwrap();
        assert_eq!(c.query_scalar::<i64, _>("RETURN LENGTH(n)", &()).await.unwrap(), 34);
        c.create_view("v", "arangosearch", "").await.unwrap();
        assert_eq!(c.views().await.unwrap().len(), 1);
        c.drop_view("v").await.unwrap();
        let gone = c.remove_documents("n", r#"["y","z","t"]"#, &WriteOptions::default()).await.unwrap();
        assert_eq!(gone.errors, 0);
        // Batches of 7, and a cursor left part-way: deleted before the next
        // request.
        let opts = QueryOptions { batch_size: 7, count: true, ..Default::default() };
        let mut cur = c.query_with("FOR d IN n RETURN d", &(), &opts).await.unwrap();
        assert_eq!(cur.count(), Some(31));
        let mut seen = 0;
        while let Some(r) = cur.next().await.unwrap() {
            assert!(r.get::<i64, _>("i").unwrap() > 0);
            seen += 1;
        }
        assert_eq!(seen, 31);
        let mut cur = c.query_with("FOR d IN n RETURN d", &(), &opts).await.unwrap();
        cur.next().await.unwrap().unwrap();
        assert!(c.remove_document("n", "nope", &WriteOptions::default()).await.unwrap_err().is_not_found());
        c.use_database("_system").await.unwrap();
        c.drop_database(&db).await.unwrap();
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
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:8529") }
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
        let r = kinetio::time::timeout(Duration::from_millis(100), c.query_scalar::<i64, _>("RETURN 1", &())).await;
        assert!(r.is_err());
        // The half-read connection is let go; the next request opens
        // another.
        mute.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!c.is_closed());
        c.ping().await.unwrap();
        assert_eq!(c.query_scalar::<i64, _>("RETURN 2", &()).await.unwrap(), 2);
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
        for _ in 0..10 {
            let mut c = p.get().await.unwrap();
            // A cursor left part-way: the pool deletes it.
            let opts = QueryOptions { batch_size: 2, ..Default::default() };
            let mut cur = c.query_with("FOR i IN 1..10 RETURN i", &(), &opts).await.unwrap();
            cur.next().await.unwrap();
        }
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let mut c = p.get().await.unwrap();
        assert_eq!(c.query_scalar::<i64, _>("RETURN 3", &()).await.unwrap(), 3);
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn poll_stream() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let db = db_name("poll");
        c.create_database(&db).await.unwrap();
        c.use_database(&db).await.unwrap();
        c.create_collection("ev", &CollectionOptions::default()).await.unwrap();
        let mut s = Conn::connect(&u).await.unwrap();
        s.use_database(&db).await.unwrap();
        let mut o = dbio_arangodb::PollOptions::new("ev", "seq");
        o.interval(std::time::Duration::from_millis(10));
        let mut s = s.poll_stream(&o).await.unwrap();
        assert!(s.next_timeout(std::time::Duration::from_millis(50)).await.unwrap().is_none());
        c.execute("FOR i IN 0..2 INSERT {_key: CONCAT('e', i), seq: i} INTO ev", &()).await.unwrap();
        for i in 0..3 {
            let ch = s.next_timeout(std::time::Duration::from_secs(5)).await.unwrap().unwrap();
            assert_eq!(ch.position().to_string(), format!("[{i},\"e{i}\"]"));
        }
        // A future dropped part way leaves the stream usable.
        drop(s.next());
        assert!(s.next_timeout(std::time::Duration::from_millis(30)).await.unwrap().is_none());
        drop(s);
        c.use_database("_system").await.unwrap();
        c.drop_database(&db).await.unwrap();
    });
}
