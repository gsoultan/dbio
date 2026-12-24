//! The kinetio API against a running cluster. Skipped unless ELASTIC_URL or
//! OPENSEARCH_URL is set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_elastic::kinetio::{Conn, pool};
use dbio_elastic::{Bulk, Config, Error, PoolConfig, Refresh};
use std::time::Duration;

fn urls() -> Vec<String> {
    ["ELASTIC_URL", "OPENSEARCH_URL"].iter().filter_map(|v| std::env::var(v).ok().filter(|u| !u.is_empty())).collect()
}

/// Runs `f` on a single-core kinetio runtime for each cluster configured.
fn run<F: std::future::Future<Output = ()>>(f: impl Fn(String) -> F) {
    for u in urls() {
        kinetio::block_on(f(u));
    }
}

fn index_name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_k{tag}_{nanos}")
}

#[test]
fn documents_search_and_sql() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        let ix = index_name("docs");
        c.create_index(&ix, r#"{"settings":{"number_of_replicas":0}}"#).await.unwrap();
        let mut bulk = Bulk::new();
        for i in 0..30 {
            bulk.index(&ix, &i.to_string(), &format!(r#"{{"n":{i}}}"#));
        }
        assert!(!c.bulk(&mut bulk, Refresh::WaitFor).await.unwrap().errors());
        assert_eq!(c.index(&ix, "x", r#"{"n":100}"#, Refresh::Yes).await.unwrap().result, "created");
        assert_eq!(c.get(&ix, "x").await.unwrap(), Some(r#"{"n":100}"#));
        assert_eq!(c.count(&ix, "").await.unwrap(), 31);
        let r = c.search(&ix, r#"{"query":{"range":{"n":{"gte":29}}},"sort":["n"]}"#).await.unwrap();
        assert_eq!(r.hits().map(|h| h.id).collect::<Vec<_>>(), ["29", "x"]);
        let mut s = c.scroll(&ix, r#"{"size":10}"#, Duration::from_secs(30)).await.unwrap();
        let mut seen = 0;
        while let Some(p) = s.next().await.unwrap() {
            seen += p.len();
        }
        assert_eq!(seen, 31);
        let n: i64 = c.query_scalar(&format!("SELECT COUNT(*) FROM {ix}"), &()).await.unwrap();
        assert_eq!(n, 31);
        let mut sum = 0;
        c.for_each(&format!("SELECT n FROM {ix}"), &(), |r| {
            sum += r.get::<i64, _>(0)?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(sum, 535);
        // Rows and a scroll dropped part-way: closed before the next request.
        let mut cfg: Config = u.parse().unwrap();
        cfg.fetch_size(5);
        let mut p = Conn::connect_config(&cfg).await.unwrap();
        let mut rows = p.query(&format!("SELECT n FROM {ix}"), &()).await.unwrap();
        rows.next().await.unwrap().unwrap();
        let mut s = p.scroll(&ix, r#"{"size":3}"#, Duration::from_secs(30)).await.unwrap();
        s.next().await.unwrap().unwrap();
        assert_eq!(p.count(&ix, "").await.unwrap(), 31);
        let e = c.delete(&ix, "nope", Refresh::No).await.unwrap_err();
        assert!(e.is_not_found());
        c.delete_index(&ix).await.unwrap();
        c.close().await.unwrap();
        p.close().await.unwrap();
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
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:9200") }
}

#[test]
fn a_cancelled_future_drops_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.clear_nodes().node("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.ping().await.unwrap();
        // The response never comes; a timeout drops the future while it
        // waits.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), c.count("", "")).await;
        assert!(r.is_err());
        // The half-read connection is let go; the next request opens
        // another.
        mute.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!c.is_closed());
        c.ping().await.unwrap();
        // An index pattern no other test touches: a count over every index
        // can meet one that a test running alongside has just deleted.
        assert_eq!(c.count("dbio_no_such_index_*", "").await.unwrap(), 0);
    });
}

#[test]
fn a_silent_server_hits_the_read_timeout() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.clear_nodes().node("127.0.0.1", port).read_timeout(Duration::from_millis(300));
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let start = std::time::Instant::now();
        // A HEAD is sent again on another connection, as it may be, and
        // times out again.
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
        let ix = index_name("pool");
        {
            let mut c = p.get().await.unwrap();
            c.create_index(&ix, r#"{"settings":{"number_of_replicas":0}}"#).await.unwrap();
            let mut bulk = Bulk::new();
            for i in 0..20 {
                bulk.index(&ix, &i.to_string(), "{}");
            }
            c.bulk(&mut bulk, Refresh::WaitFor).await.unwrap();
        }
        for _ in 0..10 {
            let mut c = p.get().await.unwrap();
            assert_eq!(c.count(&ix, "").await.unwrap(), 20);
            // A scroll left part-way: the pool clears it.
            let mut s = c.scroll(&ix, r#"{"size":5}"#, Duration::from_secs(30)).await.unwrap();
            s.next().await.unwrap();
        }
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let mut c = p.get().await.unwrap();
        let stats = c.request("GET", "/_nodes/stats/indices/search", "").await.unwrap();
        assert!(stats.contains("\"scroll_current\":0"), "the scrolls were not cleared");
        c.delete_index(&ix).await.unwrap();
        let mut cfg: Config = u.parse().unwrap();
        cfg.clear_nodes().node("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn point_in_time_mget_msearch_and_gzip() {
    run(|u| async move {
        let mut cfg: Config = u.parse().unwrap();
        cfg.compression(true);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let ix = index_name("pit");
        c.create_index(&ix, r#"{"settings":{"number_of_replicas":0,"number_of_shards":2}}"#).await.unwrap();
        let mut bulk = Bulk::new();
        for i in 0..64 {
            bulk.index(&ix, &i.to_string(), &format!(r#"{{"n":{i},"pad":"{}"}}"#, "z".repeat(64)));
        }
        assert!(!c.bulk(&mut bulk, Refresh::WaitFor).await.unwrap().errors());
        let mut p = c.pit_search(&ix, r#"{"size":9}"#, Duration::from_secs(30)).await.unwrap();
        let mut ids = std::collections::BTreeSet::new();
        while let Some(page) = p.next().await.unwrap() {
            ids.extend(page.hits().map(|h| h.id.to_owned()));
        }
        assert_eq!(ids.len(), 64);
        // One dropped after a page is closed before the next request.
        let mut p = c.pit_search(&ix, r#"{"size":9}"#, Duration::from_secs(30)).await.unwrap();
        p.next().await.unwrap().unwrap();
        let r = c.mget(&ix, &["1", "x"]).await.unwrap();
        assert_eq!(r.docs().map(|d| d.found).collect::<Vec<_>>(), [true, false]);
        let mut ms = dbio_elastic::MultiSearch::new();
        ms.add(&ix, r#"{"query":{"term":{"n":5}}}"#).add("dbio_no_such_index", "");
        let mut r = c.msearch(&mut ms).await.unwrap();
        assert_eq!(r.get(0).unwrap().hit(0).unwrap().id, "5");
        assert!(r.get(1).is_err());
        c.delete_index(&ix).await.unwrap();
        c.close().await.unwrap();
    });
}

#[test]
fn poll_stream() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let ix = index_name("poll");
        c.create_index(&ix, r#"{"mappings":{"properties":{"seq":{"type":"long"}}}}"#).await.unwrap();
        let mut o = dbio_elastic::PollOptions::new(&ix, "seq");
        o.interval(Duration::from_millis(10));
        let mut s = Conn::connect(&u).await.unwrap().poll_stream(&o).await.unwrap();
        assert!(s.next_timeout(Duration::from_millis(50)).await.unwrap().is_none());
        for i in 0..3 {
            c.index(&ix, &format!("d{i}"), &format!(r#"{{"seq":{i}}}"#), Refresh::WaitFor).await.unwrap();
        }
        for i in 0..3 {
            let ch = s.next_timeout(Duration::from_secs(5)).await.unwrap().unwrap();
            assert_eq!(ch.id(), format!("d{i}"));
        }
        // Dropped mid-wait, the stream's client goes with it.
        let fut = s.next();
        drop(fut);
        s.conn().delete_index(&ix).await.unwrap();
    });
}
