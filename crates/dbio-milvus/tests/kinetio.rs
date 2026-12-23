//! The kinetio API against a running server. Skipped unless MILVUS_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_milvus::kinetio::{Conn, pool};
use dbio_milvus::{
    CollectionOptions, Column, Config, ConsistencyLevel, DataType, Error, Field, HybridSearch, Id, Index, PoolConfig,
    Query, QueryIterator, Ranker, Schema, Search, SearchIterator,
};
use std::time::Duration;

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl Fn(String) -> F) {
    if let Some(u) = std::env::var("MILVUS_URL").ok().filter(|u| !u.is_empty()) {
        kinetio::block_on(f(u));
    }
}

fn name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_k_{tag}_{nanos}")
}

#[test]
fn insert_and_search() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        assert!(!c.version().await.unwrap().is_empty());
        let coll = name("docs");
        let fields = [
            Field { name: "id", data_type: DataType::INT64, primary_key: true, ..Default::default() },
            Field { name: "n", data_type: DataType::INT64, ..Default::default() },
            Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
        ];
        let opts = CollectionOptions { consistency: ConsistencyLevel::STRONG, ..Default::default() };
        c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &opts).await.unwrap();
        c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).await.unwrap();
        // Loading waits with kinetio's timer, not the thread's.
        c.load_collection(&coll).await.unwrap();
        let ids: Vec<i64> = (0..30).collect();
        let flat: Vec<f32> = (0..30).flat_map(|i| [i as f32, 1.0]).collect();
        let m = c
            .insert(
                &coll,
                "",
                &[Column::int64("id", &ids), Column::int64("n", &ids), Column::float_vector("v", 2, &flat)],
            )
            .await
            .unwrap();
        assert_eq!(m.count, 30);
        let q: &[f32] = &[7.0, 1.0];
        let mut hits = c
            .search(
                &coll,
                &Search { vectors: &[q], limit: 2, filter: "n != 7", output_fields: &["n"], ..Default::default() },
            )
            .await
            .unwrap();
        let mut ns = Vec::new();
        while let Some(h) = hits.next() {
            assert!(matches!(h.id, Id::Int(_)));
            ns.push(h.fields.get::<i64>("n").unwrap());
        }
        ns.sort();
        assert_eq!(ns, [6, 8]);
        let rs = c.query(&coll, &Query { output_fields: &["count(*)"], ..Default::default() }).await.unwrap();
        assert_eq!(rs.row(0).get::<i64>("count(*)").unwrap(), 30);
        assert!(c.describe_collection(&name("missing")).await.unwrap_err().is_not_found());
        // Iterators, a hybrid search over one field twice, and an alias.
        let mut it = QueryIterator::new("id", 7);
        let mut all = Vec::new();
        while let Some(page) =
            c.query_next(&coll, &Query { filter: "n >= 3", ..Default::default() }, &mut it).await.unwrap()
        {
            for i in 0..page.len() {
                all.push(page.row(i).get::<i64>("id").unwrap());
            }
        }
        assert_eq!(all, (3..30).collect::<Vec<i64>>());
        let mut it = SearchIterator::new(4).limit(10);
        let s = Search { vectors: &[q], limit: 1, ..Default::default() };
        let mut n = 0;
        while let Some(h) = c.search_next(&coll, &s, &mut it).await.unwrap() {
            n += h.len();
        }
        assert_eq!(n, 10);
        let reqs = [s, Search { vectors: &[q], limit: 3, filter: "n > 7", ..Default::default() }];
        let h = HybridSearch { requests: &reqs, ranker: Ranker::Weighted(&[1.0, 1.0]), limit: 3, ..Default::default() };
        assert_eq!(c.hybrid_search(&coll, &h).await.unwrap().len(), 3);
        let alias = name("alias");
        c.create_alias(&coll, &alias).await.unwrap();
        assert_eq!(c.describe_alias(&alias).await.unwrap(), coll);
        c.drop_alias(&alias).await.unwrap();
        c.drop_collection(&coll).await.unwrap();
        c.close();
        assert!(c.is_closed());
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
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:19530") }
}

#[test]
fn a_cancelled_future_drops_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.version().await.unwrap();
        // The response never comes; a timeout drops the future while it
        // waits.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), c.version()).await;
        assert!(r.is_err());
        // The half-read connection is let go; the next call opens another.
        mute.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!c.is_closed());
        assert!(!c.version().await.unwrap().is_empty());
        let mut names = c.collections().await.unwrap();
        while names.next().unwrap().is_some() {}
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
        let e = c.version().await.unwrap_err();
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
            c.version().await.unwrap();
        }
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let mut c = p.get().await.unwrap();
        assert!(!c.version().await.unwrap().is_empty());
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn poll_stream() {
    use dbio_milvus::{CollectionOptions, Column, ConsistencyLevel, DataType, Field, Index, Op, PollOptions, Schema};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let coll = name("poll");
        let fields = [
            Field { name: "id", data_type: DataType::VARCHAR, primary_key: true, max_length: 8, ..Default::default() },
            Field { name: "gone", data_type: DataType::BOOL, ..Default::default() },
            Field { name: "v", data_type: DataType::FLOAT_VECTOR, dim: 2, ..Default::default() },
        ];
        let strong = CollectionOptions { shards: 1, consistency: ConsistencyLevel::STRONG, properties: &[] };
        c.create_collection(&Schema { name: &coll, fields: &fields, ..Default::default() }, &strong).await.unwrap();
        c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).await.unwrap();
        c.load_collection(&coll).await.unwrap();
        let v = [1.0f32, 0.5].repeat(5);
        let cols = [
            Column::varchar("id", &["a", "b", "c", "d", "e"]),
            Column::bool("gone", &[false, false, false, true, false]),
            Column::float_vector("v", 2, &v),
        ];
        c.insert(&coll, "", &cols).await.unwrap();
        let mut o = PollOptions::new(&coll, "id");
        o.deleted("gone").from_beginning().batch(2).interval(Duration::from_millis(20));
        let mut s = c.poll_stream(&o).await.unwrap();
        let mut seen = String::new();
        while seen.len() < 5 {
            let ch = s.next().await.unwrap();
            for i in 0..ch.len() {
                let id: &str = ch.row(i).get("id").unwrap();
                assert_eq!(ch.op(i).unwrap(), if id == "d" { Op::Delete } else { Op::Insert });
                assert_eq!(ch.position(i).unwrap().to_string(), format!("[\"{id}\"]"));
                seen.push_str(id);
            }
        }
        assert_eq!(seen, "abcde");
        assert!(s.next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        let mut c = s.into_conn();
        c.drop_collection(&coll).await.unwrap();
    });
}
