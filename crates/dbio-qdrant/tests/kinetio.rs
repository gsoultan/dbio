//! The kinetio API against a running server. Skipped unless QDRANT_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_qdrant::kinetio::{Conn, pool};
use dbio_qdrant::{
    Batch, CollectionConfig, Condition, Config, Distance, Error, Filter, Fusion, GroupKey, Input, Point, PointId,
    PoolConfig, Prefetch, Query, QueryKind, Search, Value, VectorParams,
};
use std::time::Duration;

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl Fn(String) -> F) {
    if let Some(u) = std::env::var("QDRANT_URL").ok().filter(|u| !u.is_empty()) {
        kinetio::block_on(f(u));
    }
}

fn name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_k_{tag}_{nanos}")
}

#[test]
fn points_and_search() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        assert!(!c.health().await.unwrap().is_empty());
        let coll = name("docs");
        c.create_collection(&CollectionConfig {
            name: &coll,
            vectors: Some(VectorParams { size: 2, distance: Distance::Euclid, ..Default::default() }),
            ..Default::default()
        })
        .await
        .unwrap();
        let vectors: Vec<[f32; 2]> = (0..30).map(|i| [i as f32, 1.0]).collect();
        let mut batch = Batch::new();
        for (i, v) in vectors.iter().enumerate() {
            batch
                .add(&Point {
                    id: PointId::Num(i as u64),
                    vector: v,
                    payload: &[("n", Value::from(i as i64))],
                    ..Default::default()
                })
                .unwrap();
        }
        c.upsert_batch(&coll, &mut batch, true).await.unwrap();
        // Several upserts in flight at once.
        let more: Vec<Point> = (30..60)
            .map(|i| Point { id: PointId::Num(i as u64), vector: &vectors[i - 30], ..Default::default() })
            .collect();
        let batches: Vec<&[Point]> = more.chunks(3).collect();
        let mut k = 0;
        c.upsert_many(&coll, &batches, true, |i, r| {
            assert_eq!(i, k);
            assert!(r.unwrap().completed);
            k += 1;
        })
        .await
        .unwrap();
        assert_eq!(k, 10);
        assert_eq!(c.count(&coll, None, true).await.unwrap(), 60);
        c.delete(&coll, &(30..60).map(PointId::Num).collect::<Vec<_>>(), true).await.unwrap();
        let cond = [Condition::int("n", 7)];
        let filter = Filter { must_not: &cond, ..Default::default() };
        let mut hits = c
            .search(
                &coll,
                &Search {
                    vector: &[7.0, 1.0],
                    filter: Some(&filter),
                    limit: 2,
                    with_payload: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut ns = Vec::new();
        while let Some(h) = hits.next().unwrap() {
            ns.push(h.get::<i64>("n").unwrap());
        }
        ns.sort();
        assert_eq!(ns, [6, 8]);
        assert_eq!(c.count(&coll, Some(&filter), true).await.unwrap(), 29);
        let mut got = c.get(&coll, &[PointId::Num(3)], true).await.unwrap();
        assert_eq!(got.next().unwrap().unwrap().vectors.vector().unwrap().unwrap().dense().unwrap().len(), 2);
        assert!(c.collection(&name("missing")).await.unwrap_err().is_not_found());
        // The Query API: a fused prefetch, a batch, groups and an alias.
        let pre = [Prefetch {
            query: Some(QueryKind::Nearest(Input::Dense(&[7.0, 1.0]))),
            filter: Some(&filter),
            limit: 5,
            ..Default::default()
        }];
        let q = Query { prefetch: &pre, query: Some(QueryKind::Fusion(Fusion::Rrf)), limit: 2, ..Default::default() };
        let mut hits = c.query(&coll, &q).await.unwrap();
        let mut n = 0;
        while hits.next().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 2);
        let mut b = c.query_batch(&coll, &[q, q]).await.unwrap();
        assert!(b.next().unwrap().is_some() && b.next().unwrap().is_some() && b.next().unwrap().is_none());
        let q = Query { query: Some(QueryKind::Nearest(Input::Id(PointId::Num(3)))), limit: 3, ..Default::default() };
        let mut gs = c.query_groups(&coll, &q, "n", 1).await.unwrap();
        while let Some(g) = gs.next().unwrap() {
            assert!(matches!(g.key, GroupKey::Integer(_) | GroupKey::Unsigned(_)));
        }
        let alias = name("alias");
        c.create_alias(&alias, &coll).await.unwrap();
        assert_eq!(c.collection_aliases(&coll).await.unwrap().next().unwrap(), Some((alias.as_str(), coll.as_str())));
        c.delete_alias(&alias).await.unwrap();
        c.delete_collection(&coll).await.unwrap();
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
    if addr.contains(':') { addr.to_string() } else { format!("{addr}:6334") }
}

#[test]
fn a_cancelled_future_drops_its_connection() {
    run(|u| async move {
        let (port, mute) = silent_proxy(&host_port(&u));
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", port);
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        c.health().await.unwrap();
        // The response never comes; a timeout drops the future while it
        // waits.
        mute.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = kinetio::time::timeout(Duration::from_millis(100), c.health()).await;
        assert!(r.is_err());
        // The half-read connection is let go; the next call opens another.
        mute.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!c.is_closed());
        assert!(!c.health().await.unwrap().is_empty());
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
        let e = c.health().await.unwrap_err();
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
            c.health().await.unwrap();
        }
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let mut c = p.get().await.unwrap();
        assert!(!c.health().await.unwrap().is_empty());
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn poll_stream() {
    use dbio_qdrant::{FieldType, Op, PollOptions};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let coll = name("poll");
        c.create_collection(&CollectionConfig {
            name: &coll,
            vectors: Some(VectorParams { size: 2, ..Default::default() }),
            ..Default::default()
        })
        .await
        .unwrap();
        c.create_field_index(&coll, "t", FieldType::Float).await.unwrap();
        let put = |i: u64| [("t", Value::Float(i as f64 + 0.5)), ("gone", Value::Bool(i == 3))];
        let payloads: Vec<_> = (0..5).map(put).collect();
        let points: Vec<Point<'_>> = (0..5u64)
            .map(|i| Point {
                id: PointId::Num(i),
                vector: &[1.0, 0.5],
                payload: &payloads[i as usize],
                ..Default::default()
            })
            .collect();
        c.upsert(&coll, &points, true).await.unwrap();
        let mut o = PollOptions::new(&coll, "t");
        o.deleted("gone").from_beginning().batch(2).interval(Duration::from_millis(20));
        let mut s = c.poll_stream(&o).await.unwrap();
        for i in 0..5u64 {
            let ch = s.next().await.unwrap();
            assert_eq!(ch.point().id, PointId::Num(i));
            assert_eq!(ch.op(), if i == 3 { Op::Delete } else { Op::Insert });
            assert_eq!(ch.position().to_string(), format!("[{}.5,{i}]", i));
        }
        assert!(s.next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        let p = put(7);
        s.conn()
            .upsert(
                &coll,
                &[Point { id: PointId::Num(7), vector: &[1.0, 0.5], payload: &p, ..Default::default() }],
                true,
            )
            .await
            .unwrap();
        let ch = s.next_timeout(Duration::from_secs(5)).await.unwrap().unwrap();
        assert_eq!(ch.position().to_string(), "[7.5,7]");
        let mut c = s.into_conn();
        c.delete_collection(&coll).await.unwrap();
    });
}
