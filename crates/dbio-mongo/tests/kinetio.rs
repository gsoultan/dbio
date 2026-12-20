//! The kinetio API against a running server. Skipped unless MONGO_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_mongo::kinetio::{Conn, pool};
use dbio_mongo::{Config, Error, FindOptions, PoolConfig, arr, code, doc};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("MONGO_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

const DB: &str = "dbio_test";

fn coll_name() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("k_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn commands_cursors_and_writes() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        let name = coll_name();
        let mut t = c.collection(DB, &name);
        t.drop().await.unwrap();
        assert_eq!(t.insert_many((0..1000).map(|i| doc! { "_id": i, "s": "x".repeat(100) })).await.unwrap(), 1000);
        let opts = FindOptions { batch_size: 100, ..Default::default() };
        let mut cur = t.find_with(&doc! {}, &opts).await.unwrap();
        let mut n = 0;
        while let Some(d) = cur.next().await.unwrap() {
            assert_eq!(d.get::<i32>("_id").unwrap(), n);
            n += 1;
        }
        assert_eq!(n, 1000);
        drop(cur);
        // Dropped part-way: killed with the next request.
        let mut cur = t.find_with(&doc! {}, &opts).await.unwrap();
        let id = cur.id();
        assert!(cur.next().await.unwrap().is_some());
        drop(cur);
        assert_eq!(t.count(&doc! {}).await.unwrap(), 1000);
        let e = c.run_command(DB, &doc! { "getMore": id, "collection": name.as_str() }).await.unwrap_err();
        assert_eq!(e.code(), Some(code::CURSOR_NOT_FOUND));

        let mut t = c.collection(DB, &name);
        let r = t.update_many(&doc! { "_id": { "$lt": 10 } }, &doc! { "$set": { "s": "y" } }).await.unwrap();
        assert_eq!(r.modified, 10);
        let d = t.find_one(&doc! { "_id": 3 }).await.unwrap().unwrap();
        assert_eq!(d.get::<&str>("s").unwrap(), "y");
        let mut cur = t
            .aggregate(&arr![{ "$group": { "_id": "$s", "n": { "$sum": 1 } } }, { "$sort": { "n": 1 } }])
            .await
            .unwrap();
        let d = cur.next().await.unwrap().unwrap();
        assert_eq!((d.get::<&str>("_id").unwrap(), d.get::<i32>("n").unwrap()), ("y", 10));
        drop(cur);
        let e = t.insert_one(&doc! { "_id": 1 }).await.unwrap_err();
        assert!(e.is_duplicate_key());
        assert_eq!(t.delete_many(&doc! {}).await.unwrap(), 1000);
        t.drop().await.unwrap();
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

#[test]
fn a_cancelled_future_closes_its_connection() {
    run(|u| async move {
        let rest = u.split_once("://").map_or(u.as_str(), |x| x.1);
        let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
        let addr = rest.split(['/', '?']).next().unwrap();
        let addr = if addr.contains(':') { addr.to_string() } else { format!("{addr}:27017") };
        let (port, mute) = silent_proxy(&addr);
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
        cfg.host("127.0.0.1", 1).connect_timeout(Duration::from_secs(1));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn change_stream() {
    use dbio_mongo::watch::{ChangeStreamOptions, Op};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        if c.server_info().set_name.is_empty() && !c.server_info().is_mongos {
            return;
        }
        let name = coll_name();
        let mut o = ChangeStreamOptions::new();
        o.max_await_time(Duration::from_millis(100));
        let mut s = Conn::connect(&u).await.unwrap().watch(DB, &name, &o).await.unwrap();
        c.collection(DB, &name).insert_many((1..=3).map(|i| doc! { "_id": i })).await.unwrap();
        let mut ids = Vec::new();
        while ids.len() < 3 {
            let ev = s.next().await.unwrap().unwrap();
            assert_eq!(ev.op(), Some(Op::Insert));
            ids.push(ev.document_key().unwrap().get::<i32>("_id").unwrap());
        }
        assert_eq!(ids, [1, 2, 3]);
        assert!(s.next_timeout(Duration::from_millis(50)).await.unwrap().is_none());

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
        c.collection(DB, &name).drop().await.unwrap();
    });
}

#[test]
fn transactions_gridfs_and_compression() {
    run(|u| async move {
        let sep = if u.contains('?') { '&' } else { '?' };
        let mut c = Conn::connect(&format!("{u}{sep}compressors=snappy")).await.unwrap();
        assert!(c.server_info().compressor.is_some());
        let name = coll_name();
        c.collection(DB, &name).drop().await.unwrap();
        if !c.server_info().set_name.is_empty() {
            let mut tx = c.transaction().unwrap();
            tx.collection(DB, &name).insert_one(&doc! { "_id": 1 }).await.unwrap();
            tx.collection(DB, &name).insert_one(&doc! { "_id": 2 }).await.unwrap();
            assert_eq!(tx.collection(DB, &name).count(&doc! {}).await.unwrap(), 2);
            tx.commit().await.unwrap();
            let mut tx = c.transaction().unwrap();
            tx.collection(DB, &name).insert_one(&doc! { "_id": 3 }).await.unwrap();
            tx.abort().await.unwrap();
            {
                let mut tx = c.transaction().unwrap();
                tx.collection(DB, &name).insert_one(&doc! { "_id": 4 }).await.unwrap();
            }
            assert_eq!(c.collection(DB, &name).count(&doc! {}).await.unwrap(), 2);
            // A future dropped in a transaction closes the connection; the
            // server drops the transaction with it.
            let mut tx = c.transaction().unwrap();
            tx.collection(DB, &name).insert_one(&doc! { "_id": 5 }).await.unwrap();
            let r = kinetio::time::timeout(
                Duration::from_micros(1),
                tx.collection(DB, &name).insert_many((100..20_000).map(|i| doc! { "_id": i, "s": "x".repeat(50) })),
            )
            .await;
            assert!(r.is_err());
            drop(tx);
            assert!(c.is_closed());
            let mut c2 = Conn::connect(&u).await.unwrap();
            assert_eq!(c2.collection(DB, &name).count(&doc! {}).await.unwrap(), 2);
            c = c2;
        }
        let bucket = coll_name();
        let mut fs = c.gridfs(DB, &bucket).chunk_size(1024);
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let mut up = fs.open_upload("k").await.unwrap();
        for part in data.chunks(3333) {
            up.write(part).await.unwrap();
        }
        let id = up.finish().await.unwrap();
        let mut out = Vec::new();
        assert_eq!(fs.download(id, &mut out).await.unwrap(), Some(data.len() as u64));
        assert!(out == data);
        assert_eq!(fs.find_by_name("k", -1).await.unwrap(), Some(id));
        fs.drop().await.unwrap();
        c.collection(DB, &name).drop().await.unwrap();
    });
}
