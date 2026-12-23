//! The kinetio API against a running server. Skipped unless WEAVIATE_URL
//! is set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_weaviate::kinetio::{Conn, pool};
use dbio_weaviate::{
    Aggregate, BackupState, Batch, Config, Error, GetRequest, Metrics, NearVector, Object, PoolConfig, Where,
};
use std::time::Duration;

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl Fn(String) -> F) {
    if let Some(u) = std::env::var("WEAVIATE_URL").ok().filter(|u| !u.is_empty()) {
        kinetio::block_on(f(u));
    }
}

fn class_name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("DbioK{tag}{nanos}")
}

#[test]
fn objects_and_search() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        c.ping().await.unwrap();
        let class = class_name("Docs");
        c.create_class(&format!(
            r#"{{"class":"{class}","vectorizer":"none","properties":[{{"name":"n","dataType":["int"]}}]}}"#
        ))
        .await
        .unwrap();
        let ids: Vec<String> = (1..=30).map(|i| format!("00000000-0000-0000-0000-{i:012}")).collect();
        let props: Vec<String> = (1..=30).map(|i| format!(r#"{{"n":{i}}}"#)).collect();
        let mut batch = Batch::new();
        for i in 0..30 {
            let v = [i as f32 + 1.0, 1.0];
            batch
                .add(&Object { class: &class, id: &ids[i], properties: &props[i], vector: &v, ..Default::default() })
                .unwrap();
        }
        assert_eq!(c.batch_create(&mut batch).await.unwrap().failed(), 0);
        assert_eq!(c.get(&class, &ids[3], "", false).await.unwrap().unwrap().id, ids[3]);
        assert_eq!(c.count(&class, None, "").await.unwrap(), 30);
        let f = Where::lte(&["n"], 10);
        assert_eq!(c.count(&class, Some(&f), "").await.unwrap(), 10);
        let req = GetRequest {
            class: &class,
            properties: &["n"],
            near_vector: Some(NearVector { vector: &[1.0, 1.0], ..Default::default() }),
            limit: 5,
            ..Default::default()
        };
        let mut hits = c.search(&req).await.unwrap();
        let mut sum = 0;
        while let Some(h) = hits.next().unwrap() {
            sum += h.get::<i64, _>("n").unwrap();
        }
        assert_eq!(sum, 15);
        // An aggregation, and a backup when the server has the module.
        let fields = [Metrics { property: "n", metrics: &["sum", "maximum"] }];
        let mut gs = c
            .aggregate(&Aggregate { class: &class, fields: &fields, filter: Some(&f), ..Default::default() })
            .await
            .unwrap();
        let mut g = gs.next().unwrap().unwrap();
        assert_eq!((g.count().unwrap(), g.number("n", "sum").unwrap()), (10, Some(55.0)));
        if c.meta().await.unwrap().modules.contains("backup-filesystem") {
            let id = format!("dbio-k-{}", class.to_lowercase());
            c.create_backup("filesystem", &id, &[&class], &[]).await.unwrap();
            let st = c.wait_backup("filesystem", &id, false, Duration::from_secs(60)).await.unwrap();
            assert_eq!(st.state, BackupState::Success);
        }
        c.delete_class(&class).await.unwrap();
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
        let r = kinetio::time::timeout(Duration::from_millis(100), c.meta()).await;
        assert!(r.is_err());
        // The half-read connection is let go; the next request opens
        // another.
        mute.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!c.is_closed());
        c.ping().await.unwrap();
        assert!(!c.meta().await.unwrap().version.is_empty());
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
            c.ping().await.unwrap();
        }
        kinetio::time::sleep(Duration::from_millis(1100)).await;
        let mut c = p.get().await.unwrap();
        assert!(!c.meta().await.unwrap().version.is_empty());
        let mut cfg: Config = u.parse().unwrap();
        cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(Conn::connect_config(&cfg).await.is_err());
    });
}

#[test]
fn grpc_search_and_batch() {
    run(|u| async move {
        use dbio_weaviate::{GrpcBatch, GrpcObject, GrpcSearch, Prop};
        let mut c = Conn::connect(&u).await.unwrap();
        let class = class_name("Grpc");
        c.create_class(&format!(
            r#"{{"class":"{class}","vectorizer":"none","properties":[{{"name":"n","dataType":["int"]}}]}}"#
        ))
        .await
        .unwrap();
        let mut g = dbio_weaviate::kinetio::GrpcConn::connect(&u).await.unwrap();
        let ids: Vec<String> = (0..10).map(|i| format!("00000000-0000-0000-0000-{i:012}")).collect();
        let mut batch = GrpcBatch::new();
        for (i, id) in ids.iter().enumerate() {
            let props = [("n", Prop::Int(i as i64))];
            let v = [1.0, i as f32];
            batch
                .add(&GrpcObject { collection: &class, id, properties: &props, vector: &v, ..Default::default() })
                .unwrap();
        }
        assert_eq!(g.batch(&mut batch).await.unwrap().failed(), 0);
        let s = GrpcSearch {
            collection: &class,
            near_vector: Some(NearVector { vector: &[1.0, 4.0], ..Default::default() }),
            limit: 3,
            ..Default::default()
        };
        let mut hits = g.search(&s).await.unwrap();
        assert_eq!(hits.next().unwrap().unwrap().get::<i64>("n").unwrap(), 4);
        // A future dropped mid-call lets its connection go; the next call
        // opens another.
        let r = kinetio::time::timeout(Duration::from_nanos(1), g.search(&s)).await;
        drop(r);
        assert_eq!(g.search(&s).await.unwrap().len(), 3);
        c.delete_class(&class).await.unwrap();
    });
}

#[test]
fn poll_stream() {
    use dbio_weaviate::poll::Op;
    use dbio_weaviate::{Object, PollOptions};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let class = class_name("Poll");
        c.create_class(&format!(
            r#"{{"class":"{class}","vectorizer":"none","invertedIndexConfig":{{"indexTimestamps":true}},"properties":[{{"name":"seq","dataType":["int"]}},{{"name":"gone","dataType":["boolean"]}}]}}"#
        ))
        .await
        .unwrap();
        for i in 0..5 {
            let p = format!(r#"{{"seq":{i},"gone":{}}}"#, i == 3);
            // Ids in order: objects made in the same millisecond come in
            // the order of their ids.
            let id = format!("00000000-0000-0000-0000-{i:012}");
            c.create(&Object { class: &class, id: &id, properties: &p, ..Default::default() }).await.unwrap();
        }
        let mut o = PollOptions::new(&class);
        o.created().properties(&["seq"]).deleted("gone").from_beginning().batch(2);
        o.interval(Duration::from_millis(20));
        let mut s = c.poll_stream(&o).await.unwrap();
        for i in 0..5i64 {
            let ch = s.next().await.unwrap();
            assert_eq!(ch.get::<i64, _>("seq").unwrap(), i);
            assert_eq!(ch.op(), if i == 3 { Op::Delete } else { Op::Insert });
        }
        assert!(s.next_timeout(Duration::from_millis(100)).await.unwrap().is_none());
        let p = r#"{"seq":7,"gone":false}"#;
        s.conn().create(&Object { class: &class, properties: p, ..Default::default() }).await.unwrap();
        let ch = s.next_timeout(Duration::from_secs(5)).await.unwrap().unwrap();
        assert_eq!(ch.get::<i64, _>("seq").unwrap(), 7);
        let mut c = s.into_conn();
        c.delete_class(&class).await.unwrap();
    });
}
