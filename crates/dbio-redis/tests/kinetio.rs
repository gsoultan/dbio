//! The kinetio API against a running server. Skipped unless REDIS_URL is
//! set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_redis::kinetio::{Conn, pool};
use dbio_redis::{Error, MessageKind, PoolConfig, Reply};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("REDIS_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

#[test]
fn commands_pipelines_transactions() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        assert_eq!(c.protocol(), 3);
        c.set("dbio:k:a", "x").await.unwrap();
        assert_eq!(c.get::<&str, _>("dbio:k:a").await.unwrap(), Some("x"));
        let big = vec![7u8; 1 << 20];
        c.set("dbio:k:big", &big[..]).await.unwrap();
        assert!(c.get::<&[u8], _>("dbio:k:big").await.unwrap() == Some(&big[..]));
        assert_eq!(c.incr("dbio:k:n", 2).await.unwrap(), 2);

        let mut p = c.pipeline().await.unwrap();
        for i in 0..500 {
            p.cmd(&("RPUSH", "dbio:k:list", i));
        }
        p.cmd(&("LRANGE", "dbio:k:list", 0, 2));
        let mut r = p.send().await.unwrap();
        for i in 0..500 {
            assert_eq!(r.next::<i64>().await.unwrap(), i + 1);
        }
        assert_eq!(r.next::<Vec<i64>>().await.unwrap(), vec![0, 1, 2]);
        drop(r);

        // Dropped part-read: the rest are read before the next command.
        let mut p = c.pipeline().await.unwrap();
        p.cmd(&("GET", "dbio:k:big")).cmd(&("GET", "dbio:k:big")).cmd(&("GET", "dbio:k:a"));
        let mut r = p.send().await.unwrap();
        r.next::<()>().await.unwrap();
        drop(r);
        assert_eq!(c.get::<i64, _>("dbio:k:n").await.unwrap(), Some(2));

        let mut t = c.transaction().await.unwrap();
        t.cmd(&("INCR", "dbio:k:n")).cmd(&("INCR", "dbio:k:n"));
        let mut r = t.send().await.unwrap();
        assert_eq!(r.next::<i64>().await.unwrap(), 3);
        assert_eq!(r.next::<i64>().await.unwrap(), 4);
        drop(r);
        let mut t = c.transaction().await.unwrap();
        t.cmd(&("INCR",));
        assert!(matches!(t.send().await, Err(Error::TxAborted(Some(_)))));

        let r: Reply = c.cmd(&("LRANGE", "dbio:k:list", 0, -1)).await.unwrap();
        assert_eq!(r.len(), 500);
        c.del(&("dbio:k:a", "dbio:k:big", "dbio:k:n", "dbio:k:list")).await.unwrap();
    });
}

#[test]
fn pubsub_and_dropped_subscriber() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let mut publisher = Conn::connect(&u).await.unwrap();
        {
            let mut s = c.subscriber().await.unwrap();
            s.subscribe(&("dbio:k:chan",)).await.unwrap();
            assert_eq!(s.recv().await.unwrap().kind, MessageKind::Subscribe);
            publisher.publish("dbio:k:chan", "hi").await.unwrap();
            let m = s.recv().await.unwrap();
            assert_eq!((m.kind, m.payload), (MessageKind::Message, &b"hi"[..]));
            assert!(s.recv_timeout(Duration::from_millis(20)).await.unwrap().is_none());
        }
        // Unsubscribed before the next command.
        c.ping().await.unwrap();
        assert_eq!(publisher.publish("dbio:k:chan", "nobody").await.unwrap(), 0);
    });
}

#[test]
fn cancelled_futures_close_the_connection() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let r = kinetio::time::timeout(Duration::from_millis(50), c.cmd::<(), _>(&("BLPOP", "dbio:k:never", 5))).await;
        assert!(r.is_err());
        assert!(matches!(c.ping().await, Err(Error::Closed)));
        assert!(c.is_closed());

        // The I/O timeout does the same from inside.
        let mut cfg: dbio_redis::Config = u.parse().unwrap();
        cfg.io_timeout(Some(Duration::from_millis(100)));
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let e = c.cmd::<(), _>(&("BLPOP", "dbio:k:never", 5)).await.unwrap_err();
        assert!(e.is_fatal());
        assert!(c.is_closed());
    });
}

#[test]
fn pool_on_one_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        let mut tasks = Vec::new();
        for i in 0..20i64 {
            let p = p.clone();
            tasks.push(kinetio::spawn(async move {
                let mut c = p.get().await.unwrap();
                let v: i64 = c.cmd(&("ECHO", i)).await.unwrap();
                assert_eq!(v, i);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        // Replies dropped unread and a dropped subscriber are settled
        // before the connection is lent again.
        {
            let mut c = p.get().await.unwrap();
            let mut pl = c.pipeline().await.unwrap();
            pl.cmd(&("PING",)).cmd(&("ECHO", "left"));
            let _r = pl.send().await.unwrap();
        }
        {
            let mut c = p.get().await.unwrap();
            let mut s = c.subscriber().await.unwrap();
            s.subscribe(&("dbio:k:pool-chan",)).await.unwrap();
        }
        for i in 0..4i64 {
            let mut c = p.get().await.unwrap();
            let v: i64 = c.cmd(&("ECHO", i)).await.unwrap();
            assert_eq!(v, i);
        }
    });
}

#[test]
fn cdc_streams() {
    use dbio_redis::cdc::{EntryOptions, Event, KeyspaceOptions, Op};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let k = "dbio:k:cdc";
        c.del(&(k,)).await.unwrap();
        let mut opts = EntryOptions::new(&[k]);
        opts.group("g", "c").create_group().block(Duration::from_millis(100));
        let mut s = Conn::connect(&u).await.unwrap().entry_stream(&opts).await.unwrap();
        for i in 0..3 {
            let _: &str = c.cmd(&("XADD", k, "*", "n", i)).await.unwrap();
        }
        let mut n = 0;
        while n < 3 {
            if let Event::Change(e) = s.next_timeout(Duration::from_secs(5)).await.unwrap().unwrap() {
                assert_eq!(e.field("n").and_then(|v| v.as_str()), Some(n.to_string().as_str()));
                n += 1;
            }
        }
        s.ack();
        while s.next_timeout(Duration::from_millis(150)).await.unwrap().is_some() {}
        let pending: Reply = c.cmd(&("XPENDING", k, "g")).await.unwrap();
        assert_eq!(pending.get(0).and_then(|p| p.as_i64()), Some(0));
        // A read dropped while the server blocks closes the stream: where
        // its exchange stood is unknown.
        assert!(kinetio::time::timeout(Duration::from_millis(30), s.next()).await.is_err());
        assert!(matches!(s.next_timeout(Duration::from_millis(50)).await, Err(Error::Closed)));
        assert!(s.is_closed());

        let mut ko = KeyspaceOptions::new();
        ko.pattern("dbio:k:cdc:ks").configure("KA");
        let mut ks = Conn::connect(&u).await.unwrap().keyspace_stream(&ko).await.unwrap();
        c.set("dbio:k:cdc:ks", 1).await.unwrap();
        c.del(&("dbio:k:cdc:ks",)).await.unwrap();
        let e = ks.next().await.unwrap();
        assert_eq!((e.event(), e.op()), ("set", Op::Update));
        let e = ks.next().await.unwrap();
        assert_eq!((e.event(), e.op()), ("del", Op::Delete));
        assert!(ks.next_timeout(Duration::from_millis(50)).await.unwrap().is_none());
        assert!(kinetio::time::timeout(Duration::from_millis(30), ks.next()).await.is_err());
        assert!(ks.next_timeout(Duration::from_millis(50)).await.is_err());
        c.del(&(k,)).await.unwrap();
    });
}
