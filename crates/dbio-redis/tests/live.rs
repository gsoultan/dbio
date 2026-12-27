//! Against a live server: REDIS_URL=redis://127.0.0.1:6379 cargo test -p dbio-redis.
//! Skipped when REDIS_URL is not set. Each test uses its own keys.

use dbio_redis::{Config, Conn, Error, Kind, MessageKind, Reply};
use std::collections::HashMap;
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("REDIS_URL").ok()
}

fn conn_with(extra: &str) -> Option<Conn> {
    let u = url()?;
    let sep = if u.contains('?') { '&' } else { '?' };
    let u = if extra.is_empty() { u } else { format!("{u}{sep}{extra}") };
    Some(Conn::connect(&u).unwrap())
}

fn conn() -> Option<Conn> {
    conn_with("")
}

#[test]
fn commands_and_types() {
    for proto in ["protocol=3", "protocol=2"] {
        let Some(mut c) = conn_with(proto) else { return };
        assert_eq!(c.protocol(), if proto.ends_with('3') { 3 } else { 2 });
        let k = format!("dbio:t:types:{proto}");
        c.del(&(&k, format!("{k}:h"), format!("{k}:n"), format!("{k}:z"))).unwrap();

        c.set(&k, "hello").unwrap();
        assert_eq!(c.get::<&str, _>(&k).unwrap(), Some("hello"));
        assert_eq!(c.get::<String, _>("dbio:t:no-such-key").unwrap(), None);
        assert_eq!(c.exists(&(&k, "dbio:t:no-such-key")).unwrap(), 1);
        assert!(c.expire(&k, Duration::from_secs(60)).unwrap());
        let ttl: i64 = c.cmd(&("PTTL", &k)).unwrap();
        assert!(ttl > 0 && ttl <= 60_000);

        assert_eq!(c.incr(format!("{k}:n").as_str(), 5).unwrap(), 5);
        assert_eq!(c.incr(format!("{k}:n").as_str(), -2).unwrap(), 3);
        let f: f64 = c.cmd(&("INCRBYFLOAT", format!("{k}:n"), 0.5)).unwrap();
        assert_eq!(f, 3.5);

        // A hash: a map in RESP3, a flat array in RESP2; both read as pairs.
        let n: i64 = c.cmd(&("HSET", format!("{k}:h"), "a", 1, "b", "two")).unwrap();
        assert_eq!(n, 2);
        let all: HashMap<String, String> = c.cmd(&("HGETALL", format!("{k}:h"))).unwrap();
        assert_eq!(all.get("b").map(String::as_str), Some("two"));
        let r: Reply = c.cmd(&("HGETALL", format!("{k}:h"))).unwrap();
        assert_eq!(r.kind(), if proto.ends_with('3') { Kind::Map } else { Kind::Array });
        assert_eq!(r.field("a").and_then(|v| v.as_i64()), Some(1));
        assert_eq!(r.pairs().count(), 2);

        // MGET of present and missing keys.
        let keys = [k.as_str(), "dbio:t:no-such-key"];
        let vals: Vec<Option<&str>> = c.cmd(&("MGET", &keys[..])).unwrap();
        assert_eq!(vals, vec![Some("hello"), None]);

        // A sorted set's scores: doubles in RESP3, strings in RESP2.
        let _: i64 = c.cmd(&("ZADD", format!("{k}:z"), 1.5, "x", 2.25, "y")).unwrap();
        let scored: Vec<(String, f64)> =
            c.cmd(&("ZRANGE", format!("{k}:z"), 0, -1, "WITHSCORES")).unwrap_or_else(|_| {
                // RESP2 sends a flat array.
                let flat: Vec<String> = c.cmd(&("ZRANGE", format!("{k}:z"), 0, -1, "WITHSCORES")).unwrap();
                flat.chunks(2).map(|p| (p[0].clone(), p[1].parse().unwrap())).collect()
            });
        assert_eq!(scored, vec![("x".into(), 1.5), ("y".into(), 2.25)]);

        // Binary-safe values.
        let bin: Vec<u8> = (0..=255u8).collect();
        c.set(&k, &bin[..]).unwrap();
        assert_eq!(c.get::<&[u8], _>(&k).unwrap(), Some(&bin[..]));

        // A server error leaves the connection usable.
        let e = c.cmd::<i64, _>(&("INCR", format!("{k}:h"))).unwrap_err();
        assert_eq!(e.kind(), Some("WRONGTYPE"));
        assert!(!e.is_fatal());
        let e = c.cmd::<(), _>(&("NO-SUCH-COMMAND",)).unwrap_err();
        assert_eq!(e.kind(), Some("ERR"));
        // A conversion error too.
        assert!(matches!(c.get::<i64, _>(&k), Err(Error::Conversion { .. })));
        c.ping().unwrap();
        assert_eq!(c.del(&(&k, format!("{k}:h"), format!("{k}:n"), format!("{k}:z"))).unwrap(), 4);
    }
}

#[test]
fn large_values() {
    let Some(mut c) = conn() else { return };
    for size in [100, 70_000, 300_000, 1 << 20, 3 << 20] {
        let v: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        c.set("dbio:t:large", &v[..]).unwrap();
        let got: Option<&[u8]> = c.get("dbio:t:large").unwrap();
        assert_eq!(got.map(<[u8]>::len), Some(size));
        assert!(got == Some(&v[..]));
        // Several large arguments in one command.
        let n: i64 = c
            .cmd(&("HSET", "dbio:t:large-h", "a", &v[..], "b", &v[..], "c", &v[..], "d", &v[..], "e", &v[..]))
            .unwrap();
        assert!(n >= 0);
        let r: Vec<Vec<u8>> = c.cmd(&("HMGET", "dbio:t:large-h", "a", "e")).unwrap();
        assert!(r.iter().all(|x| *x == v));
    }
    c.del(&("dbio:t:large", "dbio:t:large-h")).unwrap();
}

#[test]
fn pipelines() {
    let Some(mut c) = conn() else { return };
    let mut p = c.pipeline().unwrap();
    for i in 0..1000 {
        p.cmd(&("SET", format!("dbio:t:pipe:{i}"), i));
    }
    p.cmd(&("INCR", "dbio:t:pipe:7")).cmd(&("HGET", "dbio:t:pipe:7", "x")).cmd(&("GET", "dbio:t:pipe:7"));
    assert_eq!(p.len(), 1003);
    let mut r = p.send().unwrap();
    for _ in 0..1000 {
        r.next::<()>().unwrap();
    }
    assert_eq!(r.next::<i64>().unwrap(), 8);
    // An error reply in the middle: the rest still come.
    assert_eq!(r.next::<()>().unwrap_err().kind(), Some("WRONGTYPE"));
    assert_eq!(r.next::<&str>().unwrap(), "8");
    assert_eq!(r.remaining(), 0);
    assert!(r.next::<()>().is_err());
    drop(r);

    // Dropped part-read: the rest are read, the connection stays in step.
    let mut p = c.pipeline().unwrap();
    p.cmd(&("GET", "dbio:t:pipe:1")).cmd(&("GET", "dbio:t:pipe:2")).cmd(&("GET", "dbio:t:pipe:3"));
    let mut r = p.send().unwrap();
    assert_eq!(r.next::<i64>().unwrap(), 1);
    drop(r);
    assert_eq!(c.get::<i64, _>("dbio:t:pipe:4").unwrap(), Some(4));

    // Dropped unsent: nothing goes out.
    let mut p = c.pipeline().unwrap();
    p.cmd(&("SET", "dbio:t:pipe:unsent", 1));
    drop(p);
    assert_eq!(c.exists(&"dbio:t:pipe:unsent").unwrap(), 0);
    // Empty.
    let r = c.pipeline().unwrap().send().unwrap();
    assert_eq!(r.remaining(), 0);
    drop(r);

    let keys: Vec<String> = (0..1000).map(|i| format!("dbio:t:pipe:{i}")).collect();
    assert_eq!(c.del(&keys).unwrap(), 1000);
}

#[test]
fn transactions() {
    let Some(mut c) = conn() else { return };
    let Some(mut other) = conn() else { return };
    c.del(&("dbio:t:tx", "dbio:t:tx:h")).unwrap();
    let mut t = c.transaction().unwrap();
    t.cmd(&("SET", "dbio:t:tx", 1)).cmd(&("INCR", "dbio:t:tx")).cmd(&("GET", "dbio:t:tx"));
    let mut r = t.send().unwrap();
    r.next::<()>().unwrap();
    assert_eq!(r.next::<i64>().unwrap(), 2);
    assert_eq!(r.next::<&str>().unwrap(), "2");
    drop(r);

    // An error at run time fails that command only.
    c.set("dbio:t:tx:h", "x").unwrap();
    let mut t = c.transaction().unwrap();
    t.cmd(&("INCR", "dbio:t:tx")).cmd(&("HSET", "dbio:t:tx:h", "f", "v")).cmd(&("INCR", "dbio:t:tx"));
    let mut r = t.send().unwrap();
    assert_eq!(r.next::<i64>().unwrap(), 3);
    assert_eq!(r.next::<()>().unwrap_err().kind(), Some("WRONGTYPE"));
    assert_eq!(r.next::<i64>().unwrap(), 4);
    drop(r);

    // A command refused as it is queued: nothing runs.
    let mut t = c.transaction().unwrap();
    t.cmd(&("INCR", "dbio:t:tx")).cmd(&("SET", "dbio:t:tx"));
    match t.send() {
        Err(Error::TxAborted(Some(e))) => assert_eq!(e.kind, "ERR"),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("ran"),
    }
    assert_eq!(c.get::<i64, _>("dbio:t:tx").unwrap(), Some(4));

    // A watched key changed: nothing runs.
    c.cmd::<(), _>(&("WATCH", "dbio:t:tx")).unwrap();
    other.set("dbio:t:tx", 100).unwrap();
    let mut t = c.transaction().unwrap();
    t.cmd(&("INCR", "dbio:t:tx"));
    assert!(matches!(t.send(), Err(Error::TxAborted(None))));
    assert_eq!(c.get::<i64, _>("dbio:t:tx").unwrap(), Some(100));
    c.del(&("dbio:t:tx", "dbio:t:tx:h")).unwrap();
}

#[test]
fn pubsub() {
    for proto in ["protocol=3", "protocol=2"] {
        let Some(mut c) = conn_with(proto) else { return };
        let Some(mut publisher) = conn() else { return };
        let chan = format!("dbio:t:chan:{proto}");
        {
            let mut s = c.subscriber().unwrap();
            s.subscribe(&(&chan,)).unwrap();
            s.psubscribe(&("dbio:t:pat:*",)).unwrap();
            let m = s.recv().unwrap();
            assert_eq!((m.kind, m.channel, m.count), (MessageKind::Subscribe, chan.as_bytes(), 1));
            let m = s.recv().unwrap();
            assert_eq!((m.kind, m.count), (MessageKind::Subscribe, 2));

            assert_eq!(publisher.publish(&chan, "one").unwrap(), 1);
            publisher.publish("dbio:t:pat:x", "two").unwrap();
            let m = s.recv().unwrap();
            assert_eq!((m.kind, m.channel, m.payload), (MessageKind::Message, chan.as_bytes(), &b"one"[..]));
            let m = s.recv().unwrap();
            assert_eq!(m.kind, MessageKind::PMessage);
            assert_eq!(m.pattern, Some(&b"dbio:t:pat:*"[..]));
            assert_eq!((m.channel, m.payload), (&b"dbio:t:pat:x"[..], &b"two"[..]));

            // Nothing more: the wait runs out and the connection is fine.
            assert!(s.recv_timeout(Duration::from_millis(50)).unwrap().is_none());
            s.ping().unwrap();
            let m = s.recv().unwrap();
            assert_eq!(m.kind, MessageKind::Pong);

            s.unsubscribe(&(&chan,)).unwrap();
            let m = s.recv().unwrap();
            assert_eq!((m.kind, m.count), (MessageKind::Unsubscribe, 1));
            publisher.publish(&chan, "lost").unwrap();
            publisher.publish("dbio:t:pat:y", "three").unwrap();
            let m = s.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            assert_eq!(m.payload, b"three");
            // Dropped still subscribed to the pattern.
        }
        if proto.ends_with('3') {
            // Unsubscribed on drop: the connection works on.
            publisher.publish("dbio:t:pat:z", "after").unwrap();
            c.set("dbio:t:after-sub", 1).unwrap();
            assert_eq!(c.get::<i64, _>("dbio:t:after-sub").unwrap(), Some(1));
            assert_eq!(publisher.publish("dbio:t:pat:z", "nobody").unwrap(), 0);
            c.del(&"dbio:t:after-sub").unwrap();
        } else {
            // RESP2: closed.
            assert!(c.is_closed());
            assert!(matches!(c.ping(), Err(Error::Closed)));
        }
    }
}

#[test]
fn login_and_select() {
    let Some(u) = url() else { return };
    let Some(mut admin) = conn() else { return };
    admin.cmd::<(), _>(&("ACL", "SETUSER", "dbio_t_user", "on", ">s3cr%t", "~*", "+@all")).unwrap();
    for proto in [3, 2] {
        let mut cfg: Config = u.parse().unwrap();
        cfg.user("dbio_t_user").password("s3cr%t").db(3).client_name("dbio-test").protocol(proto);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let who: String = c.cmd(&("ACL", "WHOAMI")).unwrap();
        assert_eq!(who, "dbio_t_user");
        let name: String = c.cmd(&("CLIENT", "GETNAME")).unwrap();
        assert_eq!(name, "dbio-test");
        c.set("dbio:t:db3", proto as u16).unwrap();
        let mut cfg0: Config = u.parse().unwrap();
        cfg0.db(3);
        let mut c3 = Conn::connect_config(&cfg0).unwrap();
        assert_eq!(c3.get::<u16, _>("dbio:t:db3").unwrap(), Some(proto as u16));
        c3.del(&"dbio:t:db3").unwrap();
        if proto == 3 {
            assert!(!c.server_version().is_empty());
        }
        cfg.password("wrong");
        let e = Conn::connect_config(&cfg).unwrap_err();
        assert!(matches!(e.kind(), Some("WRONGPASS") | Some("ERR")), "{e}");
    }
    admin.cmd::<(), _>(&("ACL", "DELUSER", "dbio_t_user")).unwrap();
}

#[test]
fn timeouts_and_close() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.io_timeout(Some(Duration::from_millis(200)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    // A blocking command that outlasts the I/O timeout closes the connection.
    let e = c.cmd::<Option<Reply>, _>(&("BLPOP", "dbio:t:never", 2)).unwrap_err();
    assert!(e.is_fatal(), "{e}");
    assert!(c.is_closed());
    assert!(matches!(c.ping(), Err(Error::Closed)));

    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(c.check_conn());
    c.close().unwrap();

    // Nothing listening.
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(2)));
    assert!(Conn::connect_config(&cfg).is_err());
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_redis::pool(&u, dbio_redis::PoolConfig::default()).unwrap();
    std::thread::scope(|s| {
        for t in 0..4 {
            let pool = &pool;
            s.spawn(move || {
                for i in 0..100 {
                    let mut c = pool.get().unwrap();
                    let k = format!("dbio:t:pool:{t}");
                    assert_eq!(c.incr(k.as_str(), 1).unwrap(), i + 1);
                }
            });
        }
    });
    let mut c = pool.get().unwrap();
    assert_eq!(c.del(&("dbio:t:pool:0", "dbio:t:pool:1", "dbio:t:pool:2", "dbio:t:pool:3")).unwrap(), 4);
}

/// TLS against a server whose certificate a test CA signed:
/// REDIS_TLS_URL=rediss://localhost:6380?tls_ca=/path/to/ca.crt
#[cfg(feature = "tls")]
#[test]
fn tls() {
    let Ok(u) = std::env::var("REDIS_TLS_URL") else { return };
    let mut c = Conn::connect(&u).unwrap();
    c.set("dbio:t:tls", "over tls").unwrap();
    assert_eq!(c.get::<&str, _>("dbio:t:tls").unwrap(), Some("over tls"));
    let big = vec![9u8; 2 << 20];
    c.set("dbio:t:tls", &big[..]).unwrap();
    assert!(c.get::<&[u8], _>("dbio:t:tls").unwrap() == Some(&big[..]));
    c.del(&"dbio:t:tls").unwrap();
    // The test CA is not among the Mozilla roots.
    let plain = u.split('?').next().unwrap();
    assert!(Conn::connect(plain).is_err());
    // Unverified, it connects.
    let mut c = Conn::connect(&format!("{plain}?tls=insecure")).unwrap();
    c.ping().unwrap();
    #[cfg(feature = "kinetio")]
    kinetio::block_on(async {
        let mut c = dbio_redis::kinetio::Conn::connect(&u).await.unwrap();
        c.set("dbio:t:tls-k", &big[..]).await.unwrap();
        assert!(c.get::<&[u8], _>("dbio:t:tls-k").await.unwrap() == Some(&big[..]));
        c.del(&"dbio:t:tls-k").await.unwrap();
    });
}

#[test]
fn client_side_caching() {
    let Some(mut c) = conn() else { return };
    let Some(mut other) = conn() else { return };
    let k = format!("dbio:t:cache:{}", std::process::id());
    let h = format!("{k}:h");
    c.del(&(&k, &h)).unwrap();
    assert!(c.cached::<Option<i64>, _>(&("GET", &k)).is_err(), "caching off");
    c.enable_cache(100).unwrap();
    c.set(&k, 1).unwrap();
    assert_eq!(c.cached::<Option<i64>, _>(&("GET", &k)).unwrap(), Some(1));
    for _ in 0..10 {
        assert_eq!(c.cached::<Option<i64>, _>(&("GET", &k)).unwrap(), Some(1));
    }
    let s = c.cache_stats().unwrap();
    assert_eq!((s.hits, s.misses, s.entries), (10, 1, 1));
    // A write on this connection: its invalidation comes before its reply.
    c.set(&k, 2).unwrap();
    assert_eq!(c.cached::<Option<i64>, _>(&("GET", &k)).unwrap(), Some(2));
    // A write on another: the invalidation is read before the next hit.
    other.set(&k, 3).unwrap();
    let t = std::time::Instant::now();
    while c.cached::<Option<i64>, _>(&("GET", &k)).unwrap() != Some(3) {
        assert!(t.elapsed() < Duration::from_secs(2), "no invalidation");
    }
    // Several commands on one key, kept apart; a delete drops them all.
    other.cmd::<i64, _>(&("HSET", &h, "a", 1, "b", 2)).unwrap();
    let all: HashMap<String, i64> = c.cached(&("HGETALL", &h)).unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(c.cached::<Option<i64>, _>(&("HGET", &h, "a")).unwrap(), Some(1));
    assert_eq!(c.cached::<Option<i64>, _>(&("HGET", &h, "b")).unwrap(), Some(2));
    let before = c.cache_stats().unwrap().hits;
    assert_eq!(c.cached::<Option<i64>, _>(&("HGET", &h, "a")).unwrap(), Some(1));
    assert_eq!(c.cache_stats().unwrap().hits, before + 1);
    other.del(&h).unwrap();
    let t = std::time::Instant::now();
    while c.cached::<Option<i64>, _>(&("HGET", &h, "a")).unwrap().is_some() {
        assert!(t.elapsed() < Duration::from_secs(2), "no invalidation");
    }
    assert!(c.cached::<HashMap<String, i64>, _>(&("HGETALL", &h)).unwrap().is_empty());
    // Errors are not kept; commands with no key are refused.
    c.set(&k, "text").unwrap();
    assert!(c.cached::<Reply, _>(&("HGET", &k, "a")).is_err());
    assert!(c.cached::<Reply, _>(&("PING",)).is_err());
    // Plain commands go on as before, and the connection settles.
    assert_eq!(c.get::<String, _>(&k).unwrap().as_deref(), Some("text"));
    c.ping().unwrap();
    c.disable_cache().unwrap();
    assert!(c.cache_stats().is_none());
    // RESP2 has no pushes on the same connection.
    let Some(mut r2) = conn_with("protocol=2") else { return };
    assert!(r2.enable_cache(10).is_err());
    c.del(&(&k, &h)).unwrap();
}

#[test]
fn shared_connection_across_threads() {
    use dbio_redis::SharedConn;
    let Some(u) = url() else { return };
    let c = SharedConn::connect(&u).unwrap();
    let hits = "dbio:t:shared:hits";
    let _: i64 = c.cmd(&("DEL", hits)).unwrap();
    let _: () = c.cmd(&("SET", "dbio:t:shared:text", "abc")).unwrap();
    std::thread::scope(|s| {
        for t in 0..32 {
            let c = c.clone();
            s.spawn(move || {
                let mine = format!("dbio:t:shared:{t}");
                for i in 0..200 {
                    let _: i64 = c.cmd(&("INCR", hits)).unwrap();
                    // Each thread gets its own reply, not a neighbour's.
                    let _: () = c.cmd(&("SET", &mine, i)).unwrap();
                    let v: i64 = c.cmd(&("GET", &mine)).unwrap();
                    assert_eq!(v, i);
                    if i % 50 == 0 {
                        // An error goes to its command alone.
                        let e = c.cmd::<i64, _>(&("INCR", "dbio:t:shared:text")).unwrap_err();
                        assert!(matches!(e, Error::Server(_)), "{e}");
                    }
                }
                let _: i64 = c.cmd(&("DEL", &mine)).unwrap();
            });
        }
    });
    let n: i64 = c.cmd(&("GET", hits)).unwrap();
    assert_eq!(n, 32 * 200);
    assert!(!c.is_closed());
    let _: i64 = c.cmd(&("DEL", hits)).unwrap();
}

/// A connection with work left on it is settled before it is shared: its
/// replies are not taken for the first commands'.
#[test]
fn shared_connection_of_one_with_work_left() {
    use dbio_redis::SharedConn;
    let Some(mut c) = conn() else { return };
    {
        let mut sub = c.subscriber().unwrap();
        sub.subscribe(&["dbio:t:shared:channel"]).unwrap();
        // Its drop would have unsubscribed.
        std::mem::forget(sub);
    }
    let c = SharedConn::new(c);
    for i in 0..5 {
        assert_eq!(c.cmd::<String, _>(&("ECHO", i.to_string())).unwrap(), i.to_string());
    }
    let mut c = conn().unwrap();
    let mut p = c.pipeline().unwrap();
    for i in 0..5 {
        p.cmd(&("ECHO", format!("left {i}")));
    }
    let mut r = p.send().unwrap();
    assert_eq!(r.next::<String>().unwrap(), "left 0");
    drop(r);
    let c = SharedConn::new(c);
    for i in 0..5 {
        assert_eq!(c.cmd::<String, _>(&("ECHO", i.to_string())).unwrap(), i.to_string());
    }
}

#[test]
fn shared_connection_closed_under_its_threads() {
    use dbio_redis::SharedConn;
    let Some(u) = url() else { return };
    let c = SharedConn::connect(&u).unwrap();
    let id: i64 = c.cmd(&("CLIENT", "ID")).unwrap();
    let mut killer = conn().unwrap();
    std::thread::scope(|s| {
        let mut threads = Vec::new();
        for _ in 0..8 {
            let c = c.clone();
            threads.push(s.spawn(move || {
                let mut errors = 0;
                for _ in 0..2000 {
                    if c.cmd::<String, _>(&("PING",)).is_err() {
                        errors += 1;
                    }
                }
                errors
            }));
        }
        std::thread::sleep(Duration::from_millis(5));
        let _: i64 = killer.cmd(&("CLIENT", "KILL", "ID", id)).unwrap();
        // Every thread ends: none waits forever on the closed connection.
        let errors: i32 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        assert!(errors > 0);
    });
    assert!(c.is_closed());
    assert!(matches!(c.cmd::<String, _>(&("PING",)), Err(Error::Closed)));
}
