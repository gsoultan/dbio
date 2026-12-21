//! Once warm, commands, pipelines, transactions and pub/sub allocate
//! nothing. Counted with a global allocator; skipped unless REDIS_URL is set.

use dbio_redis::{Conn, MessageKind, Reply};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// Runs the body 10 times to warm up, then asserts 100 more allocate nothing.
macro_rules! count {
    ($what:expr, |$i:ident| $body:expr) => {{
        for $i in 0..10i64 {
            $body;
        }
        ALLOCS.store(0, Ordering::SeqCst);
        ON.store(true, Ordering::SeqCst);
        for $i in 0..100i64 {
            $body;
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "{}", $what);
    }};
}

struct Data {
    keys: Vec<String>,
    small: Vec<u8>,
    big: Vec<u8>,
    huge: Vec<u8>,
}

fn data() -> Data {
    Data {
        keys: (0..100).map(|i| format!("dbio:alloc:{}:{i}", std::process::id())).collect(),
        small: vec![b'v'; 64],
        big: vec![b'b'; 256 << 10],
        huge: vec![b'h'; 1 << 20],
    }
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    if let Some(u) = std::env::var("REDIS_CLUSTER_URL").ok().filter(|u| !u.is_empty()) {
        cluster_steady_state(&u);
    }
    let Some(url) = std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty()) else { return };
    let d = data();
    for proto in ["3", "2"] {
        let u = format!("{url}{}protocol={proto}", if url.contains('?') { '&' } else { '?' });
        let mut c = Conn::connect(&u).unwrap();
        let mut publisher = Conn::connect(&url).unwrap();
        let k = d.keys[0].as_str();
        let hash = d.keys[1].as_str();
        let mut args = vec!["HSET", hash];
        let fields: Vec<String> = (0..50).map(|i| format!("field{i}")).collect();
        for f in &fields {
            args.push(f);
            args.push("0123456789abcdef0123456789abcdef");
        }
        let _: i64 = c.cmd(&args).unwrap();

        count!(format!("set, resp{proto}"), |_i| c.set(k, &d.small[..]).unwrap());
        count!(format!("get, resp{proto}"), |_i| {
            let v: Option<&[u8]> = c.get(k).unwrap();
            assert_eq!(v.map(<[u8]>::len), Some(64));
        });
        count!(format!("incr, resp{proto}"), |i| {
            let v = c.incr(d.keys[2].as_str(), 1).unwrap();
            assert!(v > i);
        });
        count!(format!("set 256K, resp{proto}"), |_i| c.set(k, &d.big[..]).unwrap());
        count!(format!("set 1M, resp{proto}"), |_i| c.set(k, &d.huge[..]).unwrap());
        count!(format!("get 1M, resp{proto}"), |_i| {
            let v: Option<&[u8]> = c.get(k).unwrap();
            assert_eq!(v.map(<[u8]>::len), Some(1 << 20));
        });
        c.set(k, &d.small[..]).unwrap();
        // The read buffer, grown for the 1 MiB values, is given back after a
        // run of small replies: once, not in the steady state.
        for _ in 0..100 {
            c.ping().unwrap();
        }
        count!(format!("pipeline 100, resp{proto}"), |_i| {
            let mut p = c.pipeline().unwrap();
            for key in &d.keys[3..] {
                p.cmd(&("SET", key, &d.small[..]));
            }
            let mut r = p.send().unwrap();
            while r.remaining() > 0 {
                r.next::<()>().unwrap();
            }
        });
        count!(format!("mget 100, resp{proto}"), |_i| {
            let r: Reply = c.cmd(&("MGET", &d.keys[3..])).unwrap();
            let mut n = 0;
            for v in r.iter() {
                n += v.as_bytes().map_or(0, <[u8]>::len);
            }
            assert_eq!(n, 97 * 64);
        });
        count!(format!("hgetall 50, resp{proto}"), |_i| {
            let r: Reply = c.cmd(&("HGETALL", hash)).unwrap();
            let mut n = 0;
            for (f, v) in r.pairs() {
                let _: &str = f.to().unwrap();
                let _: &[u8] = v.to().unwrap();
                n += 1;
            }
            assert_eq!(n, 50);
        });
        count!(format!("transaction, resp{proto}"), |_i| {
            let mut t = c.transaction().unwrap();
            t.cmd(&("INCR", d.keys[2].as_str())).cmd(&("GET", k));
            let mut r = t.send().unwrap();
            let _: i64 = r.next().unwrap();
            let _: &[u8] = r.next().unwrap();
        });
        count!(format!("pipeline dropped part-read, resp{proto}"), |_i| {
            let mut p = c.pipeline().unwrap();
            p.cmd(&("GET", k)).cmd(&("GET", k)).cmd(&("GET", k));
            let mut r = p.send().unwrap();
            let _: &[u8] = r.next().unwrap();
        });
        c.del(&d.keys).unwrap();

        let chan = d.keys[4].as_str();
        let mut s = c.subscriber().unwrap();
        s.subscribe(&(chan,)).unwrap();
        assert_eq!(s.recv().unwrap().kind, MessageKind::Subscribe);
        count!(format!("pub/sub message, resp{proto}"), |_i| {
            assert_eq!(publisher.publish(chan, &d.small[..]).unwrap(), 1);
            let m = s.recv().unwrap();
            assert_eq!((m.kind, m.payload.len()), (MessageKind::Message, 64));
        });
        count!(format!("pub/sub wait timed out, resp{proto}"), |_i| {
            assert!(s.recv_timeout(Duration::from_millis(1)).unwrap().is_none());
        });
    }

    // Client-side caching: a hit is no round trip and no allocation.
    let mut c = Conn::connect(&url).unwrap();
    let k = d.keys[5].as_str();
    c.set(k, &d.small[..]).unwrap();
    c.enable_cache(100).unwrap();
    count!("cached hit", |_i| {
        let v: Option<&[u8]> = c.cached(&("GET", k)).unwrap();
        assert_eq!(v.map(<[u8]>::len), Some(64));
    });
    assert!(c.cache_stats().unwrap().hits >= 109);
    c.del(&(k,)).unwrap();

    // A connection shared by threads: queued, written, read and handed
    // over with nothing allocated.
    let shared = dbio_redis::SharedConn::connect(&url).unwrap();
    let k = d.keys[7].as_str();
    count!("shared connection", |_i| {
        let _: i64 = shared.cmd(&("INCR", k)).unwrap();
    });
    let _: i64 = shared.cmd(&("DEL", k)).unwrap();

    // A Redis Stack vector query, on a server with the search module.
    for proto in ["3", "2"] {
        let u = format!("{url}{}protocol={proto}", if url.contains('?') { '&' } else { '?' });
        let mut c = Conn::connect(&u).unwrap();
        let idx = format!("dbio:alloc:idx:{}", std::process::id());
        let prefix = format!("dbio:alloc:doc:{}:", std::process::id());
        let created = c.cmd::<(), _>(&(
            "FT.CREATE",
            idx.as_str(),
            "ON",
            "HASH",
            "PREFIX",
            1,
            prefix.as_str(),
            ("SCHEMA", "title", "TEXT", "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 2),
            ("DISTANCE_METRIC", "L2"),
        ));
        if created.is_err() {
            break;
        }
        let mut blob = Vec::new();
        for i in 0..10 {
            dbio_redis::search::vector_bytes(&[i as f32, 0.0], &mut blob);
            let key = format!("{prefix}{i}");
            c.cmd::<(), _>(&("HSET", key.as_str(), "title", "doc", "v", &blob[..])).unwrap();
        }
        let mut query = Vec::with_capacity(8);
        let fields = ["title", "dist"];
        while c.search(&dbio_redis::search::Search::new(&idx, "*").limit(0, 0)).unwrap().total() < 10 {
            std::thread::sleep(Duration::from_millis(5));
        }
        count!(format!("vector search, resp{proto}"), |i| {
            dbio_redis::search::vector_bytes(&[(i % 10) as f32, 0.1], &mut query);
            let params = [("vec", &query[..])];
            let q = dbio_redis::search::Search::new(&idx, "*=>[KNN 3 @v $vec AS dist]")
                .params(&params)
                .return_fields(&fields)
                .sort_by("dist", false)
                .dialect(2);
            let hits = c.search(&q).unwrap();
            let mut n = 0;
            for h in hits.iter() {
                assert!(h.id().starts_with(prefix.as_str()));
                assert!(h.get("dist").and_then(|d| d.as_f64()).is_some());
                n += 1;
            }
            assert_eq!(n, 3);
        });
        c.cmd::<(), _>(&("FT.DROPINDEX", idx.as_str(), "DD")).unwrap();
    }

    // A cluster's command, routed by its key's slot.
    if let Some(cu) = std::env::var("REDIS_CLUSTER_URL").ok().filter(|u| !u.is_empty()) {
        let mut cl = dbio_redis::Cluster::connect(&cu).unwrap();
        let keys: Vec<String> = (0..16).map(|i| format!("dbio:alloc:cl:{i}")).collect();
        for key in &keys {
            cl.set(key.as_str(), &d.small[..]).unwrap();
        }
        count!("cluster get", |i| {
            let v: Option<&[u8]> = cl.get(keys[i as usize % 16].as_str()).unwrap();
            assert_eq!(v.map(<[u8]>::len), Some(64));
        });
        count!("cluster set", |i| cl.set(keys[i as usize % 16].as_str(), &d.small[..]).unwrap());
        for key in &keys {
            cl.cmd::<i64, _>(&("DEL", key.as_str())).unwrap();
        }
    }

    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url, &d);
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str, d: &Data) {
    use dbio_redis::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect(url).await.unwrap();
        let mut publisher = Conn::connect(url).await.unwrap();
        let k = d.keys[0].as_str();
        count!("kinetio set", |_i| c.set(k, &d.small[..]).await.unwrap());
        count!("kinetio get", |_i| {
            let v: Option<&[u8]> = c.get(k).await.unwrap();
            assert_eq!(v.map(<[u8]>::len), Some(64));
        });
        count!("kinetio set 1M", |_i| c.set(k, &d.huge[..]).await.unwrap());
        count!("kinetio get 1M", |_i| {
            let v: Option<&[u8]> = c.get(k).await.unwrap();
            assert_eq!(v.map(<[u8]>::len), Some(1 << 20));
        });
        c.set(k, &d.small[..]).await.unwrap();
        // The read buffer, grown for the 1 MiB values, is given back after a
        // run of small replies: once, not in the steady state.
        for _ in 0..100 {
            c.ping().await.unwrap();
        }
        count!("kinetio pipeline 100", |_i| {
            let mut p = c.pipeline().await.unwrap();
            for key in &d.keys[3..] {
                p.cmd(&("SET", key, &d.small[..]));
            }
            let mut r = p.send().await.unwrap();
            while r.remaining() > 0 {
                r.next::<()>().await.unwrap();
            }
        });
        count!("kinetio pipeline dropped part-read", |_i| {
            let mut p = c.pipeline().await.unwrap();
            p.cmd(&("GET", k)).cmd(&("GET", k));
            let mut r = p.send().await.unwrap();
            let _: &[u8] = r.next().await.unwrap();
        });
        count!("kinetio transaction", |_i| {
            let mut t = c.transaction().await.unwrap();
            t.cmd(&("INCR", d.keys[2].as_str())).cmd(&("GET", k));
            let mut r = t.send().await.unwrap();
            let _: i64 = r.next().await.unwrap();
            let _: &[u8] = r.next().await.unwrap();
        });
        count!("kinetio mget 100", |_i| {
            let r: dbio_redis::Reply = c.cmd(&("MGET", &d.keys[3..])).await.unwrap();
            assert_eq!(r.len(), 97);
        });
        c.del(&d.keys).await.unwrap();
        let chan = d.keys[4].as_str();
        let mut s = c.subscriber().await.unwrap();
        s.subscribe(&(chan,)).await.unwrap();
        assert_eq!(s.recv().await.unwrap().kind, MessageKind::Subscribe);
        let shared = dbio_redis::kinetio::SharedConn::connect(url).await.unwrap();
        let n = d.keys[6].as_str();
        count!("kinetio shared connection", |_i| {
            let _: i64 = shared.cmd(&("INCR", n)).await.unwrap();
        });
        let _: i64 = shared.cmd(&("DEL", n)).await.unwrap();
        count!("kinetio pub/sub message", |_i| {
            assert_eq!(publisher.publish(chan, &d.small[..]).await.unwrap(), 1);
            let m = s.recv().await.unwrap();
            assert_eq!(m.payload.len(), 64);
        });
    });
}

/// A cluster: commands routed by slot, reads from replicas, and pipelines
/// across nodes.
fn cluster_steady_state(url: &str) {
    let d = data();
    for replicas in [false, true] {
        let mut cfg: dbio_redis::Config = url.parse().unwrap();
        cfg.replica_reads(replicas);
        let mut c = dbio_redis::Cluster::connect_config(&cfg).unwrap();
        for k in &d.keys {
            c.set(k.as_str(), &d.small[..]).unwrap();
        }
        for (h, p) in c.masters() {
            let _: i64 = c.conn_to(&h, p).unwrap().cmd(&("WAIT", 1, 2000)).unwrap();
        }
        count!("cluster GET", |i| {
            let v: Option<&[u8]> = c.get(d.keys[i as usize % 100].as_str()).unwrap();
            assert_eq!(v.map(|v| v.len()), Some(64));
        });
        count!("cluster pipeline", |_i| {
            let mut p = c.pipeline();
            for k in &d.keys {
                p.cmd(&("GET", k.as_str()));
            }
            p.cmd(&("SET", d.keys[0].as_str(), &d.small[..]));
            let mut r = p.send().unwrap();
            for _ in 0..100 {
                let v: Option<&[u8]> = r.next().unwrap();
                assert_eq!(v.map(|v| v.len()), Some(64));
            }
            r.next::<()>().unwrap();
        });
        for k in &d.keys {
            c.cmd::<i64, _>(&("DEL", k.as_str())).unwrap();
        }
    }
}
