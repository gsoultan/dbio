//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless NEO4J_URL is set.

use dbio_neo4j::{Config, Conn, List, Node, Row};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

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

/// Runs `f` a few times to warm up, then counts what 100 more runs allocate.
fn allocs(mut f: impl FnMut(i64)) -> u64 {
    for i in 0..10 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 0..100 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

fn read(r: &Row<'_>) -> (i64, usize, f64, usize) {
    let n: Node = r.get(0).unwrap();
    let tags: List = n.get("tags").unwrap();
    (n.get("id").unwrap(), n.get::<&str>("name").unwrap().len(), n.get("amount").unwrap(), tags.len())
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("NEO4J_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut cfg: Config = url.parse().unwrap();
    cfg.fetch_size(300);
    steady_state(&cfg);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
}

fn steady_state(cfg: &Config) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let l = format!("Alloc{}", std::process::id());
    c.execute(&format!("MATCH (n:{l}) DETACH DELETE n"), &()).unwrap();
    c.execute(
        &format!(
            "UNWIND range(0, 999) AS i CREATE (:{l} {{id: i, name: 'customer', amount: i * 1.5, tags: ['a', 'b']}})"
        ),
        &(),
    )
    .unwrap();
    c.execute(&format!("CREATE INDEX alloc_{l} IF NOT EXISTS FOR (n:{l}) ON (n.id)"), &()).unwrap();
    c.execute("CALL db.awaitIndexes()", &()).unwrap();

    let one = format!("MATCH (n:{l} {{id: $id}}) RETURN n");
    let n = allocs(|i| {
        let mut rows = c.query(&one, &(("id", i),)).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!(read(&r).0, i);
    });
    assert_eq!(n, 0, "a node by its key");

    let all = format!("MATCH (n:{l}) RETURN n");
    let n = allocs(|_| {
        let mut rows = c.query(&all, &()).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            read(&r);
            k += 1;
        }
        assert_eq!(k, 1000);
    });
    assert_eq!(n, 0, "1000 nodes over 4 batches");

    let n = allocs(|_| {
        let mut rows = c.query(&all, &()).unwrap();
        for _ in 0..500 {
            read(&rows.next().unwrap().unwrap());
        }
    });
    assert_eq!(n, 0, "records dropped part-way");

    let up = format!("MATCH (n:{l} {{id: $id}}) SET n.name = $name, n.amount = $amount");
    let n = allocs(|i| {
        let s = c.execute(&up, &(("id", i), ("name", "updated"), ("amount", 2.5))).unwrap();
        assert_eq!(s.properties_set, 2);
    });
    assert_eq!(n, 0, "update");

    let scalar = format!("MATCH (n:{l} {{id: $id}}) RETURN n.id");
    let n = allocs(|i| {
        let v: i64 = c.query_scalar(&scalar, &(("id", i),)).unwrap();
        assert_eq!(v, i);
    });
    assert_eq!(n, 0, "query_scalar");

    let n = allocs(|i| {
        let mut tx = c.begin().unwrap();
        tx.execute(&up, &(("id", i), ("name", "tx"), ("amount", 1.0))).unwrap();
        let v: i64 = tx.query_scalar(&scalar, &(("id", i),)).unwrap();
        assert_eq!(v, i);
        tx.commit().unwrap();
    });
    assert_eq!(n, 0, "a transaction of two queries");

    let n = allocs(|i| {
        let mut tx = c.begin().unwrap();
        tx.execute(&up, &(("id", i), ("name", "tx"), ("amount", 1.0))).unwrap();
        drop(tx);
    });
    assert_eq!(n, 0, "a transaction dropped");

    let n = allocs(|i| {
        let v = c.execute_write(|tx| tx.query_scalar::<i64, _>(&scalar, &(("id", i),))).unwrap();
        assert_eq!(v, i);
    });
    assert_eq!(n, 0, "execute_write");

    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");

    let mut seed = cfg.clone();
    seed.fetch_size(300);
    let mut cl = dbio_neo4j::Cluster::connect_config(&seed).unwrap();
    let n = allocs(|i| {
        let v = cl.execute_write("", |tx| tx.query_scalar::<i64, _>(&scalar, &(("id", i),))).unwrap();
        assert_eq!(v, i);
        let v = cl.execute_read("", |tx| tx.query_scalar::<i64, _>(&scalar, &(("id", i),))).unwrap();
        assert_eq!(v, i);
    });
    assert_eq!(n, 0, "a cluster's execute_write and execute_read");

    // A poll stream over the 1000 nodes (110 runs of 5): a poll each other
    // run.
    let mut o = dbio_neo4j::PollOptions::nodes(&l, "id");
    o.from_beginning().batch(10);
    let mut s = Conn::connect_config(cfg).unwrap().poll_stream(&o).unwrap();
    let mut pos = String::with_capacity(64);
    let n = allocs(|_| {
        for _ in 0..5 {
            let ch = s.next().unwrap();
            pos.clear();
            ch.write_position(&mut pos).unwrap();
            assert!(matches!(ch.entity().unwrap(), dbio_neo4j::Value::Struct(_)));
        }
    });
    assert_eq!(n, 0, "poll stream");
    drop(s);

    c.execute(&format!("DROP INDEX alloc_{l} IF EXISTS"), &()).unwrap();
    c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).unwrap();
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config) {
    use dbio_neo4j::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        let l = format!("KAlloc{}", std::process::id());
        c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).await.unwrap();
        c.execute(
            &format!(
                "UNWIND range(0, 999) AS i CREATE (:{l} {{id: i, name: 'customer', amount: i * 1.5, tags: ['a', 'b']}})"
            ),
            &(),
        )
        .await
        .unwrap();
        let one = format!("MATCH (n:{l}) WHERE n.id = $id RETURN n");
        let all = format!("MATCH (n:{l}) RETURN n");
        let up = format!("MATCH (n:{l}) WHERE n.id = $id SET n.amount = $amount");
        let scalar = format!("MATCH (n:{l}) WHERE n.id = $id RETURN n.id");
        let mut cl = dbio_neo4j::kinetio::Cluster::connect_config(cfg).await.unwrap();
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..20 {
                let mut rows = c.query(&one, &(("id", i),)).await.unwrap();
                assert_eq!(read(&rows.next().await.unwrap().unwrap()).0, i);
                c.execute(&up, &(("id", i), ("amount", 1.0))).await.unwrap();
                let mut tx = c.begin().await.unwrap();
                tx.execute(&up, &(("id", i), ("amount", 2.0))).await.unwrap();
                tx.commit().await.unwrap();
                cl.execute_write("", async |tx| tx.execute(&up, &(("id", i), ("amount", 3.0))).await).await.unwrap();
                let v = cl
                    .execute_read("", async |tx| tx.query_scalar::<i64, _>(&scalar, &(("id", i),)).await)
                    .await
                    .unwrap();
                assert_eq!(v, i);
            }
            for _ in 0..5 {
                let mut rows = c.query(&all, &()).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    read(&r);
                    k += 1;
                }
                assert_eq!(k, 1000);
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");

        let mut o = dbio_neo4j::PollOptions::nodes(&l, "id");
        o.from_beginning().batch(10);
        let mut s = Conn::connect_config(cfg).await.unwrap().poll_stream(&o).await.unwrap();
        for i in 0..250 {
            if i == 50 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            assert!(matches!(s.next().await.unwrap().entity().unwrap(), dbio_neo4j::Value::Struct(_)));
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
        drop(s);
        c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).await.unwrap();
    });
}
