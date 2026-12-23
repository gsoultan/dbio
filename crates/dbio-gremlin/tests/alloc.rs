//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless GREMLIN_URL is set.

use dbio_gremlin::{Bytecode, Config, Conn, List, Map, P, PollOptions, Serializer, Vertex};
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

/// 300 results, in five messages.
const MANY: &str = "(1..300).collect { [i: it, s: 'customer', l: [1, 2]] }";
const VERTEX: &str = "g.V().hasLabel(l).limit(1)";

fn read(m: Map<'_>) -> i64 {
    let l: List = m.get("l").unwrap();
    assert_eq!(m.get::<&str>("s").unwrap(), "customer");
    assert_eq!(l.iter().filter(|v| v.is_ok()).count(), 2);
    m.get("i").unwrap()
}

fn vertex(v: Vertex<'_>) -> i64 {
    let _: &str = v.value("name").unwrap();
    v.value("age").unwrap()
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("GREMLIN_URL").ok().filter(|u| !u.is_empty()) else { return };
    let cfg: Config = url.parse().unwrap();
    // Both formats, whichever the URL names.
    let mut json = cfg.clone();
    json.serializer(Serializer::GraphSON);
    let mut binary = cfg.clone();
    binary.serializer(Serializer::GraphBinary);
    let label = format!("alloc{}", std::process::id());
    let mut c = Conn::connect_config(&cfg).unwrap();
    c.execute("g.addV(l).property('name', 'customer').property('age', 41)", &(("l", label.as_str()),)).unwrap();
    for cfg in [&json, &binary] {
        steady_state(cfg, &label);
        #[cfg(feature = "kinetio")]
        kinetio_steady_state(cfg, &label);
    }
    let pl = format!("allocpoll{}", std::process::id());
    c.execute(
        "(0..<1200).each { g.addV(l).property('seq', it).property('k', 'k' + it).iterate() }",
        &(("l", pl.as_str()),),
    )
    .unwrap();
    for cfg in [&json, &binary] {
        poll(cfg, &pl);
        #[cfg(feature = "kinetio")]
        kinetio_poll(cfg, &pl);
    }
    c.execute("g.V().hasLabel(l).drop()", &(("l", pl.as_str()),)).unwrap();
    c.execute("g.V().hasLabel(l).drop()", &(("l", label.as_str()),)).unwrap();
}

fn steady_state(cfg: &Config, label: &str) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let n = allocs(|i| {
        let v: i64 = c.query_one("x + 1", &(("x", i),)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "a scalar");
    let n = allocs(|i| {
        let mut r = c.submit("[a, b, s]", &(("a", i), ("b", 1.5), ("s", "text \"with\" escapes"))).unwrap();
        assert_eq!(r.next_as::<i64>().unwrap(), Some(i));
        assert_eq!(r.next_as::<f64>().unwrap(), Some(1.5));
        assert_eq!(r.next_as::<&str>().unwrap(), Some("text \"with\" escapes"));
        assert!(r.next().unwrap().is_none());
    });
    assert_eq!(n, 0, "bindings");
    let n = allocs(|_| {
        let mut r = c.submit(MANY, &()).unwrap();
        let mut k = 0;
        while let Some(m) = r.next_as::<Map>().unwrap() {
            k += read(m);
        }
        assert_eq!(k, 300 * 301 / 2);
    });
    assert_eq!(n, 0, "300 results");
    let n = allocs(|_| {
        let mut r = c.submit(VERTEX, &(("l", label),)).unwrap();
        assert_eq!(vertex(r.next_as().unwrap().unwrap()), 41);
    });
    assert_eq!(n, 0, "a vertex");
    let n = allocs(|_| {
        let k = c.for_each(MANY, &(), |v| read(v.get()?).gt(&0).then_some(()).ok_or(dbio_gremlin::Error::NoRows));
        assert_eq!(k.unwrap(), 300);
    });
    assert_eq!(n, 0, "for_each");
    let n = allocs(|_| assert_eq!(c.execute(MANY, &()).unwrap(), 300));
    assert_eq!(n, 0, "execute");
    let n = allocs(|_| {
        // Let go of part-way: read off at the next call.
        let mut r = c.submit(MANY, &()).unwrap();
        r.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "results let go of");
    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");
    // Bytecode, rebuilt each time in a buffer kept from the last.
    let mut t = Bytecode::new();
    let n = allocs(|i| {
        t.clear().step("V", &[]).step("has", &[&label, &"age", &P::gt(&i.min(40))]).step("values", &[&"age"]);
        assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 41);
    });
    assert_eq!(n, 0, "bytecode");
    let n = allocs(|_| {
        t.clear().step("inject", &[&1, &2, &3]);
        let mut r = c.traverse(&t).unwrap();
        while r.next().unwrap().is_some() {}
    });
    assert_eq!(n, 0, "bytecode results");
    // Requests in a session.
    c.begin_session(true).unwrap();
    let n = allocs(|i| {
        let v: i64 = c.query_one("x + 1", &(("x", i),)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "in a session");
    c.end_session().unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config, label: &str) {
    use dbio_gremlin::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        let mut t = Bytecode::new();
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..20 {
                let v: i64 = c.query_one("x + 1", &(("x", i),)).await.unwrap();
                assert_eq!(v, i + 1);
                let mut r = c.submit(MANY, &()).await.unwrap();
                let mut k = 0;
                while let Some(m) = r.next_as::<Map>().await.unwrap() {
                    k += read(m);
                }
                assert_eq!(k, 300 * 301 / 2);
                let mut r = c.submit(VERTEX, &(("l", label),)).await.unwrap();
                assert_eq!(vertex(r.next_as().await.unwrap().unwrap()), 41);
                assert_eq!(c.execute(MANY, &()).await.unwrap(), 300);
                c.ping().await.unwrap();
                t.clear().step("V", &[]).step("has", &[&label, &"age", &P::gt(&i)]).step("values", &[&"age"]);
                assert_eq!(c.traverse_one::<i64>(&t).await.unwrap(), 41);
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        c.close().await.unwrap();
    });
}

fn poll_options(label: &str) -> PollOptions {
    let mut o = PollOptions::vertices(label, "seq");
    o.tiebreak("k").from_beginning().batch(50).interval(Duration::from_millis(5));
    o
}

/// 110 runs of 10 changes, 1100 of the 1200 vertices, over many polls.
fn poll(cfg: &Config, label: &str) {
    let c = Conn::connect_config(cfg).unwrap();
    let mut s = c.poll_stream(&poll_options(label)).unwrap();
    let mut text = String::with_capacity(64);
    let mut want = 0;
    let n = allocs(|_| {
        for _ in 0..10 {
            let ch = s.next().unwrap();
            let dbio_gremlin::Value::Vertex(v) = ch.element() else { panic!() };
            assert_eq!(v.value::<i64>("seq").unwrap(), want);
            text.clear();
            ch.write_position(&mut text).unwrap();
            want += 1;
        }
    });
    assert_eq!(n, 0, "poll stream");
}

#[cfg(feature = "kinetio")]
fn kinetio_poll(cfg: &Config, label: &str) {
    use dbio_gremlin::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect_config(cfg).await.unwrap();
        let mut s = c.poll_stream(&poll_options(label)).await.unwrap();
        let mut text = String::with_capacity(64);
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for _ in 0..500 {
                let ch = s.next().await.unwrap();
                text.clear();
                ch.write_position(&mut text).unwrap();
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
    });
}
