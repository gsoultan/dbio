//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless NEBULA_URL is set.

use dbio_nebula::{Config, Conn, List, Row, Vertex};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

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

fn read(r: &Row<'_>) -> (i64, usize, usize) {
    let l: List = r.get("l").unwrap();
    (r.get("i").unwrap(), r.get::<&str, _>("s").unwrap().len(), l.iter().filter(|v| v.is_ok()).count())
}

fn vertex(r: &Row<'_>) -> i64 {
    let v: Vertex = r.get(0).unwrap();
    let t = v.tag("person").unwrap().unwrap();
    let _: &str = t.props.get("name").unwrap();
    t.props.get("age").unwrap()
}

const MANY: &str = "UNWIND range(1, 300) AS i RETURN i, 'customer' AS s, [1, 2] AS l";
const ONE: &str = "MATCH (v:person) WHERE id(v) == $id RETURN v";

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("NEBULA_URL").ok().filter(|u| !u.is_empty()) else { return };
    let cfg: Config = url.parse().unwrap();
    let id = format!("alloc{}", std::process::id());
    {
        let mut c = Conn::connect_config(&cfg).unwrap();
        c.execute("CREATE TAG IF NOT EXISTS person(name string, age int)", &()).unwrap();
        let ins = format!("INSERT VERTEX person(name, age) VALUES '{id}':('customer', 41)");
        let start = Instant::now();
        while c.execute(&ins, &()).is_err() {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(500));
        }
    }
    steady_state(&cfg, &id);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg, &id);
}

fn steady_state(cfg: &Config, id: &str) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let n = allocs(|i| {
        let v: i64 = c.query_scalar("YIELD $i + 1", &(("i", i),)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "a scalar");
    let n = allocs(|i| {
        let (a, b): (i64, f64) = c.query_one("YIELD $a, $b", &(("a", i), ("b", 1.5))).unwrap();
        assert_eq!((a, b), (i, 1.5));
    });
    assert_eq!(n, 0, "a row of parameters");
    let n = allocs(|_| {
        let rs = c.execute(MANY, &()).unwrap();
        let mut k = 0;
        for r in rs.rows() {
            k += read(&r).0;
        }
        assert_eq!(k, 300 * 301 / 2);
    });
    assert_eq!(n, 0, "300 rows");
    let n = allocs(|_| {
        let rs = c.execute(ONE, &(("id", id),)).unwrap();
        assert_eq!(vertex(&rs.row(0).unwrap()), 41);
    });
    assert_eq!(n, 0, "a vertex");
    let n = allocs(|_| {
        let k = c.for_each(MANY, &(), |r| read(r).1.eq(&8).then_some(()).ok_or(dbio_nebula::Error::NoRows)).unwrap();
        assert_eq!(k, 300);
    });
    assert_eq!(n, 0, "for_each");
    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");
    let n = allocs(|i| {
        let j = c.execute_json("YIELD $i AS i", &(("i", i),)).unwrap();
        assert!(j.contains("\"i\""));
    });
    assert_eq!(n, 0, "execute_json");
    if let Some(meta) = std::env::var("NEBULA_META_URL").ok().filter(|u| !u.is_empty()) {
        for i in 0..60 {
            c.execute(&format!("INSERT VERTEX person(name, age) VALUES 'alloc_scan{i}':('n', {i})"), &()).unwrap();
        }
        let mut m = dbio_nebula::Meta::connect(&meta).unwrap();
        let mut opts = dbio_nebula::ScanOptions::new();
        opts.limit = 5;
        let mut s = m.scan_vertices(c.space(), "person", opts).unwrap();
        for _ in 0..3 {
            s.next().unwrap().unwrap();
        }
        ALLOCS.store(0, Ordering::SeqCst);
        ON.store(true, Ordering::SeqCst);
        let mut pages = 0;
        while let Some(p) = s.next().unwrap() {
            pages += 1;
            assert!(p.rows().all(|r| r.get::<&str, _>(0).is_ok()));
        }
        ON.store(false, Ordering::SeqCst);
        assert!(pages >= 9, "{pages}");
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "scan pages");
    }
    c.execute(&format!("DELETE VERTEX '{id}'"), &()).unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config, _id: &str) {
    use dbio_nebula::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..20 {
                let v: i64 = c.query_scalar("YIELD $i + 1", &(("i", i),)).await.unwrap();
                assert_eq!(v, i + 1);
                let rs = c.execute(MANY, &()).await.unwrap();
                let mut k = 0;
                for r in rs.rows() {
                    k += read(&r).0;
                }
                assert_eq!(k, 300 * 301 / 2);
                c.ping().await.unwrap();
                assert!(c.execute_json("YIELD $i AS i", &(("i", i),)).await.unwrap().contains("\"i\""));
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        c.close().await.unwrap();
    });
}
