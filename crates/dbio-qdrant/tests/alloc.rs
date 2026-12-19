//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless QDRANT_URL is set.

use dbio_qdrant::{
    Batch, CollectionConfig, Condition, Conn, Filter, Point, PointId, Range, Search, Value, VectorParams,
};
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

/// Runs `f` a few times to warm up, then counts what 20 more runs allocate.
fn allocs(mut f: impl FnMut(usize)) -> u64 {
    for i in 0..5 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 5..25 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

struct Fixture {
    coll: String,
    vectors: Vec<[f32; 4]>,
    names: Vec<String>,
}

fn fixture(c: &mut Conn) -> Fixture {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let coll = format!("dbio_alloc_{nanos}");
    c.create_collection(&CollectionConfig {
        name: &coll,
        vectors: Some(VectorParams { size: 4, ..Default::default() }),
        ..Default::default()
    })
    .unwrap();
    let vectors: Vec<[f32; 4]> = (0..100).map(|i| [i as f32 + 1.0, 1.0, 0.5, 0.25]).collect();
    let names: Vec<String> = (0..100).map(|i| format!("name \"{i}\" é")).collect();
    let mut batch = Batch::new();
    for i in 0..100 {
        let payload = [("n", Value::Int(i as i64)), ("name", Value::from(&names[i]))];
        batch
            .add(&Point { id: PointId::Num(i as u64), vector: &vectors[i], payload: &payload, ..Default::default() })
            .unwrap();
    }
    c.upsert_batch(&coll, &mut batch, true).unwrap();
    Fixture { coll, vectors, names }
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("QDRANT_URL").ok().filter(|u| !u.is_empty()) else { return };
    steady_state(&url);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url);
}

fn steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let coll = f.coll.as_str();
    let range = [Condition::range("n", Range { lt: Some(50.0), ..Default::default() })];
    let filter = Filter { must: &range, ..Default::default() };
    let n = allocs(|i| {
        let payload = [("n", Value::Int(i as i64)), ("name", Value::from(&f.names[i]))];
        c.upsert(
            coll,
            &[Point { id: PointId::Num(i as u64), vector: &f.vectors[i], payload: &payload, ..Default::default() }],
            true,
        )
        .unwrap();
    });
    assert_eq!(n, 0, "upsert");
    let n = allocs(|i| {
        let mut pts = c.get(coll, &[PointId::Num(i as u64)], true).unwrap();
        let p = pts.next().unwrap().unwrap();
        assert!(p.get::<&str>("name").unwrap().len() > 4);
        assert_eq!(p.vectors.vector().unwrap().unwrap().dense().unwrap().iter().count(), 4);
    });
    assert_eq!(n, 0, "get");
    let n = allocs(|i| {
        let s = Search {
            vector: &f.vectors[i],
            filter: Some(&filter),
            limit: 10,
            with_payload: true,
            ..Default::default()
        };
        let mut hits = c.search(coll, &s).unwrap();
        let mut total = 0;
        while let Some(h) = hits.next().unwrap() {
            total += h.get::<i64>("n").unwrap() as usize + h.get::<&str>("name").unwrap().len();
        }
        assert!(total > 0);
    });
    assert_eq!(n, 0, "search");
    let n = allocs(|_| assert_eq!(c.count(coll, Some(&filter), true).unwrap(), 50));
    assert_eq!(n, 0, "count");
    let n = allocs(|i| {
        let mut page = c.scroll(coll, Some(&filter), Some(PointId::Num(i as u64 % 40)), 5, false).unwrap();
        while page.next().unwrap().is_some() {}
        assert!(page.next_offset().is_some());
    });
    assert_eq!(n, 0, "scroll");
    let mut batch = Batch::with_capacity(16 << 10);
    let n = allocs(|i| {
        for j in 0..20 {
            let k = (i + j) % 100;
            let payload = [("n", Value::Int(k as i64)), ("name", Value::from(&f.names[k]))];
            batch
                .add(&Point {
                    id: PointId::Num(k as u64),
                    vector: &f.vectors[k],
                    payload: &payload,
                    ..Default::default()
                })
                .unwrap();
        }
        assert!(c.upsert_batch(coll, &mut batch, true).unwrap().completed);
    });
    assert_eq!(n, 0, "batch");
    let n = allocs(|i| {
        c.set_payload(coll, &[PointId::Num(i as u64)], &[("x", Value::Int(1))], true).unwrap();
    });
    assert_eq!(n, 0, "set payload");
    let n = allocs(|_| assert!(!c.health().unwrap().is_empty()));
    assert_eq!(n, 0, "health");
    c.delete_collection(coll).unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str) {
    use dbio_qdrant::kinetio::Conn;
    let url = url.to_owned();
    kinetio::block_on(async move {
        let mut bc = dbio_qdrant::Conn::connect(&url).unwrap();
        let f = fixture(&mut bc);
        let coll = f.coll.as_str();
        let mut c = Conn::connect(&url).await.unwrap();
        let range = [Condition::range("n", Range { lt: Some(50.0), ..Default::default() })];
        let filter = Filter { must: &range, ..Default::default() };
        let mut batch = Batch::with_capacity(16 << 10);
        // `allocs` takes a closure; the async runs are counted by hand.
        for i in 0..25 {
            if i == 5 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let payload = [("n", Value::Int(i as i64)), ("name", Value::from(&f.names[i]))];
            c.upsert(
                coll,
                &[Point { id: PointId::Num(i as u64), vector: &f.vectors[i], payload: &payload, ..Default::default() }],
                true,
            )
            .await
            .unwrap();
            assert!(c.get(coll, &[PointId::Num(i as u64)], false).await.unwrap().next().unwrap().is_some());
            let s = Search {
                vector: &f.vectors[i],
                filter: Some(&filter),
                limit: 10,
                with_payload: true,
                ..Default::default()
            };
            let mut hits = c.search(coll, &s).await.unwrap();
            while let Some(h) = hits.next().unwrap() {
                assert!(h.get::<i64>("n").unwrap() < 50);
            }
            assert_eq!(c.count(coll, None, true).await.unwrap(), 100);
            for j in 0..10 {
                batch
                    .add(&Point { id: PointId::Num(j), vector: &f.vectors[j as usize], ..Default::default() })
                    .unwrap();
            }
            c.upsert_batch(coll, &mut batch, true).await.unwrap();
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        drop(c);
        bc.delete_collection(coll).unwrap();
    });
}
