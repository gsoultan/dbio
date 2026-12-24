//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless QDRANT_URL is set.

use dbio_qdrant::{
    Batch, CollectionConfig, Condition, Conn, FieldType, Filter, Fusion, Input, Point, PointId, PollOptions, Prefetch,
    Query, QueryKind, Range, Search, ShardKey, ShardKeyOptions, Value, VectorParams,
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
    let coll = poll_fixture(&url);
    poll(&url, &coll);
    #[cfg(feature = "kinetio")]
    kinetio_poll(&url, &coll);
    Conn::connect(&url).unwrap().delete_collection(&coll).unwrap();
    // Shard keys need a server in distributed mode.
    if let Some(url) = std::env::var("QDRANT_CLUSTER_URL").ok().filter(|u| !u.is_empty()) {
        shard_keyed(&url);
    }
}

fn steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let coll = f.coll.as_str();
    let range = [Condition::range("n", Range { lt: Some(50.0), ..Default::default() })];
    let filter = Filter { must: &range, ..Default::default() };
    c.create_field_index(coll, "n", FieldType::Integer).unwrap();
    c.create_alias(&format!("{coll}_a"), coll).unwrap();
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
    let n = allocs(|i| {
        let v: &[f32] = &f.vectors[i];
        let pre = [
            Prefetch { query: Some(QueryKind::Nearest(Input::Dense(v))), limit: 10, ..Default::default() },
            Prefetch { filter: Some(&filter), limit: 10, ..Default::default() },
        ];
        let q = Query {
            prefetch: &pre,
            query: Some(QueryKind::Fusion(Fusion::Rrf)),
            limit: 5,
            with_payload: true,
            ..Default::default()
        };
        let mut hits = c.query(coll, &q).unwrap();
        let mut k = 0;
        while let Some(h) = hits.next().unwrap() {
            k += h.get::<&str>("name").unwrap().len();
        }
        assert!(k > 0);
        let qs = [
            Query {
                query: Some(QueryKind::Nearest(Input::Id(PointId::Num(i as u64)))),
                limit: 3,
                ..Default::default()
            },
            Query { query: Some(QueryKind::OrderBy { key: "n", descending: true }), limit: 3, ..Default::default() },
        ];
        let mut b = c.query_batch(coll, &qs).unwrap();
        while let Some(mut p) = b.next().unwrap() {
            assert!(p.next().unwrap().is_some());
        }
        let q = Query { query: Some(QueryKind::Nearest(Input::Dense(v))), limit: 3, ..Default::default() };
        let mut gs = c.query_groups(coll, &q, "n", 1).unwrap();
        while let Some(mut g) = gs.next().unwrap() {
            assert!(g.hits.next().unwrap().is_some());
        }
        let mut a = c.collection_aliases(coll).unwrap();
        assert!(a.next().unwrap().is_some());
    });
    assert_eq!(n, 0, "query");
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
    let n = allocs(|i| {
        let json = r#"{"x": 1, "s": "a\"b", "l": [1.5, null, {"k": true}]}"#;
        c.set_payload_json(coll, &[PointId::Num(i as u64)], json, true).unwrap();
        let v = [0.25f32; 4];
        let p = Point { id: PointId::Num(i as u64), vector: &v, payload_json: json, ..Default::default() };
        c.upsert(coll, &[p], true).unwrap();
    });
    assert_eq!(n, 0, "payload from JSON text");
    let n = allocs(|_| assert!(!c.health().unwrap().is_empty()));
    assert_eq!(n, 0, "health");
    // Several calls in flight at once: 20 batches, then calls of any
    // methods.
    let points: Vec<Point> =
        (0..100).map(|j| Point { id: PointId::Num(j as u64), vector: &f.vectors[j], ..Default::default() }).collect();
    let batches: Vec<&[Point]> = points.chunks(5).collect();
    let calls: [(&str, &[u8]); 3] =
        [("/qdrant.Qdrant/HealthCheck", &[]), ("/qdrant.Qdrant/HealthCheck", &[]), ("/qdrant.Qdrant/HealthCheck", &[])];
    let n = allocs(|_| {
        let mut k = 0;
        c.upsert_many(coll, &batches, true, |_, r| {
            assert!(r.unwrap().completed);
            k += 1;
        })
        .unwrap();
        assert_eq!(k, 20);
        c.invoke_many(&calls, |_, r| assert!(!r.unwrap().is_empty())).unwrap();
    });
    assert_eq!(n, 0, "several calls in flight");
    // gRPC compression: a batch sent gzipped, and pages that come back
    // gzipped, allocate nothing either.
    let sep = if url.contains('?') { '&' } else { '?' };
    let mut z = Conn::connect(&format!("{url}{sep}compress=gzip")).unwrap();
    let mut batch = Batch::new();
    let n = allocs(|i| {
        for j in 0..100 {
            let payload = [("n", Value::Int(j as i64)), ("name", Value::from(&f.names[(i + j) % 100]))];
            batch
                .add(&Point {
                    id: PointId::Num(j as u64),
                    vector: &f.vectors[j],
                    payload: &payload,
                    ..Default::default()
                })
                .unwrap();
        }
        assert!(z.upsert_batch(coll, &mut batch, true).unwrap().completed);
        let mut page = z.scroll(coll, None, None, 100, true).unwrap();
        let mut total = 0;
        while let Some(p) = page.next().unwrap() {
            total += p.get::<&str>("name").unwrap().len();
        }
        assert!(total > 400);
    });
    assert_eq!(n, 0, "gzip");
    c.delete_collection(coll).unwrap();
}

/// Calls routed by shard key, where the server runs in distributed mode.
fn shard_keyed(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let coll = format!("dbio_alloc_shard_{nanos}");
    c.create_collection(&CollectionConfig {
        name: &coll,
        vectors: Some(VectorParams { size: 4, ..Default::default() }),
        custom_sharding: true,
        ..Default::default()
    })
    .unwrap();
    if c.create_shard_key(&coll, ShardKey::Keyword("a"), &ShardKeyOptions::default()).is_err() {
        c.delete_collection(&coll).unwrap();
        return;
    }
    c.set_shard_keys(&[ShardKey::Keyword("a")], None).unwrap();
    let v = [1.0f32, 0.5, 0.25, 0.125];
    let n = allocs(|i| {
        c.upsert(&coll, &[Point { id: PointId::Num(i as u64), vector: &v, ..Default::default() }], true).unwrap();
        assert!(c.count(&coll, None, true).unwrap() > 0);
        let s = Search { vector: &v, limit: 3, ..Default::default() };
        assert!(c.search(&coll, &s).unwrap().next().unwrap().is_some());
    });
    assert_eq!(n, 0, "shard keys");
    c.delete_collection(&coll).unwrap();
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
            let v: &[f32] = &f.vectors[i];
            let pre = [Prefetch { query: Some(QueryKind::Nearest(Input::Dense(v))), limit: 10, ..Default::default() }];
            let q =
                Query { prefetch: &pre, query: Some(QueryKind::Fusion(Fusion::Dbsf)), limit: 5, ..Default::default() };
            assert!(c.query(coll, &q).await.unwrap().next().unwrap().is_some());
            let qs = [q, q];
            let mut b = c.query_batch(coll, &qs).await.unwrap();
            while b.next().unwrap().is_some() {}
            let mut gs = c.query_groups(coll, &Query { limit: 2, ..Default::default() }, "n", 1).await.unwrap();
            while gs.next().unwrap().is_some() {}
            let _ = c.aliases().await.unwrap().next().unwrap();
            for j in 0..10 {
                batch
                    .add(&Point { id: PointId::Num(j), vector: &f.vectors[j as usize], ..Default::default() })
                    .unwrap();
            }
            c.upsert_batch(coll, &mut batch, true).await.unwrap();
            let one = [Point { id: PointId::Num(1), vector: &f.vectors[1], ..Default::default() }];
            let batches: [&[Point]; 4] = [&one, &one, &one, &one];
            c.upsert_many(coll, &batches, true, |_, r| assert!(r.unwrap().completed)).await.unwrap();
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        drop(c);
        bc.delete_collection(coll).unwrap();
    });
}

/// 1200 points, two to a value of `t`.
fn poll_fixture(url: &str) -> String {
    let mut c = Conn::connect(url).unwrap();
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let coll = format!("dbio_allocpoll_{nanos}");
    c.create_collection(&CollectionConfig {
        name: &coll,
        vectors: Some(VectorParams { size: 2, ..Default::default() }),
        ..Default::default()
    })
    .unwrap();
    c.create_field_index(&coll, "t", FieldType::Integer).unwrap();
    let mut batch = Batch::new();
    for i in 0..1200u64 {
        let payload = [("t", Value::Int((i / 2) as i64)), ("name", Value::from("customer"))];
        batch
            .add(&Point { id: PointId::Num(i), vector: &[1.0, 0.5], payload: &payload, ..Default::default() })
            .unwrap();
    }
    c.upsert_batch(&coll, &mut batch, true).unwrap();
    coll
}

fn poll_options(coll: &str) -> PollOptions {
    let mut o = PollOptions::new(coll, "t");
    o.from_beginning().batch(100).interval(std::time::Duration::from_millis(5));
    o
}

/// 25 runs of 40 changes: 1000 points over ten polls.
fn poll(url: &str, coll: &str) {
    let c = Conn::connect(url).unwrap();
    let mut s = c.poll_stream(&poll_options(coll)).unwrap();
    let mut text = String::with_capacity(64);
    let mut want = 0;
    let n = allocs(|_| {
        for _ in 0..40 {
            let ch = s.next().unwrap();
            assert_eq!(ch.point().get::<i64>("t").unwrap(), want / 2);
            assert_eq!(ch.point().get::<&str>("name").unwrap(), "customer");
            text.clear();
            ch.write_position(&mut text).unwrap();
            want += 1;
        }
    });
    assert_eq!(n, 0, "poll stream");
}

#[cfg(feature = "kinetio")]
fn kinetio_poll(url: &str, coll: &str) {
    use dbio_qdrant::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect(url).await.unwrap();
        let mut s = c.poll_stream(&poll_options(coll)).await.unwrap();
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
