//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless WEAVIATE_URL is set.

use dbio_weaviate::{
    Aggregate, Batch, Bm25, Conn, GetRequest, GrpcAggregate, GrpcAggregation, GrpcBatch, GrpcConn, GrpcObject,
    GrpcPropKind, GrpcSearch, Metrics, NearVector, Object, PollOptions, Prop, RefProperty, Reference, Value, Where,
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

/// Ids, properties and vectors, made before counting, in a fresh class.
struct Fixture {
    class: String,
    ids: Vec<String>,
    props: Vec<String>,
    vectors: Vec<[f32; 4]>,
}

fn fixture(c: &mut Conn) -> Fixture {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("DbioAlloc{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none","properties":[{{"name":"n","dataType":["int"]}},{{"name":"name","dataType":["text"]}}]}}"#
    ))
    .unwrap();
    let ids: Vec<String> = (0..100).map(|i| format!("00000000-0000-0000-0000-{i:012}")).collect();
    let props: Vec<String> = (0..100).map(|i| format!(r#"{{"n":{i},"name":"name \"{i}\" é"}}"#)).collect();
    let vectors: Vec<[f32; 4]> = (0..100).map(|i| [i as f32 + 1.0, 1.0, 0.5, 0.25]).collect();
    let mut batch = Batch::new();
    for i in 0..100 {
        batch
            .add(&Object {
                class: &class,
                id: &ids[i],
                properties: &props[i],
                vector: &vectors[i],
                ..Default::default()
            })
            .unwrap();
    }
    assert_eq!(c.batch_create(&mut batch).unwrap().failed(), 0);
    Fixture { class, ids, props, vectors }
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("WEAVIATE_URL").ok().filter(|u| !u.is_empty()) else { return };
    steady_state(&url);
    grpc_steady_state(&url);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url);
    let class = poll_class(&url);
    poll(&url, &class);
    #[cfg(feature = "kinetio")]
    kinetio_poll(&url, &class);
    Conn::connect(&url).unwrap().delete_class(&class).unwrap();
}

/// 1000 objects whose `seq` is their number, with timestamps indexed.
fn poll_class(url: &str) -> String {
    let mut c = Conn::connect(url).unwrap();
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("DbioAllocPoll{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none","invertedIndexConfig":{{"indexTimestamps":true}},"properties":[{{"name":"seq","dataType":["int"]}},{{"name":"k","dataType":["text"]}}]}}"#
    ))
    .unwrap();
    for chunk in 0..10 {
        let mut batch = Batch::new();
        let props: Vec<String> = (0..100).map(|i| format!(r#"{{"seq":{},"k":"customer"}}"#, chunk * 100 + i)).collect();
        for p in &props {
            batch.add(&Object { class: &class, properties: p, ..Default::default() }).unwrap();
        }
        assert_eq!(c.batch_create(&mut batch).unwrap().failed(), 0);
    }
    class
}

fn poll_options(class: &str) -> PollOptions {
    let mut o = PollOptions::new(class);
    o.cursor("seq").properties(&["k"]).from_beginning().batch(100).interval(std::time::Duration::from_millis(5));
    o
}

/// 25 runs of 40 changes: 1000 objects over ten polls.
fn poll(url: &str, class: &str) {
    let c = Conn::connect(url).unwrap();
    let mut s = c.poll_stream(&poll_options(class)).unwrap();
    let mut text = String::with_capacity(64);
    let mut want = 0;
    let n = allocs(|_| {
        for _ in 0..40 {
            let ch = s.next().unwrap();
            assert_eq!(ch.get::<i64, _>("seq").unwrap(), want);
            assert_eq!(ch.get::<&str, _>("k").unwrap(), "customer");
            text.clear();
            ch.write_position(&mut text).unwrap();
            want += 1;
        }
    });
    assert_eq!(n, 0, "poll stream");
}

#[cfg(feature = "kinetio")]
fn kinetio_poll(url: &str, class: &str) {
    use dbio_weaviate::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect(url).await.unwrap();
        let mut s = c.poll_stream(&poll_options(class)).await.unwrap();
        let mut text = String::with_capacity(64);
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for _ in 0..450 {
                let ch = s.next().await.unwrap();
                text.clear();
                ch.write_position(&mut text).unwrap();
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
    });
}

/// The gRPC client: batches, searches near a vector with a filter, and
/// keyword searches.
fn grpc_steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let class = format!("DbioAllocGrpc{nanos}");
    c.create_class(&format!(
        r#"{{"class":"{class}","vectorizer":"none","properties":[{{"name":"title","dataType":["text"]}},{{"name":"n","dataType":["int"]}},{{"name":"tags","dataType":["text[]"]}}]}}"#
    ))
    .unwrap();
    let mut g = GrpcConn::connect(url).unwrap();
    let ids: Vec<String> = (0..50).map(|i| format!("00000000-0000-0000-0000-{i:012}")).collect();
    let titles: Vec<String> = (0..50).map(|i| format!("title {i} words")).collect();
    let vectors: Vec<[f32; 4]> = (0..50).map(|i| [1.0, i as f32, 0.5, 0.25]).collect();
    let mut batch = GrpcBatch::new();
    let w = Where::lt(&["n"], 40i64);
    let n = allocs(|i| {
        for j in 0..50 {
            let props =
                [("title", Prop::Text(&titles[j])), ("n", Prop::Int(j as i64)), ("tags", Prop::Texts(&["a", "b"]))];
            batch
                .add(&GrpcObject {
                    collection: &class,
                    id: &ids[j],
                    properties: &props,
                    vector: &vectors[(i + j) % 50],
                    ..Default::default()
                })
                .unwrap();
        }
        assert_eq!(g.batch(&mut batch).unwrap().failed(), 0);
        let s = GrpcSearch {
            collection: &class,
            near_vector: Some(NearVector { vector: &vectors[i % 50], ..Default::default() }),
            filter: Some(&w),
            limit: 10,
            ..Default::default()
        };
        let mut hits = g.search(&s).unwrap();
        let mut total = 0;
        while let Some(h) = hits.next().unwrap() {
            total += h.get::<i64>("n").unwrap() as usize + h.get::<&str>("title").unwrap().len();
        }
        assert!(total > 0);
        let k = GrpcSearch {
            collection: &class,
            bm25: Some(Bm25 { query: "words", ..Default::default() }),
            limit: 5,
            ..Default::default()
        };
        assert!(g.search(&k).unwrap().next().unwrap().is_some());
    });
    assert_eq!(n, 0, "grpc");
    let aggs = [
        GrpcAggregation { property: "n", kind: GrpcPropKind::Int, ..Default::default() },
        GrpcAggregation { property: "tags", kind: GrpcPropKind::Text, ..Default::default() },
    ];
    let n = allocs(|_| {
        let a = GrpcAggregate { collection: &class, aggregations: &aggs, group_by: "tags", ..Default::default() };
        let mut groups = g.aggregate(&a).unwrap();
        let mut sum = 0;
        while let Some(x) = groups.next().unwrap() {
            sum += x.metrics("n").unwrap().unwrap().int("sum").unwrap().unwrap();
            let mut top = x.metrics("tags").unwrap().unwrap().top_occurrences().unwrap();
            while top.next().unwrap().is_some() {}
        }
        assert!(sum > 0);
    });
    assert_eq!(n, 0, "grpc aggregate");
    c.delete_class(&class).unwrap();
}

fn steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let class = f.class.as_str();
    let obj = |i: usize| Object {
        class,
        id: &f.ids[i],
        properties: &f.props[i],
        vector: &f.vectors[i],
        ..Default::default()
    };
    let n = allocs(|i| c.replace(&obj(i)).unwrap());
    assert_eq!(n, 0, "replace");
    let n =
        allocs(|i| c.merge(&Object { class, id: &f.ids[i], properties: r#"{"n":5}"#, ..Default::default() }).unwrap());
    assert_eq!(n, 0, "merge");
    let n = allocs(|i| {
        let s = c.get(class, &f.ids[i], "", true).unwrap().unwrap();
        assert!(!s.properties.is_empty() && s.vector.iter().count() == 4);
    });
    assert_eq!(n, 0, "get");
    let missing = "00000000-0000-0000-0000-999999999999";
    let n = allocs(|_| assert!(c.get(class, missing, "", false).unwrap().is_none()));
    assert_eq!(n, 0, "get a missing object");
    let n = allocs(|i| assert!(c.exists(class, &f.ids[i], "").unwrap()));
    assert_eq!(n, 0, "exists");
    let n = allocs(|i| {
        let s =
            c.create(&Object { class, properties: &f.props[i], vector: &f.vectors[i], ..Default::default() }).unwrap();
        assert_eq!(s.id.len(), 36);
    });
    assert_eq!(n, 0, "create");
    let filter = Where::lt(&["n"], 50);
    let n = allocs(|i| {
        let req = GetRequest {
            class,
            properties: &["n", "name"],
            additional: &["distance"],
            near_vector: Some(NearVector { vector: &f.vectors[i], ..Default::default() }),
            filter: Some(&filter),
            limit: 10,
            ..Default::default()
        };
        let mut hits = c.search(&req).unwrap();
        let mut total = 0;
        while let Some(h) = hits.next().unwrap() {
            total += h.get::<i64, _>("n").unwrap() as usize + h.get::<&str, _>("name").unwrap().len() + h.id.len();
            assert!(h.distance.is_some());
        }
        assert!(total > 0);
    });
    assert_eq!(n, 0, "search");
    let n = allocs(|_| assert!(c.count(class, Some(&filter), "").unwrap() >= 50));
    assert_eq!(n, 0, "count");
    let mut batch = Batch::with_capacity(16 << 10);
    let n = allocs(|i| {
        for j in 0..20 {
            batch.add(&obj((i + j) % 100)).unwrap();
        }
        let r = c.batch_create(&mut batch).unwrap();
        assert!(r.failed() == 0 && r.len() == 20);
        assert!(r.items().all(|it| it.id.len() == 36));
    });
    assert_eq!(n, 0, "batch");
    let n = allocs(|_| assert_eq!(c.batch_delete(class, &Where::eq(&["n"], 1000), "", true).unwrap(), (0, 0)));
    assert_eq!(n, 0, "batch delete");
    // Aggregations, references, and a role read.
    let refs = format!("{class}Ref");
    c.create_class(&format!(
        r#"{{"class":"{refs}","vectorizer":"none","properties":[{{"name":"to","dataType":["{class}"]}}]}}"#
    ))
    .unwrap();
    c.create(&Object { class: &refs, id: &f.ids[0], properties: "{}", ..Default::default() }).unwrap();
    let rbac = c.own_info().is_ok();
    let fields = [
        Metrics { property: "n", metrics: &["mean", "maximum"] },
        Metrics { property: "name", metrics: &["topOccurrences"] },
    ];
    let rp = [RefProperty { property: "to", class, properties: &["n"] }];
    let extra = |c: &mut Conn, i: usize| {
        let a = Aggregate { class, fields: &fields, filter: Some(&filter), ..Default::default() };
        let mut gs = c.aggregate(&a).unwrap();
        let mut g = gs.next().unwrap().unwrap();
        assert!(g.count().unwrap() >= 50);
        assert!(g.number("n", "maximum").unwrap().unwrap() <= 49.0);
        let mut k = 0;
        g.top_occurrences("name", |v, n| {
            assert!(matches!(v, Value::Str(_)));
            k += n;
        })
        .unwrap();
        assert!(k > 0);
        let r =
            Reference { class: &refs, id: &f.ids[0], property: "to", to_class: class, to_id: &f.ids[i], tenant: "" };
        c.add_reference(&r).unwrap();
        let req = GetRequest { class: &refs, references: &rp, ..Default::default() };
        let mut n = 0;
        c.search(&req).unwrap().next().unwrap().unwrap().references("to", |id, _| n += id.len()).unwrap();
        assert!(n >= 36);
        c.delete_reference(&r).unwrap();
        if rbac {
            assert!(c.role("admin").unwrap().is_some());
        }
    };
    extra(&mut c, 3);
    let n = allocs(|i| extra(&mut c, i));
    assert_eq!(n, 0, "aggregate, references, role");
    c.delete_class(&refs).unwrap();
    c.delete_class(class).unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str) {
    use dbio_weaviate::kinetio::Conn;
    let url = url.to_owned();
    kinetio::block_on(async move {
        let mut bc = dbio_weaviate::Conn::connect(&url).unwrap();
        let f = fixture(&mut bc);
        let class = f.class.as_str();
        let mut c = Conn::connect(&url).await.unwrap();
        let filter = Where::lt(&["n"], 50);
        let mut batch = Batch::with_capacity(16 << 10);
        // `allocs` takes a closure; the async runs are counted by hand.
        for i in 0..25 {
            if i == 5 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let obj =
                Object { class, id: &f.ids[i], properties: &f.props[i], vector: &f.vectors[i], ..Default::default() };
            c.replace(&obj).await.unwrap();
            assert!(c.get(class, &f.ids[i], "", false).await.unwrap().is_some());
            let req = GetRequest {
                class,
                properties: &["n"],
                near_vector: Some(NearVector { vector: &f.vectors[i], ..Default::default() }),
                filter: Some(&filter),
                limit: 10,
                ..Default::default()
            };
            let mut hits = c.search(&req).await.unwrap();
            while let Some(h) = hits.next().unwrap() {
                assert!(h.get::<i64, _>("n").unwrap() < 50);
            }
            assert!(c.count(class, None, "").await.unwrap() >= 100);
            let fields = [Metrics { property: "n", metrics: &["sum"] }];
            let a = Aggregate { class, fields: &fields, group_by: &["n"], limit: 5, ..Default::default() };
            let mut gs = c.aggregate(&a).await.unwrap();
            while let Some(mut g) = gs.next().unwrap() {
                assert!(g.number("n", "sum").unwrap().is_some());
            }
            for j in 0..10 {
                batch.add(&Object { class, id: &f.ids[j], properties: &f.props[j], ..Default::default() }).unwrap();
            }
            assert_eq!(c.batch_create(&mut batch).await.unwrap().failed(), 0);
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        drop(c);
        bc.delete_class(class).unwrap();
    });
}
