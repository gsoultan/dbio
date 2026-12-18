//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless WEAVIATE_URL is set.

use dbio_weaviate::{Batch, Conn, GetRequest, NearVector, Object, Where};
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
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url);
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
