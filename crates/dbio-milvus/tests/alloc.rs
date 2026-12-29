//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless MILVUS_URL is set.

use dbio_milvus::{
    CollectionOptions, Column, Conn, ConsistencyLevel, DataType, Field, HybridSearch, Id, Index, PollOptions, Query,
    QueryIterator, Ranker, Schema, Search, SearchIterator, SparseVector,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// Set on the test's own thread: libtest's notice that a test has run
    /// over 60 seconds allocates on its main thread, and is not ours.
    static MINE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn counting() -> bool {
    ON.load(Ordering::Relaxed) && MINE.try_with(|m| m.get()).unwrap_or(false)
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if counting() {
            counted(l.size());
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if counting() {
            counted(n);
        }
        unsafe { System.realloc(p, l, n) }
    }
}

/// Counts an allocation and, for the first few, prints where it came from,
/// so a failure in CI says what allocated. Counting is off while printing.
fn counted(size: usize) {
    if ALLOCS.fetch_add(1, Ordering::Relaxed) < 3 {
        ON.store(false, Ordering::Relaxed);
        eprintln!("allocation of {size} bytes:\n{}", std::backtrace::Backtrace::force_capture());
        ON.store(true, Ordering::Relaxed);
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
    ids: Vec<i64>,
    flat: Vec<f32>,
    names: Vec<String>,
}

const FIELDS: [Field<'static>; 5] = [
    Field {
        name: "id",
        description: "",
        data_type: DataType::INT64,
        primary_key: true,
        auto_id: false,
        dim: 0,
        max_length: 0,
        element_type: DataType::NONE,
        max_capacity: 0,
        partition_key: false,
        nullable: false,
    },
    Field {
        name: "name",
        description: "",
        data_type: DataType::VARCHAR,
        primary_key: false,
        auto_id: false,
        dim: 0,
        max_length: 64,
        element_type: DataType::NONE,
        max_capacity: 0,
        partition_key: false,
        nullable: false,
    },
    Field {
        name: "n",
        description: "",
        data_type: DataType::INT64,
        primary_key: false,
        auto_id: false,
        dim: 0,
        max_length: 0,
        element_type: DataType::NONE,
        max_capacity: 0,
        partition_key: false,
        nullable: false,
    },
    Field {
        name: "v",
        description: "",
        data_type: DataType::FLOAT_VECTOR,
        primary_key: false,
        auto_id: false,
        dim: 4,
        max_length: 0,
        element_type: DataType::NONE,
        max_capacity: 0,
        partition_key: false,
        nullable: false,
    },
    Field {
        name: "sv",
        description: "",
        data_type: DataType::SPARSE_FLOAT_VECTOR,
        primary_key: false,
        auto_id: false,
        dim: 0,
        max_length: 0,
        element_type: DataType::NONE,
        max_capacity: 0,
        partition_key: false,
        nullable: false,
    },
];

const IDX: [u32; 2] = [7, 3];
const VALS: [f32; 2] = [0.5, 1.0];

fn sparse(n: usize) -> Vec<SparseVector<'static>> {
    (0..n).map(|_| SparseVector { indices: &IDX, values: &VALS }).collect()
}

fn fixture(c: &mut Conn) -> Fixture {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let coll = format!("dbio_alloc_{nanos}");
    let opts = CollectionOptions { consistency: ConsistencyLevel::STRONG, ..Default::default() };
    c.create_collection(&Schema { name: &coll, fields: &FIELDS, ..Default::default() }, &opts).unwrap();
    c.create_index(&coll, "v", &Index { index_type: "FLAT", metric: "L2", ..Default::default() }).unwrap();
    c.create_index(&coll, "sv", &Index { index_type: "SPARSE_INVERTED_INDEX", metric: "IP", ..Default::default() })
        .unwrap();
    c.load_collection(&coll).unwrap();
    let ids: Vec<i64> = (0..100).collect();
    let flat: Vec<f32> = (0..100).flat_map(|i| [i as f32 + 1.0, 1.0, 0.5, 0.25]).collect();
    let names: Vec<String> = (0..100).map(|i| format!("name \"{i}\" é")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let sv = sparse(100);
    c.insert(
        &coll,
        "",
        &[
            Column::int64("id", &ids),
            Column::varchar("name", &refs),
            Column::int64("n", &ids),
            Column::float_vector("v", 4, &flat),
            Column::sparse("sv", &sv),
        ],
    )
    .unwrap();
    Fixture { coll, ids, flat, names }
}

fn q_of(flat: &[f32], i: usize) -> &[f32] {
    &flat[i * 4..i * 4 + 4]
}

// One test, counted on its own thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("MILVUS_URL").ok().filter(|u| !u.is_empty()) else { return };
    MINE.with(|m| m.set(true));
    let mut c = Conn::connect(&url).unwrap();
    let f = fixture(&mut c);
    let coll = f.coll.as_str();
    poll(&url, coll);
    #[cfg(feature = "kinetio")]
    kinetio_poll(&url, coll);
    let refs: Vec<&str> = f.names.iter().map(String::as_str).collect();
    let sv = sparse(10);

    let n = allocs(|i| {
        let r = i % 90;
        let cols = [
            Column::int64("id", &f.ids[r..r + 10]),
            Column::varchar("name", &refs[r..r + 10]),
            Column::int64("n", &f.ids[r..r + 10]),
            Column::float_vector("v", 4, &f.flat[r * 4..(r + 10) * 4]),
            Column::sparse("sv", &sv),
        ];
        assert_eq!(c.upsert(coll, "", &cols).unwrap().count, 10);
    });
    assert_eq!(n, 0, "upsert");
    // Several calls in flight at once.
    let calls: [(&str, &[u8]); 3] = [("/milvus.proto.milvus.MilvusService/GetVersion", &[]); 3];
    let n = allocs(|i| {
        let r = i % 80;
        let a = [
            Column::int64("id", &f.ids[r..r + 10]),
            Column::varchar("name", &refs[r..r + 10]),
            Column::int64("n", &f.ids[r..r + 10]),
            Column::float_vector("v", 4, &f.flat[r * 4..(r + 10) * 4]),
            Column::sparse("sv", &sv),
        ];
        let b = [
            Column::int64("id", &f.ids[r + 10..r + 20]),
            Column::varchar("name", &refs[r + 10..r + 20]),
            Column::int64("n", &f.ids[r + 10..r + 20]),
            Column::float_vector("v", 4, &f.flat[(r + 10) * 4..(r + 20) * 4]),
            Column::sparse("sv", &sv),
        ];
        let batches: [&[Column]; 4] = [&a, &b, &a, &b];
        let mut k = 0;
        c.upsert_many(coll, "", &batches, |_, m| {
            assert_eq!(m.unwrap().count, 10);
            k += 1;
        })
        .unwrap();
        assert_eq!(k, 4);
        c.invoke_many(&calls, |_, r| assert!(!r.unwrap().is_empty())).unwrap();
    });
    assert_eq!(n, 0, "several calls in flight");
    let n = allocs(|i| {
        let q: &[f32] = &f.flat[i * 4..i * 4 + 4];
        let s = Search {
            field: "v",
            vectors: &[q],
            limit: 10,
            filter: "n < 50",
            output_fields: &["name", "n"],
            ..Default::default()
        };
        let mut hits = c.search(coll, &s).unwrap();
        let mut k = 0;
        while let Some(h) = hits.next() {
            assert!(h.fields.get::<i64>("n").unwrap() < 50);
            assert!(h.fields.get::<&str>("name").unwrap().starts_with("name"));
            assert!(matches!(h.id, Id::Int(_)));
            k += 1;
        }
        assert_eq!(k, 10);
    });
    assert_eq!(n, 0, "search");
    let n = allocs(|_| {
        let q = [SparseVector { indices: &[3, 7], values: &[1.0, 1.0] }];
        let s = Search { field: "sv", sparse: &q, limit: 5, ..Default::default() };
        assert_eq!(c.search(coll, &s).unwrap().len(), 5);
    });
    assert_eq!(n, 0, "sparse search");
    let n = allocs(|i| {
        let rs =
            c.query(coll, &Query { filter: "id < 20", output_fields: &["name", "v"], ..Default::default() }).unwrap();
        assert_eq!(rs.len(), 20);
        let names = rs.column("name").unwrap();
        assert_eq!(names.iter().count(), 20);
        let v: dbio_milvus::Floats = rs.row(i % 20).get("v").unwrap();
        assert_eq!(v.len(), 4);
    });
    assert_eq!(n, 0, "query");
    let weights = [0.6, 0.4];
    let alias = format!("{coll}_a");
    c.create_alias(coll, &alias).unwrap();
    let mut qit = QueryIterator::new("id", 16);
    let mut sit = SearchIterator::new(8).limit(24);
    let mut extra = |c: &mut Conn, i: usize| {
        let q: &[f32] = &f.flat[i * 4..i * 4 + 4];
        let sq = [SparseVector { indices: &[3], values: &[1.0] }];
        let reqs = [
            Search { field: "v", vectors: &[q], limit: 10, ..Default::default() },
            Search { field: "sv", sparse: &sq, limit: 10, ..Default::default() },
        ];
        let ranker = if i.is_multiple_of(2) { Ranker::Rrf(60) } else { Ranker::Weighted(&weights) };
        // Eventual consistency: the data is long written, and strong reads wait
        // for the next time tick, slowing the test and nothing else.
        let ev = Some(ConsistencyLevel::EVENTUALLY);
        let h = HybridSearch {
            requests: &reqs,
            ranker,
            limit: 5,
            output_fields: &["n"],
            consistency: ev,
            ..Default::default()
        };
        let mut hits = c.hybrid_search(coll, &h).unwrap();
        let mut k = 0;
        while let Some(h) = hits.next() {
            k += h.fields.get::<i64>("n").unwrap() + 1;
        }
        assert!(k > 0);
        qit.reset();
        let mut rows = 0;
        let q = Query { filter: "n >= 10", output_fields: &["name"], consistency: ev, ..Default::default() };
        while let Some(page) = c.query_next(coll, &q, &mut qit).unwrap() {
            rows += page.len();
        }
        assert_eq!(rows, 90);
        sit.reset();
        let s = Search { field: "v", vectors: &[q_of(&f.flat, i)], limit: 1, consistency: ev, ..Default::default() };
        let mut hits = 0;
        while let Some(page) = c.search_next(coll, &s, &mut sit).unwrap() {
            hits += page.len();
        }
        assert_eq!(hits, 24);
        assert_eq!(c.describe_alias(&alias).unwrap(), coll);
        assert!(c.aliases(coll).unwrap().next().unwrap().is_some());
    };
    extra(&mut c, 3);
    let n = allocs(|i| extra(&mut c, i));
    assert_eq!(n, 0, "hybrid search, iterators, aliases");
    c.drop_alias(&alias).unwrap();
    let n = allocs(|i| {
        let _ = c.delete(coll, "", if i % 2 == 0 { "id == 99" } else { "id == 98" }).unwrap();
    });
    assert_eq!(n, 0, "delete");
    let n = allocs(|_| {
        assert!(c.has_collection(coll).unwrap());
        assert_eq!(c.load_state(coll).unwrap(), dbio_milvus::LoadState::Loaded);
        assert!(!c.version().unwrap().is_empty());
    });
    assert_eq!(n, 0, "has_collection, load_state, version");
    // gRPC compression: upserts sent gzipped, and results that come back
    // gzipped, allocate nothing either.
    let sep = if url.contains('?') { '&' } else { '?' };
    let mut z = Conn::connect(&format!("{url}{sep}compress=gzip")).unwrap();
    let sv50 = sparse(50);
    let n = allocs(|i| {
        let r = i % 50;
        let cols = [
            Column::int64("id", &f.ids[r..r + 50]),
            Column::varchar("name", &refs[r..r + 50]),
            Column::int64("n", &f.ids[r..r + 50]),
            Column::float_vector("v", 4, &f.flat[r * 4..(r + 50) * 4]),
            Column::sparse("sv", &sv50),
        ];
        assert_eq!(z.upsert(coll, "", &cols).unwrap().count, 50);
        let rs = z
            .query(coll, &Query { filter: "id >= 0", output_fields: &["name", "v"], limit: 100, ..Default::default() })
            .unwrap();
        assert!(rs.len() >= 90);
    });
    assert_eq!(n, 0, "gzip");
    drop(z);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url, &f);
    c.drop_collection(coll).unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str, f: &Fixture) {
    use dbio_milvus::kinetio::Conn;
    let url = url.to_owned();
    let coll = f.coll.as_str();
    let refs: Vec<&str> = f.names.iter().map(String::as_str).collect();
    let sv = sparse(10);
    kinetio::block_on(async move {
        let mut c = Conn::connect(&url).await.unwrap();
        let mut qit = QueryIterator::new("id", 32);
        let ev = Some(ConsistencyLevel::EVENTUALLY);
        // `allocs` takes a closure; the async runs are counted by hand.
        for i in 0..25 {
            if i == 5 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let r = i % 90;
            let cols = [
                Column::int64("id", &f.ids[r..r + 10]),
                Column::varchar("name", &refs[r..r + 10]),
                Column::int64("n", &f.ids[r..r + 10]),
                Column::float_vector("v", 4, &f.flat[r * 4..(r + 10) * 4]),
                Column::sparse("sv", &sv),
            ];
            c.upsert(coll, "", &cols).await.unwrap();
            let batches: [&[Column]; 3] = [&cols, &cols, &cols];
            c.upsert_many(coll, "", &batches, |_, m| assert_eq!(m.unwrap().count, 10)).await.unwrap();
            let q: &[f32] = &f.flat[i * 4..i * 4 + 4];
            let s = Search { field: "v", vectors: &[q], limit: 10, output_fields: &["name"], ..Default::default() };
            let mut hits = c.search(coll, &s).await.unwrap();
            while let Some(h) = hits.next() {
                assert!(h.fields.get::<&str>("name").unwrap().starts_with("name"));
            }
            let rs =
                c.query(coll, &Query { filter: "id < 20", output_fields: &["n"], ..Default::default() }).await.unwrap();
            assert_eq!(rs.len(), 20);
            assert!(c.has_collection(coll).await.unwrap());
            let sq = [SparseVector { indices: &[7], values: &[1.0] }];
            let reqs = [
                Search { field: "v", vectors: &[q], limit: 10, ..Default::default() },
                Search { field: "sv", sparse: &sq, limit: 10, ..Default::default() },
            ];
            let h = HybridSearch { requests: &reqs, limit: 3, consistency: ev, ..Default::default() };
            assert_eq!(c.hybrid_search(coll, &h).await.unwrap().len(), 3);
            qit.reset();
            let q = Query { output_fields: &["n"], consistency: ev, ..Default::default() };
            let mut rows = 0;
            while let Some(page) = c.query_next(coll, &q, &mut qit).await.unwrap() {
                rows += page.len();
            }
            assert!(rows >= 98);
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
    });
}

fn poll_options(coll: &str) -> PollOptions {
    let mut o = PollOptions::new(coll, "id");
    o.fields(&["name", "n"]).from_beginning().batch(4).interval(std::time::Duration::from_millis(5));
    o
}

/// 25 polls of 4 rows: the fixture's 100.
fn poll(url: &str, coll: &str) {
    let c = Conn::connect(url).unwrap();
    let mut s = c.poll_stream(&poll_options(coll)).unwrap();
    let mut text = String::with_capacity(64);
    let mut want = 0;
    let n = allocs(|_| {
        let ch = s.next().unwrap();
        assert_eq!(ch.len(), 4);
        for i in 0..ch.len() {
            assert_eq!(ch.row(i).get::<i64>("id").unwrap(), want);
            let _: &str = ch.row(i).get("name").unwrap();
            ch.op(i).unwrap();
            text.clear();
            ch.write_position(i, &mut text).unwrap();
            want += 1;
        }
    });
    assert_eq!(n, 0, "poll stream");
}

#[cfg(feature = "kinetio")]
fn kinetio_poll(url: &str, coll: &str) {
    use dbio_milvus::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect(url).await.unwrap();
        let mut s = c.poll_stream(&poll_options(coll)).await.unwrap();
        let mut text = String::with_capacity(64);
        for k in 0..25 {
            if k == 5 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let ch = s.next().await.unwrap();
            for i in 0..ch.len() {
                text.clear();
                ch.write_position(i, &mut text).unwrap();
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
    });
}
