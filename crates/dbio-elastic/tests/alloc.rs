//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless ELASTIC_URL (or OPENSEARCH_URL) is set.

use dbio_elastic::{Bulk, Config, Conn, Refresh, Row};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);
static FIRST: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

fn count(size: usize) {
    if ON.swap(false, Ordering::SeqCst) {
        if ALLOCS.fetch_add(1, Ordering::SeqCst) == 0 {
            let at = format!("{size} bytes at\n{}", std::backtrace::Backtrace::force_capture());
            if let Ok(mut f) = FIRST.lock() {
                *f = at;
            }
        }
        ON.store(true, Ordering::SeqCst);
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        count(n);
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

fn read(r: &Row<'_>) -> usize {
    r.get::<i64, _>(0).unwrap() as usize + r.get::<&str, _>(1).unwrap().len()
}

/// Ids, documents and queries, made before counting.
struct Fixture {
    index: String,
    ids: Vec<String>,
    docs: Vec<String>,
    sql: String,
    sql_param: String,
}

fn fixture(c: &mut Conn) -> Fixture {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let index = format!("dbio_alloc_{nanos}");
    c.create_index(
        &index,
        r#"{"settings":{"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"long"},"name":{"type":"keyword"}}}}"#,
    )
    .unwrap();
    let ids: Vec<String> = (0..100).map(|i| format!("doc-{i}")).collect();
    let docs: Vec<String> = (0..100).map(|i| format!(r#"{{"n":{i},"name":"name \"{i}\" é"}}"#)).collect();
    let mut bulk = Bulk::new();
    for (id, doc) in ids.iter().zip(&docs) {
        bulk.index(&index, id, doc);
    }
    assert!(!c.bulk(&mut bulk, Refresh::WaitFor).unwrap().errors());
    let sql = format!("SELECT n, name FROM {index} ORDER BY n");
    let sql_param = format!("SELECT n, name FROM {index} WHERE n >= ? ORDER BY n");
    Fixture { index, ids, docs, sql, sql_param }
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    for v in ["ELASTIC_URL", "OPENSEARCH_URL"] {
        let Some(url) = std::env::var(v).ok().filter(|u| !u.is_empty()) else { continue };
        steady_state(&url);
        #[cfg(feature = "kinetio")]
        kinetio_steady_state(&url);
    }
}

fn steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let opensearch = c.info().unwrap().is_opensearch();
    let f = fixture(&mut c);
    let ix = f.index.as_str();
    let n = allocs(|i| {
        let w = c.index(ix, &f.ids[i], &f.docs[i], Refresh::No).unwrap();
        assert_eq!(w.result, "updated");
    });
    assert_eq!(n, 0, "index");
    let n = allocs(|i| assert_eq!(c.get(ix, &f.ids[i]).unwrap().unwrap(), f.docs[i]));
    assert_eq!(n, 0, "get");
    let n = allocs(|_| assert!(c.get(ix, "missing").unwrap().is_none()));
    assert_eq!(n, 0, "get a missing document");
    let n = allocs(|i| {
        let r = c.update(ix, &f.ids[i], r#"{"x":1}"#, false, Refresh::No).unwrap();
        assert!(r.version > 0);
    });
    assert_eq!(n, 0, "update");
    let n = allocs(|_| {
        let r = c.search(ix, r#"{"query":{"range":{"n":{"lt":50}}},"size":50,"sort":["n"]}"#).unwrap();
        assert_eq!(r.len(), 50);
        assert!(r.hits().all(|h| !h.source.is_empty() && h.id.starts_with("doc-")));
    });
    assert_eq!(n, 0, "search");
    let n = allocs(|_| assert_eq!(c.count(ix, "").unwrap(), 100));
    assert_eq!(n, 0, "count");
    let mut bulk = Bulk::with_capacity(16 << 10);
    let n = allocs(|i| {
        for j in 0..20 {
            bulk.index(ix, &f.ids[(i + j) % 100], &f.docs[(i + j) % 100]);
        }
        let r = c.bulk(&mut bulk, Refresh::No).unwrap();
        assert!(!r.errors() && r.len() == 20);
    });
    assert_eq!(n, 0, "bulk");
    let n = allocs(|_| {
        let mut s = c.scroll(ix, r#"{"size":30}"#, Duration::from_secs(30)).unwrap();
        let mut seen = 0;
        while let Some(p) = s.next().unwrap() {
            seen += p.len();
        }
        assert_eq!(seen, 100);
    });
    assert_eq!(n, 0, "scroll");
    let n = allocs(|_| {
        let mut rows = c.query(&f.sql, &()).unwrap();
        let mut total = 0;
        while let Some(r) = rows.next().unwrap() {
            total += read(&r);
        }
        assert!(total > 0);
    });
    assert_eq!(n, 0, "SQL rows");
    if !opensearch {
        let n = allocs(|i| {
            let mut rows = c.query(&f.sql_param, &(i as i64,)).unwrap();
            assert_eq!(rows.next().unwrap().unwrap().get::<i64, _>(0).unwrap(), i as i64);
        });
        assert_eq!(n, 0, "SQL with a parameter, dropped early");
    }
    // Pages of 30, by the cursor, and rows dropped with a cursor left open.
    let mut cfg: Config = url.parse().unwrap();
    cfg.fetch_size(30);
    let mut p = Conn::connect_config(&cfg).unwrap();
    let n = allocs(|_| {
        let mut rows = p.query(&f.sql, &()).unwrap();
        let mut count = 0;
        while let Some(r) = rows.next().unwrap() {
            read(&r);
            count += 1;
        }
        assert_eq!(count, 100);
        let mut rows = p.query(&f.sql, &()).unwrap();
        rows.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "SQL pages");

    // A point-in-time search to its end, and one left after a page.
    let n = allocs(|_| {
        let mut p = c.pit_search(ix, r#"{"size":30}"#, Duration::from_secs(30)).unwrap();
        let mut seen = 0;
        while let Some(page) = p.next().unwrap() {
            seen += page.len();
        }
        assert_eq!(seen, 100);
        let mut p = c.pit_search(ix, r#"{"size":30}"#, Duration::from_secs(30)).unwrap();
        assert_eq!(p.next().unwrap().unwrap().len(), 30);
    });
    assert_eq!(n, 0, "point-in-time search");
    let n = allocs(|i| {
        let ids = [f.ids[i].as_str(), "missing", f.ids[i + 1].as_str()];
        let r = c.mget(ix, &ids).unwrap();
        assert!(r.doc(0).unwrap().found && !r.doc(1).unwrap().found && r.doc(2).unwrap().found);
    });
    assert_eq!(n, 0, "mget");
    let mut ms = dbio_elastic::MultiSearch::with_capacity(4096);
    let n = allocs(|_| {
        ms.add(ix, r#"{"query":{"range":{"n":{"lt":10}}},"size":10}"#).add(ix, r#"{"size":0}"#);
        let mut r = c.msearch(&mut ms).unwrap();
        assert_eq!(r.get(0).unwrap().len(), 10);
        assert_eq!(r.get(1).unwrap().total(), 100);
    });
    assert_eq!(n, 0, "msearch");

    // Gzip both ways, and the nodes asked for before each request.
    let mut cfg: Config = url.parse().unwrap();
    cfg.compression(true).sniff_interval(Some(Duration::from_millis(1)));
    let mut g = Conn::connect_config(&cfg).unwrap();
    let mut bulk = Bulk::with_capacity(16 << 10);
    // The documents differ in size: every batch measured is sent once
    // first, so the buffers have met the largest packed body and answer.
    for i in 0..30 {
        for j in 0..20 {
            bulk.index(ix, &f.ids[(i + j) % 100], &f.docs[(i + j) % 100]);
        }
        assert!(!g.bulk(&mut bulk, Refresh::No).unwrap().errors());
        assert_eq!(g.search(ix, r#"{"size":100}"#).unwrap().len(), 100);
    }
    let n = allocs(|i| {
        for j in 0..20 {
            bulk.index(ix, &f.ids[(i + j) % 100], &f.docs[(i + j) % 100]);
        }
        assert!(!g.bulk(&mut bulk, Refresh::No).unwrap().errors());
        let r = g.search(ix, r#"{"size":100}"#).unwrap();
        assert_eq!(r.len(), 100);
        std::thread::sleep(Duration::from_millis(1));
    });
    assert_eq!(n, 0, "gzip and sniffing: {}", FIRST.lock().unwrap());
    c.delete_index(ix).unwrap();

    // A poll stream: batches of 10 read through, polls with search_after.
    let pix = poll_index(&mut c);
    let mut o = dbio_elastic::PollOptions::new(&pix, "seq");
    o.tiebreak("k").from_beginning().batch(10);
    let mut s = Conn::connect(url).unwrap().poll_stream(&o).unwrap();
    let n = allocs(|_| {
        for _ in 0..10 {
            let ch = s.next().unwrap();
            assert!(!ch.id().is_empty() && !ch.source().is_empty() && !ch.position_json().is_empty());
        }
    });
    assert_eq!(n, 0, "poll stream");
    c.delete_index(&pix).unwrap();
}

/// An index of 300 documents with a cursor and a tie-break, for polls.
fn poll_index(c: &mut Conn) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let ix = format!("dbio_apoll_{nanos}");
    c.create_index(&ix, r#"{"mappings":{"properties":{"seq":{"type":"long"},"k":{"type":"keyword"}}}}"#).unwrap();
    let mut bulk = Bulk::new();
    for i in 0..300 {
        bulk.index(&ix, &format!("p{i:03}"), &format!(r#"{{"seq":{},"k":"p{i:03}"}}"#, i / 3));
    }
    assert!(!c.bulk(&mut bulk, Refresh::WaitFor).unwrap().errors());
    ix
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str) {
    use dbio_elastic::kinetio::Conn;
    let url = url.to_owned();
    kinetio::block_on(async move {
        let mut c = Conn::connect(&url).await.unwrap();
        let mut bc = dbio_elastic::Conn::connect(&url).unwrap();
        let f = fixture(&mut bc);
        let ix = f.index.as_str();
        // `allocs` takes a closure; the async runs are counted by hand.
        for i in 0..5 {
            c.index(ix, &f.ids[i], &f.docs[i], Refresh::No).await.unwrap();
            c.get(ix, &f.ids[i]).await.unwrap().unwrap();
            c.search(ix, r#"{"size":20}"#).await.unwrap();
            let mut rows = c.query(&f.sql, &()).await.unwrap();
            while rows.next().await.unwrap().is_some() {}
        }
        let mut bulk = Bulk::with_capacity(16 << 10);
        for j in 0..10 {
            bulk.index(ix, &f.ids[j], &f.docs[j]);
        }
        c.bulk(&mut bulk, Refresh::No).await.unwrap();
        ALLOCS.store(0, Ordering::SeqCst);
        ON.store(true, Ordering::SeqCst);
        for i in 5..25 {
            assert_eq!(c.index(ix, &f.ids[i], &f.docs[i], Refresh::No).await.unwrap().result, "updated");
            assert_eq!(c.get(ix, &f.ids[i]).await.unwrap().unwrap(), f.docs[i]);
            assert_eq!(c.search(ix, r#"{"size":20}"#).await.unwrap().len(), 20);
            let mut rows = c.query(&f.sql, &()).await.unwrap();
            let mut total = 0;
            while let Some(r) = rows.next().await.unwrap() {
                total += read(&r);
            }
            assert!(total > 0);
            for j in 0..10 {
                bulk.index(ix, &f.ids[j], &f.docs[j]);
            }
            assert!(!c.bulk(&mut bulk, Refresh::No).await.unwrap().errors());
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");

        let pix = poll_index(&mut bc);
        let mut o = dbio_elastic::PollOptions::new(&pix, "seq");
        o.tiebreak("k").from_beginning().batch(10);
        let mut s = Conn::connect(&url).await.unwrap().poll_stream(&o).await.unwrap();
        for i in 0..250 {
            if i == 50 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let ch = s.next().await.unwrap();
            assert!(!ch.id().is_empty());
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
        bc.delete_index(&pix).unwrap();

        let mut ms = dbio_elastic::MultiSearch::with_capacity(4096);
        for (i, id) in f.ids.iter().take(30).enumerate() {
            if i == 5 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let mut p = c.pit_search(ix, r#"{"size":40}"#, Duration::from_secs(30)).await.unwrap();
            let mut seen = 0;
            while let Some(page) = p.next().await.unwrap() {
                seen += page.len();
            }
            assert_eq!(seen, 100);
            let r = c.mget(ix, &[id.as_str(), "missing"]).await.unwrap();
            assert!(r.doc(0).unwrap().found && !r.doc(1).unwrap().found);
            ms.add(ix, r#"{"size":5}"#).add(ix, r#"{"size":0}"#);
            let mut r = c.msearch(&mut ms).await.unwrap();
            assert_eq!(r.get(0).unwrap().len(), 5);
            assert_eq!(r.get(1).unwrap().total(), 100);
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio point in time, mget and msearch");
        c.delete_index(ix).await.unwrap();
    });
}
