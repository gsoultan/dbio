//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless ARANGO_URL is set.

use dbio_arangodb::{CollectionOptions, Conn, QueryOptions, Row, WriteOptions};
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

fn read(r: &Row<'_>) -> usize {
    r.get::<i64, _>("n").unwrap() as usize + r.get::<&str, _>("name").unwrap().len() + r.json().len()
}

/// Keys and documents, made before counting, in a fresh database.
struct Fixture {
    db: String,
    keys: Vec<String>,
    docs: Vec<String>,
}

fn fixture(c: &mut Conn) -> Fixture {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let db = format!("dbio_alloc_{nanos}");
    c.create_database(&db).unwrap();
    c.use_database(&db).unwrap();
    c.create_collection("n", &CollectionOptions::default()).unwrap();
    c.execute("FOR i IN 0..99 INSERT {_key: CONCAT('k', i), n: i, name: CONCAT('name \"', i, '\" é')} INTO n", &())
        .unwrap();
    let keys: Vec<String> = (0..100).map(|i| format!("k{i}")).collect();
    let docs: Vec<String> = (0..100).map(|i| format!(r#"{{"n":{i},"name":"name \"{i}\" é"}}"#)).collect();
    Fixture { db, keys, docs }
}

const ALL: &str = "FOR d IN n SORT d.n RETURN d";
const ONE: &str = "FOR d IN n FILTER d.n == @n RETURN d";

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("ARANGO_URL").ok().filter(|u| !u.is_empty()) else { return };
    // In JSON, then in VelocyPack.
    let sep = if url.contains('?') {
        "&"
    } else if url.ends_with('/') {
        "?"
    } else {
        "/?"
    };
    for url in [url.clone(), format!("{url}{sep}format=velocypack")] {
        steady_state(&url);
        #[cfg(feature = "kinetio")]
        kinetio_steady_state(&url);
    }
}

fn steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let f = fixture(&mut c);
    let n = allocs(|i| {
        let m = c.replace_document("n", &f.keys[i], &f.docs[i], &WriteOptions::default()).unwrap();
        assert_eq!(m.key, f.keys[i]);
    });
    assert_eq!(n, 0, "replace");
    let n = allocs(|i| {
        let d = c.read_document("n", &f.keys[i]).unwrap();
        assert!(d.json.contains("\"n\":") && !d.rev.is_empty());
    });
    assert_eq!(n, 0, "read");
    let n = allocs(|i| {
        let m = c
            .update_document("n", &f.keys[i], r#"{"x":1}"#, &WriteOptions { return_new: true, ..Default::default() })
            .unwrap();
        assert!(m.new.contains("\"x\":1"));
    });
    assert_eq!(n, 0, "update");
    let n = allocs(|i| {
        let m = c.create_document("n", &f.docs[i], &WriteOptions::default()).unwrap();
        let key = m.key.len();
        assert!(key > 0);
    });
    assert_eq!(n, 0, "create");
    let n = allocs(|_| {
        let mut cur = c.query(ALL, &()).unwrap();
        let mut total = 0;
        while let Some(r) = cur.next().unwrap() {
            total += read(&r);
        }
        assert!(total > 0);
    });
    assert_eq!(n, 0, "query");
    let n = allocs(|i| {
        let mut cur = c.query(ONE, &(("n", i as i64),)).unwrap();
        assert_eq!(cur.next().unwrap().unwrap().get::<i64, _>("n").unwrap(), i as i64);
    });
    assert_eq!(n, 0, "query with a bind variable");
    let n =
        allocs(|i| assert_eq!(c.query_scalar::<i64, _>("RETURN @a + 1", &(("a", i as i64),)).unwrap(), i as i64 + 1));
    assert_eq!(n, 0, "query_scalar");
    // Batches of 30, by the cursor, and a cursor left open.
    let opts = QueryOptions { batch_size: 30, ..Default::default() };
    let n = allocs(|_| {
        let mut cur = c.query_with(ALL, &(), &opts).unwrap();
        let mut count = 0;
        while let Some(r) = cur.next().unwrap() {
            read(&r);
            count += 1;
        }
        assert!(count >= 100);
        let mut cur = c.query_with(ALL, &(), &opts).unwrap();
        cur.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "batches");
    c.create_collection("many", &dbio_arangodb::CollectionOptions::default()).unwrap();
    let docs: String =
        format!("[{}]", (0..20).map(|k| format!(r#"{{"_key":"m{k}","v":{k}}}"#)).collect::<Vec<_>>().join(","));
    let lines: String = (0..20).map(|k| format!("{{\"_key\":\"l{k}\",\"v\":{k}}}\n")).collect();
    c.create_documents("many", &docs, &WriteOptions::default()).unwrap();
    let n = allocs(|_| {
        let b = c.replace_documents("many", &docs, &WriteOptions::default()).unwrap();
        assert_eq!(b.errors, 0);
        let st = c
            .import(
                "many",
                &lines,
                &dbio_arangodb::ImportOptions {
                    on_duplicate: dbio_arangodb::OnDuplicate::Replace,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(st.errors, 0);
    });
    assert_eq!(n, 0, "many documents and import");
    let opts = dbio_arangodb::TransactionOptions { write: &["many"], ..Default::default() };
    let n = allocs(|i| {
        c.begin_transaction(&opts).unwrap();
        c.update_document("many", "m1", r#"{"t":1}"#, &WriteOptions::default()).unwrap();
        if i % 2 == 0 { c.commit().unwrap() } else { c.abort().unwrap() }
    });
    assert_eq!(n, 0, "stream transactions");

    // A poll stream: batches of 10 read through, a poll after each.
    c.create_collection("ev", &CollectionOptions::default()).unwrap();
    c.execute("FOR i IN 0..299 INSERT {_key: CONCAT('e', i), seq: FLOOR(i / 3)} INTO ev", &()).unwrap();
    let mut s = Conn::connect(url).unwrap();
    s.use_database(&f.db).unwrap();
    let mut o = dbio_arangodb::PollOptions::new("ev", "seq");
    o.from_beginning().batch(10);
    let mut s = s.poll_stream(&o).unwrap();
    let mut pos = String::with_capacity(64);
    let n = allocs(|_| {
        for _ in 0..10 {
            let ch = s.next().unwrap();
            pos.clear();
            ch.write_position(&mut pos).unwrap();
            assert!(ch.json().contains("seq"));
        }
    });
    assert_eq!(n, 0, "poll stream");
    drop(s);
    c.use_database("_system").unwrap();
    c.drop_database(&f.db).unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str) {
    use dbio_arangodb::kinetio::Conn;
    let url = url.to_owned();
    kinetio::block_on(async move {
        let mut bc = dbio_arangodb::Conn::connect(&url).unwrap();
        let f = fixture(&mut bc);
        let mut c = Conn::connect(&url).await.unwrap();
        c.use_database(&f.db).await.unwrap();
        let opts = QueryOptions { batch_size: 30, ..Default::default() };
        // `allocs` takes a closure; the async runs are counted by hand.
        for i in 0..25 {
            if i == 5 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            c.replace_document("n", &f.keys[i], &f.docs[i], &WriteOptions::default()).await.unwrap();
            assert!(c.read_document("n", &f.keys[i]).await.unwrap().json.contains("\"n\":"));
            let mut cur = c.query_with(ALL, &(), &opts).await.unwrap();
            let mut total = 0;
            while let Some(r) = cur.next().await.unwrap() {
                total += read(&r);
            }
            assert!(total > 0);
            let mut cur = c.query(ONE, &(("n", i as i64),)).await.unwrap();
            assert!(cur.next().await.unwrap().is_some());
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");

        bc.create_collection("ev", &CollectionOptions::default()).unwrap();
        bc.execute("FOR i IN 0..299 INSERT {_key: CONCAT('e', i), seq: FLOOR(i / 3)} INTO ev", &()).unwrap();
        let mut s = Conn::connect(&url).await.unwrap();
        s.use_database(&f.db).await.unwrap();
        let mut o = dbio_arangodb::PollOptions::new("ev", "seq");
        o.from_beginning().batch(10);
        let mut s = s.poll_stream(&o).await.unwrap();
        for i in 0..250 {
            if i == 50 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            assert!(s.next().await.unwrap().json().contains("seq"));
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
        drop(s);
        drop(c);
        bc.use_database("_system").unwrap();
        bc.drop_database(&f.db).unwrap();
    });
}
