//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless DRUID_URL is set.

use dbio_druid::{Conn, PollOptions, Row, Timestamp};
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
fn allocs(mut f: impl FnMut(i64)) -> u64 {
    for i in 0..5 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 0..20 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

fn read(r: &Row<'_>) -> (i64, usize) {
    (r.get("x").unwrap(), r.get::<&str, _>("s").unwrap().len())
}

/// 3000 rows, about 100 KiB: more than one read, chunked.
fn many() -> String {
    let list = |r: std::ops::RangeInclusive<i64>| r.map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    format!(
        "SELECT a.x * 1000 + b.y AS x, 'customer \"' || CAST(b.y AS VARCHAR) AS s, CAST(b.y AS DOUBLE) AS d, \
         TIMESTAMP '2026-01-02 03:04:05' AS t FROM UNNEST(ARRAY[{}]) AS a(x) CROSS JOIN UNNEST(ARRAY[{}]) AS b(y)",
        list(0..=2),
        list(1..=1000)
    )
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("DRUID_URL").ok().filter(|u| !u.is_empty()) else { return };
    steady_state(&url);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url);
    poll(&url);
    #[cfg(feature = "kinetio")]
    kinetio_poll(&url);
}

/// 2400 rows, a second apart, as a subquery.
fn poll_options() -> PollOptions {
    let list = (0..2400).map(|i: i64| i.to_string()).collect::<Vec<_>>().join(",");
    let rows = format!(
        "(SELECT MILLIS_TO_TIMESTAMP(1767225600000 + x * 1000) AS ts, x AS seq, 'k' || CAST(x AS VARCHAR) AS k \
         FROM UNNEST(ARRAY[{list}]) AS u(x))"
    );
    let mut o = PollOptions::new(&rows, "ts");
    o.tiebreak("seq").columns(&["k"]).from_beginning().batch(400).interval(std::time::Duration::from_millis(5));
    o
}

/// 110 runs of 10 changes: 1100 rows over three polls, the time cursor
/// sent back as a TIMESTAMP.
fn poll(url: &str) {
    let c = Conn::connect(url).unwrap();
    let mut s = c.poll_stream(&poll_options()).unwrap();
    let mut text = String::with_capacity(64);
    let mut want = 0;
    let n = allocs(|_| {
        for _ in 0..10 {
            let ch = s.next().unwrap();
            assert_eq!(ch.get::<i64, _>("seq").unwrap(), want);
            let _: &str = ch.get("k").unwrap();
            text.clear();
            ch.write_position(&mut text).unwrap();
            want += 1;
        }
    });
    assert_eq!(n, 0, "poll stream");
}

#[cfg(feature = "kinetio")]
fn kinetio_poll(url: &str) {
    use dbio_druid::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect(url).await.unwrap();
        let mut s = c.poll_stream(&poll_options()).await.unwrap();
        let mut text = String::with_capacity(64);
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for _ in 0..900 {
                let ch = s.next().await.unwrap();
                text.clear();
                ch.write_position(&mut text).unwrap();
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
    });
}

fn steady_state(url: &str) {
    let many = many();
    let mut c = Conn::connect(url).unwrap();
    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "a scalar");
    let n = allocs(|i| {
        let mut rows = c.query("SELECT ?, ?, ?, ?", &(i, 1.5, "it's \"q\"", Timestamp::from_millis(i))).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!(r.get::<i64, _>(0).unwrap(), i);
        assert_eq!(r.get::<f64, _>(1).unwrap(), 1.5);
        assert_eq!(r.get::<&str, _>(2).unwrap(), "it's \"q\"");
        assert_eq!(r.get::<Timestamp, _>(3).unwrap().millis, i);
    });
    assert_eq!(n, 0, "a row of parameters");
    let n = allocs(|_| {
        let mut rows = c.query(&many, &()).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            k += read(&r).0;
            assert_eq!(r.get::<Timestamp, _>("t").unwrap().millis % 1000, 0);
        }
        assert_eq!(k, (0..3).map(|a| (1..=1000).map(|b| a * 1000 + b).sum::<i64>()).sum::<i64>());
    });
    assert_eq!(n, 0, "3000 rows");
    let n = allocs(|_| {
        let k = c.for_each(&many, &(), |r| read(r).1.ge(&9).then_some(()).ok_or(dbio_druid::Error::NoRows)).unwrap();
        assert_eq!(k, 3000);
    });
    assert_eq!(n, 0, "for_each");
    let n = allocs(|_| {
        // Dropped part-way: read past with the next request.
        let mut rows = c.query(&many, &()).unwrap();
        rows.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "rows dropped early");
    let n = allocs(|_| {
        assert_eq!(c.execute("SELECT 1", &()).unwrap(), 1);
    });
    assert_eq!(n, 0, "execute");
    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");
    let n = allocs(|i| {
        c.set_context_json("sqlTimeZone", if i % 2 == 0 { "\"UTC\"" } else { "\"Asia/Jakarta\"" }).unwrap();
        let h: i64 = c.query_scalar("SELECT EXTRACT(HOUR FROM MILLIS_TO_TIMESTAMP(0))", &()).unwrap();
        assert_eq!(h, if i % 2 == 0 { 0 } else { 7 });
    });
    assert_eq!(n, 0, "per-client context");
    c.clear_context();
    let id = c
        .submit("SELECT x, 'v' || CAST(x AS VARCHAR) AS s FROM (VALUES (1), (2), (3)) AS t(x)", &())
        .unwrap()
        .id
        .clone();
    c.wait_statement(&id, std::time::Duration::from_secs(240)).unwrap();
    let n = allocs(|_| {
        assert_eq!(c.statement(&id).unwrap().rows, 3);
        let mut rows = c.results(&id).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            k += r.get::<i64, _>(0).unwrap();
            assert_eq!(r.get::<&str, _>(1).unwrap().len(), 2);
        }
        assert_eq!(k, 6);
        let mut rows = c.results_page(&id, 0).unwrap();
        rows.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "a statement's status and results");
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str) {
    use dbio_druid::kinetio::Conn;
    let many = many();
    kinetio::block_on(async {
        let mut c = Conn::connect(url).await.unwrap();
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..5 {
                let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).await.unwrap();
                assert_eq!(v, i + 1);
                let mut rows = c.query(&many, &()).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    k += read(&r).0;
                }
                assert!(k > 0);
                let mut rows = c.query(&many, &()).await.unwrap();
                rows.next().await.unwrap().unwrap();
                c.execute("SELECT 1", &()).await.unwrap();
                c.ping().await.unwrap();
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        c.close().await.unwrap();
    });
}
