//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless HIVE_URL is set.

use dbio_hive::{Config, Conn, PollOptions, Row};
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

/// Runs `f` a few times to warm up, then counts what 30 more runs allocate.
fn allocs(mut f: impl FnMut(i64)) -> u64 {
    for i in 0..5 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 0..30 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

fn read(r: &Row<'_>) -> (i64, usize) {
    (r.get("pos").unwrap(), r.get::<&str, _>("s").unwrap().len())
}

const MANY: &str = "SELECT pos, concat('customer', cast(pos AS STRING)) s, CAST(pos AS DOUBLE) d \
                    FROM (SELECT posexplode(split(space(299), ' ')) AS (pos, v)) t";

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("HIVE_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut cfg: Config = url.parse().unwrap();
    // Batches of 100: the rows span three.
    cfg.fetch_size(100);
    steady_state(&cfg);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
    let t = format!("dbio_allocpoll_{}", std::process::id());
    let mut c = Conn::connect_config(&cfg).unwrap();
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {t} (seq INT, k STRING)"), &()).unwrap();
    c.execute(
        &format!(
            "INSERT INTO {t} SELECT pos, concat('k', cast(pos AS STRING)) \
             FROM (SELECT posexplode(split(space(2399), ' ')) AS (pos, v)) x"
        ),
        &(),
    )
    .unwrap();
    poll(&cfg, &t);
    #[cfg(feature = "kinetio")]
    kinetio_poll(&cfg, &t);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    // The same over HTTP, when a server for it is given.
    if let Some(url) = std::env::var("HIVE_HTTP_URL").ok().filter(|u| !u.is_empty()) {
        let mut cfg: Config = url.parse().unwrap();
        cfg.fetch_size(100);
        steady_state(&cfg);
        #[cfg(feature = "kinetio")]
        kinetio_steady_state(&cfg);
    }
}

fn steady_state(cfg: &Config) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "a scalar");
    let n = allocs(|i| {
        let (a, b, s): (i64, f64, &str) = {
            let mut rows = c.query("SELECT ?, ?, ?", &(i, 1.5, "it's")).unwrap();
            let r = rows.next().unwrap().unwrap();
            let v = (r.get(0).unwrap(), r.get(1).unwrap(), r.get::<&str, _>(2).unwrap());
            assert_eq!(v.2, "it's");
            (v.0, v.1, "it's")
        };
        assert_eq!((a, b, s), (i, 1.5, "it's"));
    });
    assert_eq!(n, 0, "a row of parameters");
    let n = allocs(|_| {
        let mut rows = c.query(MANY, &()).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            k += read(&r).0;
        }
        assert_eq!(k, 299 * 300 / 2);
    });
    assert_eq!(n, 0, "300 rows");
    let n = allocs(|_| {
        let k = c.for_each(MANY, &(), |r| read(r).1.ge(&9).then_some(()).ok_or(dbio_hive::Error::NoRows)).unwrap();
        assert_eq!(k, 300);
    });
    assert_eq!(n, 0, "for_each");
    let n = allocs(|_| {
        // Dropped part-way: closed and drained with the next call.
        let mut rows = c.query(MANY, &()).unwrap();
        rows.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "rows dropped early");
    let n = allocs(|_| c.execute("SET hive.exec.parallel=true", &()).unwrap());
    assert_eq!(n, 0, "execute");
    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");
    let n = allocs(|i| {
        // Submitted, waited on, its log and its row read.
        c.submit("SELECT ? + 2", &(i,)).unwrap();
        c.wait(|_| {}).unwrap();
        c.logs(|l| assert!(!l.is_empty())).unwrap();
        let mut rows = c.results().unwrap();
        assert_eq!(rows.next().unwrap().unwrap().get::<i64, _>(0).unwrap(), i + 2);
    });
    assert_eq!(n, 0, "submit, wait, logs and results");
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config) {
    use dbio_hive::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..10 {
                let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).await.unwrap();
                assert_eq!(v, i + 1);
                let mut rows = c.query(MANY, &()).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    k += read(&r).0;
                }
                assert_eq!(k, 299 * 300 / 2);
                c.execute("SET hive.exec.parallel=true", &()).await.unwrap();
                c.ping().await.unwrap();
                c.submit("SELECT ? + 2", &(i,)).await.unwrap();
                c.wait(|_| {}).await.unwrap();
                let mut rows = c.results().await.unwrap();
                assert_eq!(rows.next().await.unwrap().unwrap().get::<i64, _>(0).unwrap(), i + 2);
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        c.close().await.unwrap();
    });
}

fn poll_options(table: &str) -> PollOptions {
    let mut o = PollOptions::new(table, "seq");
    o.from_beginning().batch(600).interval(Duration::from_millis(5));
    o
}

/// 110 runs of 10 changes: 1100 rows in batches of 100, over two polls.
fn poll(cfg: &Config, table: &str) {
    let c = Conn::connect_config(cfg).unwrap();
    let mut s = c.poll_stream(&poll_options(table)).unwrap();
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
fn kinetio_poll(cfg: &Config, table: &str) {
    use dbio_hive::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect_config(cfg).await.unwrap();
        let mut s = c.poll_stream(&poll_options(table)).await.unwrap();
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
