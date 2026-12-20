//! Once warm, a poll stream allocates nothing: polls built and sent, rows
//! read as changes, cursors kept, empty polls waited out. Counted with a
//! global allocator, on the blocking and the kinetio API; skipped unless
//! CLICKHOUSE_URL is set.

use dbio_clickhouse::cdc::{Op, PollOptions};
use dbio_clickhouse::{Config, Conn};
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

fn counted<T>(f: impl FnOnce() -> T) -> (T, u64) {
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    let r = f();
    ON.store(false, Ordering::SeqCst);
    (r, ALLOCS.load(Ordering::SeqCst))
}

const ROWS: u64 = 2000;

fn options(t: &str) -> PollOptions {
    let mut o = PollOptions::new(t, &["ts", "id"]);
    o.from_beginning().batch(100).interval(Duration::from_millis(1)).key(&["id"]);
    o
}

// One test, so the counter sees one thread only.
#[test]
fn polling_allocates_nothing() {
    let Some(url) = std::env::var("CLICKHOUSE_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&url).unwrap();
    let t = format!("dbio_cdc_alloc_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {t} (ts DateTime64(6), id UInt64, v String) ENGINE = MergeTree ORDER BY id"), &())
        .unwrap();
    c.execute(
        &format!(
            "INSERT INTO {t} SELECT toDateTime64('2026-01-01 00:00:00', 6) + toIntervalMicrosecond(intDiv(number, 3)), number, \
             repeat('x', 40) FROM numbers({ROWS})"
        ),
        &(),
    )
    .unwrap();
    for compress in [false, true] {
        let mut cfg: Config = url.parse().unwrap();
        cfg.compress(compress);
        let mut s = Conn::connect_config(&cfg).unwrap().poll_stream(&options(&t)).unwrap();
        let mut pos = String::with_capacity(64);
        let mut read = |s: &mut dbio_clickhouse::PollStream, n: u64| {
            let mut sum = 0u64;
            for _ in 0..n {
                let ch = s.next().unwrap();
                assert_eq!(ch.op(), Op::Insert);
                sum += ch.get::<u64, _>("id").unwrap() + ch.get::<&str, _>("v").unwrap().len() as u64;
                sum += ch.key().count() as u64;
                pos.clear();
                ch.write_position(&mut pos).unwrap();
            }
            sum
        };
        read(&mut s, 500);
        let (_, n) = counted(|| read(&mut s, 1000));
        assert_eq!(n, 0, "poll rows, compress {compress}");
        read(&mut s, ROWS - 1500);
        // Caught up: empty polls, and the waits between them.
        assert!(s.next_timeout(Duration::from_millis(20)).unwrap().is_none());
        let (_, n) = counted(|| {
            for _ in 0..20 {
                assert!(s.next_timeout(Duration::from_millis(3)).unwrap().is_none());
            }
        });
        assert_eq!(n, 0, "empty polls, compress {compress}");
        #[cfg(feature = "kinetio")]
        kinetio_polling(&cfg, &t);
    }
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[cfg(feature = "kinetio")]
fn kinetio_polling(cfg: &Config, t: &str) {
    use dbio_clickhouse::kinetio::{Conn, PollStream};
    kinetio::block_on(async {
        let mut s = Conn::connect_config(cfg).await.unwrap().poll_stream(&options(t)).await.unwrap();
        async fn read(s: &mut PollStream, n: u64) -> u64 {
            let mut sum = 0u64;
            for _ in 0..n {
                let ch = s.next().await.unwrap();
                sum += ch.get::<u64, _>("id").unwrap() + ch.get::<&str, _>("v").unwrap().len() as u64;
            }
            sum
        }
        read(&mut s, 500).await;
        ALLOCS.store(0, Ordering::SeqCst);
        ON.store(true, Ordering::SeqCst);
        read(&mut s, 1000).await;
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll rows");
        read(&mut s, ROWS - 1500).await;
        assert!(s.next_timeout(Duration::from_millis(20)).await.unwrap().is_none());
        ALLOCS.store(0, Ordering::SeqCst);
        ON.store(true, Ordering::SeqCst);
        for _ in 0..20 {
            assert!(s.next_timeout(Duration::from_millis(3)).await.unwrap().is_none());
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio empty polls");
    });
}
