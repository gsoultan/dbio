//! Once warm, reading a changefeed allocates nothing: changes held, sorted,
//! handed on and read, and resolved timestamps. Against a fake node.

mod fake;

use dbio_cockroach::ChangefeedStream;
use dbio_cockroach::changefeed::{ChangefeedOptions, Event};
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

const BLOCKS: usize = 200;
const PER: usize = 10;

/// Blocks of ten changes out of order, inserts and updates, each followed
/// by its resolved timestamp.
fn feed() -> Vec<u8> {
    let mut b = Vec::new();
    for blk in 0..BLOCKS {
        let base = 1_000 + blk as i64 * 100;
        for i in (0..PER).rev() {
            let at = base + i as i64;
            let v = if i % 2 == 0 {
                format!(
                    r#"{{"after": {{"id": {i}, "v": "row {at}", "n": {at}}}, "before": null, "updated": "{at}.0000000000"}}"#
                )
            } else {
                format!(
                    r#"{{"after": {{"id": {i}, "v": "row {at}", "n": {at}}}, "before": {{"id": {i}, "v": "old", "n": 1}}, "updated": "{at}.0000000000"}}"#
                )
            };
            b.extend(fake::feed_row(Some("db.public.t"), &format!("[{i}]"), &v));
        }
        b.extend(fake::feed_row(None, "", &format!(r#"{{"resolved":"{}.0000000000"}}"#, base + 50)));
    }
    b
}

fn read(s: &mut ChangefeedStream, blocks: usize) -> i64 {
    let mut sum = 0;
    let mut got = 0;
    while got < blocks {
        match s.next().unwrap() {
            Event::Change(c) => {
                let a = c.after().unwrap();
                sum += a.get("n").and_then(|n| n.as_i64()).unwrap_or(0);
                sum += a.get("v").and_then(|v| v.as_str()).map_or(0, |v| v.len() as i64);
                sum += c.key_value("id").and_then(|k| k.as_i64()).unwrap_or(0);
                if let Some(b) = c.before() {
                    sum += b.columns().count() as i64;
                }
            }
            Event::Resolved(_) => got += 1,
        }
    }
    sum
}

#[test]
fn reading_a_feed_allocates_nothing() {
    let f = fake::serve(vec![vec![fake::Step::Raw(feed())]], false);
    let mut o = ChangefeedOptions::new(&["t"]);
    o.resolved(Duration::from_millis(100));
    let mut s = ChangefeedStream::connect(&fake::url(f.port), &o).unwrap();
    assert!(read(&mut s, BLOCKS / 2) > 0);
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    let sum = read(&mut s, BLOCKS / 2);
    ON.store(false, Ordering::SeqCst);
    assert!(sum > 0);
    let n = ALLOCS.load(Ordering::SeqCst);
    drop(s);
    f.handle.join().unwrap();
    assert_eq!(n, 0, "{n} allocations for {} changes", BLOCKS / 2 * PER);
}
