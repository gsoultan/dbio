//! A warm zstd reader allocates nothing: counted with a global allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static ON: Cell<bool> = const { Cell::new(false) };
}

fn counting() -> bool {
    ON.try_with(Cell::get).unwrap_or(false)
}

fn counted() {
    if ALLOCS.fetch_add(1, Ordering::Relaxed) < 3 {
        ON.with(|o| o.set(false));
        eprintln!("allocation:\n{}", std::backtrace::Backtrace::force_capture());
        ON.with(|o| o.set(true));
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if counting() {
            counted();
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if counting() {
            counted();
        }
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

#[test]
fn warm_reader_allocates_nothing() {
    let small = include_bytes!("data/small.zst");
    let small_raw = include_bytes!("data/small.raw");
    let big = include_bytes!("data/big.zst");
    let big_raw = b"compressible text ".repeat(50_000);
    let mut stored = Vec::new();
    dbio_core::zstd::store(small_raw, &mut stored);
    let mut d = dbio_core::zstd::Decoder::new();
    let mut out = Vec::with_capacity(big_raw.len() + 16);
    let mut z = Vec::with_capacity(small_raw.len() + 64);
    let mut run = |out: &mut Vec<u8>, z: &mut Vec<u8>| {
        out.clear();
        d.decompress(small, small_raw.len(), out).unwrap();
        assert_eq!(&out[..], &small_raw[..]);
        out.clear();
        d.decompress(big, big_raw.len(), out).unwrap();
        assert!(out[..] == big_raw[..]);
        out.clear();
        d.decompress(&stored, small_raw.len(), out).unwrap();
        z.clear();
        dbio_core::zstd::store(small_raw, z);
    };
    for _ in 0..3 {
        run(&mut out, &mut z);
    }
    ON.with(|o| o.set(true));
    for _ in 0..20 {
        run(&mut out, &mut z);
    }
    ON.with(|o| o.set(false));
    assert_eq!(ALLOCS.load(Ordering::Relaxed), 0);
}
