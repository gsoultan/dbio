//! What every dbio benchmark shares: a counting allocator, client CPU time
//! from the kernel's scheduler statistics, the timing loop and its report,
//! and a one-core kinetio runtime. The workloads of PostgreSQL, MySQL and
//! SQL Server are in `bench/src`; every other driver keeps its own in
//! `crates/dbio-<name>/examples/bench.rs`, on this crate, so adding one
//! touches no shared file.
//!
//! A benchmark binary gets the counting allocator by linking this crate.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(l.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(n as u64, Ordering::Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
}
#[global_allocator]
static A: Counting = Counting;

/// CPU time of every thread of this process, in nanoseconds, from the
/// kernel's scheduler statistics (no libc needed).
pub fn cpu_ns() -> i64 {
    let mut total = 0;
    for task in std::fs::read_dir("/proc/self/task").expect("/proc/self/task").flatten() {
        if let Ok(s) = std::fs::read_to_string(task.path().join("schedstat")) {
            total += s.split_whitespace().next().and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
        }
    }
    total
}

pub fn secs() -> u64 {
    std::env::var("BENCH_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(2)
}

pub fn bench(name: &str, mut f: impl FnMut(i64)) {
    for i in 0..200 {
        f(i);
    }
    let mut n: i64 = 0;
    let start = Start::now();
    while start.t.elapsed() < Duration::from_secs(secs()) {
        for _ in 0..50 {
            f(n);
            n += 1;
        }
    }
    start.report(name, n);
}

/// [`bench`] for a body that awaits: `bench_async!("Name", |i| { ... })`.
#[macro_export]
macro_rules! bench_async {
    ($name:expr, |$i:ident| $body:block) => {{
        for $i in 0..200i64 {
            $body
        }
        let mut n: i64 = 0;
        let start = $crate::Start::now();
        while start.t.elapsed() < std::time::Duration::from_secs($crate::secs()) {
            for _ in 0..50 {
                let $i = n;
                $body
                n += 1;
            }
        }
        start.report($name, n);
    }};
}

pub struct Start {
    a: u64,
    b: u64,
    c: i64,
    pub t: Instant,
}

impl Start {
    pub fn now() -> Self {
        Self { a: ALLOCS.load(Ordering::Relaxed), b: BYTES.load(Ordering::Relaxed), c: cpu_ns(), t: Instant::now() }
    }

    pub fn report(self, name: &str, n: i64) {
        let (a0, b0, c0, t0) = (self.a, self.b, self.c, self.t);
        report(name, n, a0, b0, c0, t0);
    }
}

pub fn report(name: &str, n: i64, a0: u64, b0: u64, c0: i64, t0: Instant) {
    let el = t0.elapsed().as_nanos() as f64;
    let (a1, b1, c1) = (ALLOCS.load(Ordering::Relaxed), BYTES.load(Ordering::Relaxed), cpu_ns());
    let nf = n as f64;
    println!(
        "{:<36} {:>9} {:>12.0} ns/op {:>12.0} cpu-ns/op {:>9.0} B/op {:>7.1} allocs/op",
        name,
        n,
        el / nf,
        (c1 - c0) as f64 / nf,
        (b1 - b0) as f64 / nf,
        (a1 - a0) as f64 / nf
    );
}

/// A one-core runtime. KINETIO_SPIN_US sets how long an idle core polls
/// before it sleeps (kinetio's default is 50 µs: lower latency, more CPU);
/// 0 sleeps at once.
pub fn runtime() -> kinetio::Runtime {
    let mut b = kinetio::Builder::new();
    if let Some(us) = std::env::var("KINETIO_SPIN_US").ok().and_then(|v| v.parse().ok()) {
        b = b.spin(Duration::from_micros(us));
    }
    b.build().expect("kinetio runtime")
}

/// The benchmark filter from the command line: a name is wanted when no
/// filter is given or the name contains it.
pub fn filter() -> impl Fn(&str) -> bool {
    let only = std::env::args().nth(1).unwrap_or_default();
    move |n: &str| only.is_empty() || n.contains(only.as_str())
}
