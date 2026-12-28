//! The timing loop. Allocations are counted in a pass of their own, after
//! the clock stops: counting costs a few nanoseconds each, which would be
//! charged only to the drivers that allocate.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

struct Counting;
static ON: AtomicBool = AtomicBool::new(false);
static ALLOCS: AtomicU64 = AtomicU64::new(0);

impl Counting {
    #[inline]
    fn hit() {
        if ON.load(Relaxed) {
            ALLOCS.fetch_add(1, Relaxed);
        }
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        Self::hit();
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        Self::hit();
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        Self::hit();
        unsafe { System.realloc(p, l, n) }
    }
}
#[global_allocator]
static A: Counting = Counting;

/// CPU time of every thread of this process, in nanoseconds.
fn cpu_ns() -> u64 {
    let mut total = 0;
    for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        if let Ok(s) = std::fs::read_to_string(task.path().join("schedstat")) {
            total += s.split_whitespace().next().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        }
    }
    total
}

pub fn wanted(name: &str) -> bool {
    std::env::args().nth(3).is_none_or(|f| name.contains(&f))
}

fn time() -> Duration {
    let ms = std::env::var("BENCH_MS").ok().and_then(|s| s.parse().ok()).unwrap_or(1000);
    Duration::from_millis(ms)
}

enum Phase {
    Warm,
    Timed,
    Counted(u32),
}

/// Drives one workload: `while m.more() { one operation }`.
pub struct Meter {
    name: &'static str,
    /// Statements per iteration, for workloads that run many at once.
    per: f64,
    phase: Phase,
    n: u64,
    next_check: u64,
    t: Instant,
    cpu: u64,
    wall_ns: f64,
    cpu_ns: f64,
}

const COUNTED: u32 = 100;

impl Meter {
    pub fn new(name: &'static str, per: u32) -> Self {
        Meter {
            name,
            per: f64::from(per),
            phase: Phase::Warm,
            n: 0,
            next_check: 1,
            t: Instant::now(),
            cpu: 0,
            wall_ns: 0.0,
            cpu_ns: 0.0,
        }
    }

    #[inline]
    pub fn more(&mut self) -> bool {
        if self.n < self.next_check {
            self.n += 1;
            return true;
        }
        self.turn()
    }

    #[cold]
    fn turn(&mut self) -> bool {
        let el = self.t.elapsed();
        match self.phase {
            Phase::Warm if el < time() / 5 || self.n < 20 => self.next_check = self.n + 1,
            Phase::Warm => {
                // The clock is read about every 5 ms from here on.
                self.next_check = (self.n as f64 * 0.005 / el.as_secs_f64()).ceil().max(1.0) as u64;
                self.phase = Phase::Timed;
                self.n = 0;
                self.cpu = cpu_ns();
                self.t = Instant::now();
            }
            Phase::Timed if el < time() => self.next_check += (self.n as f64 * 0.005 / el.as_secs_f64()).ceil() as u64,
            Phase::Timed => {
                let ops = self.n as f64 * self.per;
                self.wall_ns = el.as_nanos() as f64 / ops;
                self.cpu_ns = (cpu_ns() - self.cpu) as f64 / ops;
                self.phase = Phase::Counted(COUNTED);
                self.n = 0;
                self.next_check = u64::from(COUNTED);
                ALLOCS.store(0, Relaxed);
                ON.store(true, Relaxed);
            }
            Phase::Counted(k) => {
                ON.store(false, Relaxed);
                let allocs = ALLOCS.load(Relaxed) as f64 / (f64::from(k) * self.per);
                println!("{}\t{:.0}\t{:.0}\t{:.2}", self.name, self.wall_ns, self.cpu_ns, allocs);
                return false;
            }
        }
        self.n += 1;
        true
    }
}

/// `bench!("Name", |i| { ... })`, in blocking code or in async code whose
/// body awaits. `bench!("Name", per = 320, ...)` divides by the statements
/// an iteration runs.
macro_rules! bench {
    ($name:expr, |$i:ident| $body:block) => {
        bench!($name, per = 1, |$i| $body)
    };
    ($name:expr, per = $per:expr, |$i:ident| $body:block) => {
        if $crate::harness::wanted($name) {
            let mut m = $crate::harness::Meter::new($name, $per);
            let mut k: i64 = 0;
            while m.more() {
                let $i = k;
                k += 1;
                let _ = $i;
                $body
            }
        }
    };
}

/// One thread of tokio.
pub fn tokio_block_on<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(f)
}

/// One kinetio core. KINETIO_SPIN_US sets how long it polls when idle; the
/// comparison uses 0, as tokio does not poll either.
pub fn kinetio_block_on<F: Future>(f: F) -> F::Output {
    let us = std::env::var("KINETIO_SPIN_US").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
    kinetio::Builder::new().spin(Duration::from_micros(us)).build().unwrap().block_on(f)
}
