//! The run itself: workers on both APIs, the phases of trouble and calm,
//! the server's restarts, the tables that change, and what must hold.

use crate::proxy::Proxy;
use crate::rng::Rng;
use dbio_core::local_pool::{LocalManage, LocalPool};
use dbio_core::pool::{Manage, Pool, PoolConfig, PoolError};
use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Bounds every driver is configured with.
pub const CONNECT: Duration = Duration::from_secs(3);
pub const IO: Duration = Duration::from_secs(3);
/// An operation may wait on the socket several times, each for at most
/// [`IO`]; past this it hangs.
const HANG: Duration = Duration::from_secs(90);
/// Calm begins with connections broken before it still in the pools.
const GRACE: Duration = Duration::from_secs(8);

/// How an operation failed.
pub enum Fail<E> {
    /// The driver returned an error.
    Err(E),
    /// The driver returned something untrue.
    Wrong(String),
}

impl<E> From<E> for Fail<E> {
    fn from(e: E) -> Self {
        Fail::Err(e)
    }
}

pub type Done<E> = Result<(), Fail<E>>;

/// Fails the operation unless the two are equal.
#[macro_export]
macro_rules! same {
    ($a:expr, $b:expr, $($what:tt)+) => {{
        let (a, b) = (&$a, &$b);
        if a != b {
            let (a, b) = (format!("{a:?}"), format!("{b:?}"));
            return Err($crate::lab::Fail::Wrong(format!(
                "{}: got {:.200}, not {:.200}", format!($($what)+), a, b)));
        }
    }};
}

/// Fails the operation with a message.
#[macro_export]
macro_rules! wrong {
    ($($what:tt)+) => { return Err($crate::lab::Fail::Wrong(format!($($what)+))) };
}

/// What an error means.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Verdict {
    /// The connection failed: expected while there is trouble.
    Net,
    /// The server is going down or coming up: the same.
    Down,
    /// The server may say this at any time (a deadlock, a table changed).
    Fine,
    /// The driver must never return this.
    Bad,
}

/// One worker's state, handed to each operation.
pub struct Ctx {
    pub worker: usize,
    pub rng: Rng,
    /// Rows this worker has tried to write, and the newest it was told are
    /// there: see the ledger in each driver.
    pub tried: i64,
    pub acked: i64,
    /// The operation running, for reports.
    pub op: &'static str,
}

/// Whether the server has been killed, for what it does not keep then.
pub static RESTARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A driver under test.
pub trait Driver: Sized + Send + Sync + 'static {
    type Error: Display + std::fmt::Debug + Send;
    type Pool: Manage<Error = Self::Error>;
    type Local: LocalManage<Error = Self::Error>;

    fn blocking(port: u16) -> Self::Pool;
    fn local(port: u16) -> Self::Local;

    /// Prepares the tables, on a connection of its own past the proxy.
    fn setup(c: &mut <Self::Pool as Manage>::Conn) -> Result<(), Self::Error>;
    /// One change to a table the operations read, while they run.
    fn churn(c: &mut <Self::Pool as Manage>::Conn, x: &mut Ctx) -> Result<(), Self::Error>;

    fn op(c: &mut <Self::Pool as Manage>::Conn, x: &mut Ctx) -> Done<Self::Error>;
    fn kop(c: &mut <Self::Local as LocalManage>::Conn, x: &mut Ctx) -> impl Future<Output = Done<Self::Error>>;

    /// Asks the server for a value only this call knows: a connection that
    /// lost its place answers with something else.
    fn check(c: &mut <Self::Pool as Manage>::Conn, nonce: i64) -> Done<Self::Error>;
    fn kcheck(c: &mut <Self::Local as LocalManage>::Conn, nonce: i64) -> impl Future<Output = Done<Self::Error>>;

    fn closed(c: &<Self::Pool as Manage>::Conn) -> bool;
    fn kclosed(c: &<Self::Local as LocalManage>::Conn) -> bool;

    fn verdict(e: &Self::Error) -> Verdict;
}

pub struct Options {
    pub secs: u64,
    pub seed: u64,
    pub threads: usize,
    pub tasks: usize,
    /// A command that restarts the server, and how often to run it.
    pub restart: Option<String>,
    pub restart_every: u64,
    pub calm: u64,
    pub trouble: u64,
}

const TROUBLE: u64 = 0;

struct Slot {
    /// When the operation running began, in ms since the run did; 0 if none.
    since: AtomicU64,
    op: Mutex<&'static str>,
    done: AtomicU64,
}

pub struct Lab {
    begun: Instant,
    stop: AtomicBool,
    /// The time calm began, in ms; [`TROUBLE`] while there is none.
    calm: AtomicU64,
    slots: Vec<Slot>,
    ops: AtomicU64,
    calm_ops: AtomicU64,
    dropped: AtomicU64,
    errors: Mutex<BTreeMap<String, u64>>,
    bad: AtomicU64,
    panics: Arc<AtomicU64>,
}

impl Lab {
    fn now(&self) -> u64 {
        self.begun.elapsed().as_millis() as u64 + 1
    }

    /// Whether the calm that holds now has settled.
    fn strict(&self) -> Option<u64> {
        let c = self.calm.load(Relaxed);
        (c != TROUBLE && self.now() > c + GRACE.as_millis() as u64).then_some(c)
    }

    /// Counts a failure; how many of its kind there have been.
    fn note(&self, what: String) -> u64 {
        let mut m = self.errors.lock().unwrap_or_else(|e| e.into_inner());
        if m.len() >= 500 && !m.contains_key(&what) {
            return u64::MAX;
        }
        let n = m.entry(what).or_default();
        *n += 1;
        *n
    }

    pub fn bad(&self, what: String) {
        let n = self.bad.fetch_add(1, Relaxed);
        let of_its_kind = self.note(format!("BAD {}", shape(&what)));
        if n < 200 || of_its_kind < 4 {
            println!("BAD [{:>7.1}s] {what}", self.begun.elapsed().as_secs_f64());
        }
    }

    fn begin(&self, w: usize, op: &'static str) {
        *self.slots[w].op.lock().unwrap_or_else(|e| e.into_inner()) = op;
        self.slots[w].since.store(self.now(), Relaxed);
    }

    fn end(&self, w: usize) {
        self.slots[w].since.store(0, Relaxed);
        self.slots[w].done.fetch_add(1, Relaxed);
        self.ops.fetch_add(1, Relaxed);
        if self.calm.load(Relaxed) != TROUBLE {
            self.calm_ops.fetch_add(1, Relaxed);
        }
    }

    /// Judges how an operation ended. `strict` is the calm it began in.
    fn judge<D: Driver>(&self, who: &str, op: &str, r: &Done<D::Error>, strict: Option<u64>) {
        match r {
            Ok(()) => {}
            Err(Fail::Wrong(m)) => self.bad(format!("{who} {op}: {m}")),
            Err(Fail::Err(e)) => {
                let v = D::verdict(e);
                let calm = strict.is_some() && strict == self.strict();
                if v == Verdict::Bad || (calm && v != Verdict::Fine) {
                    self.bad(format!("{who} {op}: {v:?}{}: {e}", if calm { " in the calm" } else { "" }));
                } else {
                    self.note(format!("{op}: {}", shape(&e.to_string())));
                }
            }
        }
    }

    fn judge_get<D: Driver>(&self, who: &str, e: &PoolError<D::Error>, strict: Option<u64>) {
        let calm = strict.is_some() && strict == self.strict();
        match e {
            PoolError::Connect(e) => {
                let v = D::verdict(e);
                if v == Verdict::Bad || (calm && v != Verdict::Fine) {
                    self.bad(format!("{who} connect: {v:?}{}: {e}", if calm { " in the calm" } else { "" }));
                } else {
                    self.note(format!("connect: {}", shape(&e.to_string())));
                }
            }
            e if calm => self.bad(format!("{who} pool in the calm: {e}")),
            e => {
                self.note(format!("pool: {e}"));
            }
        }
    }
}

/// An error's text without its numbers, to count its kind.
fn shape(s: &str) -> String {
    let mut out = String::new();
    let mut digits = false;
    for c in s.chars().take(160) {
        if c.is_ascii_digit() {
            if !digits {
                out.push('#');
            }
            digits = true;
        } else {
            digits = false;
            out.push(if c == '\n' { ' ' } else { c });
        }
    }
    out
}

fn ctx(worker: usize, seed: u64) -> Ctx {
    Ctx { worker, rng: Rng::new(seed ^ ((worker as u64) << 32)), tried: 0, acked: 0, op: "" }
}

fn pool_config(size: usize) -> PoolConfig {
    PoolConfig {
        max_size: size,
        acquire_timeout: Duration::from_secs(20),
        max_lifetime: Some(Duration::from_secs(45)),
        idle_timeout: Some(Duration::from_secs(20)),
    }
}

fn thread<D: Driver>(lab: &Lab, pool: &Pool<D::Pool>, w: usize, seed: u64) {
    let mut x = ctx(w, seed);
    let who = format!("thread {w}");
    while !lab.stop.load(Relaxed) {
        let strict = lab.strict();
        lab.begin(w, "get");
        let got = pool.get();
        let mut c = match got {
            Ok(c) => c,
            Err(e) => {
                lab.judge_get::<D>(&who, &e, strict);
                lab.end(w);
                std::thread::sleep(Duration::from_millis(20));
                continue;
            }
        };
        for _ in 0..1 + x.rng.below(6) {
            let strict = lab.strict();
            x.op = "op";
            lab.begin(w, "op");
            let r = D::op(&mut c, &mut x);
            lab.judge::<D>(&who, x.op, &r, strict);
            if D::closed(&c) {
                lab.end(w);
                break;
            }
            if r.is_err() || x.rng.below(4) == 0 {
                lab.begin(w, "check");
                let nonce = x.rng.next() as i64 >> 12;
                let r = D::check(&mut c, nonce);
                lab.judge::<D>(&who, &format!("check after {}", x.op), &r, strict);
            }
            lab.end(w);
            if D::closed(&c) {
                break;
            }
        }
        lab.begin(w, "give back");
        drop(c);
        lab.end(w);
    }
    lab.begin(w, "done");
    lab.slots[w].since.store(0, Relaxed);
}

async fn task<D: Driver>(lab: Arc<Lab>, pool: LocalPool<D::Local>, w: usize, seed: u64) {
    let mut x = ctx(w, seed);
    let who = format!("task {w}");
    while !lab.stop.load(Relaxed) {
        // A third of the time the caller gives up at some moment: anywhere
        // from before the first byte to after the last.
        let patience = match x.rng.below(9) {
            0 => Some(Duration::from_micros(x.rng.below(3000))),
            1 => Some(Duration::from_millis(x.rng.below(30))),
            2 => Some(Duration::from_millis(x.rng.below(1500))),
            _ => None,
        };
        let strict = lab.strict();
        lab.begin(w, "get");
        let got = match patience {
            Some(p) => match kinetio::time::timeout(p, pool.get()).await {
                Ok(r) => r,
                Err(_) => {
                    lab.dropped.fetch_add(1, Relaxed);
                    lab.end(w);
                    continue;
                }
            },
            None => pool.get().await,
        };
        let mut c = match got {
            Ok(c) => c,
            Err(e) => {
                lab.judge_get::<D>(&who, &e, strict);
                lab.end(w);
                kinetio::time::sleep(Duration::from_millis(20)).await;
                continue;
            }
        };
        for _ in 0..1 + x.rng.below(6) {
            let strict = lab.strict();
            x.op = "op";
            lab.begin(w, "op");
            let r = match patience {
                Some(p) => match kinetio::time::timeout(p, D::kop(&mut c, &mut x)).await {
                    Ok(r) => r,
                    Err(_) => {
                        // What it wrote may or may not be there.
                        lab.dropped.fetch_add(1, Relaxed);
                        x.op = "dropped op";
                        Ok(())
                    }
                },
                None => D::kop(&mut c, &mut x).await,
            };
            lab.judge::<D>(&who, x.op, &r, strict);
            if D::kclosed(&c) {
                lab.end(w);
                break;
            }
            if r.is_err() || x.op == "dropped op" || x.rng.below(4) == 0 {
                lab.begin(w, "check");
                let nonce = x.rng.next() as i64 >> 12;
                let r = D::kcheck(&mut c, nonce).await;
                lab.judge::<D>(&who, &format!("check after {}", x.op), &r, strict);
            }
            lab.end(w);
            if D::kclosed(&c) {
                break;
            }
        }
        lab.begin(w, "give back");
        drop(c);
        lab.end(w);
    }
    lab.slots[w].since.store(0, Relaxed);
}

/// A connection past the proxy, waited for while the server comes up.
fn direct<D: Driver>(m: &D::Pool, limit: Duration) -> Result<<D::Pool as Manage>::Conn, String> {
    let begun = Instant::now();
    loop {
        let e = match m.connect() {
            Ok(mut c) => match D::check(&mut c, 7) {
                Ok(()) => return Ok(c),
                Err(Fail::Err(e)) => e.to_string(),
                Err(Fail::Wrong(e)) => e,
            },
            Err(e) => e.to_string(),
        };
        if begun.elapsed() > limit {
            return Err(e);
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn rss_kb() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines().find_map(|l| l.strip_prefix("VmRSS:")?.trim().split(' ').next()?.parse().ok()).unwrap_or(0)
}

fn fds() -> usize {
    std::fs::read_dir("/proc/self/fd").map_or(0, |d| d.count())
}

/// Runs the driver for as long as asked. Returns how much went wrong.
pub fn run<D: Driver>(name: &str, port: u16, o: Options) -> u64 {
    let begun = Instant::now();
    let panics = Arc::new(AtomicU64::new(0));
    let p2 = panics.clone();
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |i| {
        p2.fetch_add(1, Relaxed);
        println!("BAD panic: {i}\n{}", std::backtrace::Backtrace::force_capture());
        hook(i);
    }));
    let proxy = Proxy::start(format!("127.0.0.1:{port}"), o.seed);
    let manager = D::blocking(port);
    // Tried until the server has come up and what it makes shows.
    let setup = || -> Result<(), String> {
        let mut c = manager.connect().map_err(|e| format!("connect: {e}"))?;
        D::setup(&mut c).map_err(|e| format!("setup: {e}"))?;
        match D::check(&mut c, 7) {
            Ok(()) => Ok(()),
            Err(Fail::Err(e)) => Err(e.to_string()),
            Err(Fail::Wrong(e)) => Err(e),
        }
    };
    while let Err(e) = setup() {
        assert!(begun.elapsed() < Duration::from_secs(240), "no server: {e}");
        println!("not ready: {e}");
        std::thread::sleep(Duration::from_secs(1));
    }
    let cores = 2;
    let workers = o.threads + cores * o.tasks;
    let lab = Arc::new(Lab {
        begun,
        stop: AtomicBool::new(false),
        calm: AtomicU64::new(TROUBLE),
        slots: (0..workers)
            .map(|_| Slot { since: AtomicU64::new(0), op: Mutex::new(""), done: AtomicU64::new(0) })
            .collect(),
        ops: AtomicU64::new(0),
        calm_ops: AtomicU64::new(0),
        dropped: AtomicU64::new(0),
        errors: Mutex::new(BTreeMap::new()),
        bad: AtomicU64::new(0),
        panics,
    });
    println!("{name}: seed {} for {}s, {} threads and {cores}x{} tasks", o.seed, o.secs, o.threads, o.tasks);

    let pool = Pool::new(D::blocking(proxy.port()), pool_config((o.threads / 2).max(1)));
    let mut threads = Vec::new();
    for w in 0..o.threads {
        let (lab, pool, seed) = (lab.clone(), pool.clone(), o.seed);
        threads.push(std::thread::spawn(move || thread::<D>(&lab, &pool, w, seed)));
    }
    for core in 0..cores {
        let (lab, port, seed, tasks, first) = (lab.clone(), proxy.port(), o.seed, o.tasks, o.threads + core * o.tasks);
        threads.push(std::thread::spawn(move || {
            kinetio::block_on(async move {
                let pool = LocalPool::new(D::local(port), pool_config((tasks / 2).max(1)));
                let all: Vec<_> =
                    (0..tasks).map(|i| kinetio::spawn(task::<D>(lab.clone(), pool.clone(), first + i, seed))).collect();
                for t in all {
                    if let Err(e) = t.await {
                        lab.bad(format!("a task ended: {e:?}"));
                    }
                }
                // Everything lent has come back, and nothing is counted
                // open that is not idle.
                let (open, idle) = pool.state();
                if open != idle {
                    lab.bad(format!("the kinetio pool counts {open} open with {idle} idle and none lent"));
                }
            });
        }));
    }

    // Tables that change under the statements the connections have cached.
    // Restarts wait for a change to end.
    let down = Arc::new(Mutex::new(()));
    {
        let (lab, down, m, seed) = (lab.clone(), down.clone(), D::blocking(port), o.seed);
        threads.push(std::thread::spawn(move || {
            let mut x = ctx(9999, seed);
            let mut conn = None;
            while !lab.stop.load(Relaxed) {
                {
                    let _up = down.lock().unwrap_or_else(|e| e.into_inner());
                    if conn.is_none() {
                        conn = direct::<D>(&m, Duration::from_secs(5)).ok();
                    }
                    if let Some(c) = &mut conn {
                        if let Err(e) = D::churn(c, &mut x) {
                            match D::verdict(&e) {
                                Verdict::Bad => lab.bad(format!("churn: {e}")),
                                _ => {
                                    lab.note(format!("churn: {}", shape(&e.to_string())));
                                }
                            }
                            conn = None;
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(x.rng.below(700)));
            }
        }));
    }

    let end = begun + Duration::from_secs(o.secs);
    let mut phase = Instant::now();
    let mut calm = false;
    let mut report = Instant::now();
    let mut restarted = Instant::now();
    let mut restarts = 0;
    let mut rng = Rng::new(o.seed ^ 77);
    let mut hung = false;
    let mut progress: Vec<u64> = vec![0; workers];
    proxy.faults(true);
    while Instant::now() < end && !hung {
        std::thread::sleep(Duration::from_millis(200));
        let now = lab.now();
        for (w, s) in lab.slots.iter().enumerate() {
            let since = s.since.load(Relaxed);
            if since != 0 && now.saturating_sub(since) > HANG.as_millis() as u64 {
                let op = *s.op.lock().unwrap_or_else(|e| e.into_inner());
                lab.bad(format!("worker {w} hangs in {op}"));
                hung = true;
            }
        }
        if report.elapsed() > Duration::from_secs(60) {
            report = Instant::now();
            let (accepted, broken, open) = proxy.counts();
            println!(
                "[{:>6}s] ops {} dropped {} bad {} conns {accepted} broken {broken} open {open} restarts {restarts} rss {} KiB fds {}",
                begun.elapsed().as_secs(),
                lab.ops.load(Relaxed),
                lab.dropped.load(Relaxed),
                lab.bad.load(Relaxed),
                rss_kb(),
                fds()
            );
        }
        let long = Duration::from_secs(if calm { o.calm } else { o.trouble });
        if phase.elapsed() < long {
            if !calm && rng.below(40) == 0 {
                proxy.cut_all();
            }
            continue;
        }
        if calm {
            // Every worker got something done in the calm.
            for (w, s) in lab.slots.iter().enumerate() {
                if s.done.load(Relaxed) == progress[w] {
                    let op = *s.op.lock().unwrap_or_else(|e| e.into_inner());
                    lab.bad(format!("worker {w} did nothing for a whole calm, in {op}"));
                }
            }
            lab.calm.store(TROUBLE, Relaxed);
            calm = false;
            proxy.faults(true);
            if let Some(cmd) = o.restart.as_ref().filter(|_| restarted.elapsed().as_secs() >= o.restart_every) {
                let _down = down.lock().unwrap_or_else(|e| e.into_inner());
                match std::process::Command::new("sh").args(["-c", cmd]).output() {
                    Ok(out) if out.status.success() => {
                        restarts += 1;
                        RESTARTED.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    r => println!("restart failed: {r:?}"),
                }
                if let Err(e) = direct::<D>(&manager, Duration::from_secs(300)) {
                    lab.bad(format!("the server did not come back: {e}"));
                    break;
                }
                restarted = Instant::now();
            }
        } else {
            proxy.faults(false);
            for (w, s) in lab.slots.iter().enumerate() {
                progress[w] = s.done.load(Relaxed);
            }
            lab.calm.store(lab.now(), Relaxed);
            calm = true;
        }
        phase = Instant::now();
    }

    proxy.faults(false);
    lab.stop.store(true, Relaxed);
    let deadline = Instant::now() + HANG;
    while threads.iter().any(|t| !t.is_finished()) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    if threads.iter().any(|t| !t.is_finished()) {
        lab.bad("workers did not stop".into());
    }
    let s = pool.stat();
    if s.open != s.idle {
        lab.bad(format!("the pool counts {} open with {} idle and none lent", s.open, s.idle));
    }
    println!("--- {name}: how operations failed");
    for (k, n) in lab.errors.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        println!("{n:>9}  {k}");
    }
    let (accepted, broken, _) = proxy.counts();
    let bad = lab.bad.load(Relaxed) + lab.panics.load(Relaxed);
    println!(
        "=== {name}: {}s, {} ops ({} in calm), {} dropped, {accepted} connections, {broken} broken, {restarts} restarts, {} KiB, {} bad",
        begun.elapsed().as_secs(),
        lab.ops.load(Relaxed),
        lab.calm_ops.load(Relaxed),
        lab.dropped.load(Relaxed),
        rss_kb(),
        bad
    );
    bad
}
