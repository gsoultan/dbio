//! The dbio drivers on the workloads of caduceus/benchmarks (driver_test.go
//! for PostgreSQL, mysql_test.go for MySQL, mssql_test.go for SQL Server): one connection, one caller, the
//! same SQL. Reports wall ns/op, client CPU ns/op (user + system, from
//! /proc/self/task/*/schedstat) and heap allocations per op, as caduceus's benchmarks do.
//!
//!     DATABASE_URL=postgres://user:pass@127.0.0.1:5432/db cargo run --release -p dbio-bench [filter]
//!     MYSQL_URL=mysql://user:pass@127.0.0.1:3306/db cargo run --release -p dbio-bench [filter]
//!     MSSQL_URL=sqlserver://sa:pass@127.0.0.1:1433?database=db&TrustServerCertificate=true cargo run --release -p dbio-bench [filter]
//!
//! Each driver runs when its variable is set, on its blocking API and then on
//! its kinetio API (one core; KINETIO_SPIN_US sets kinetio's idle spin).
use dbio_postgres::Conn;
use dbio_postgres::types::Timestamp;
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
fn cpu_ns() -> i64 {
    let mut total = 0;
    for task in std::fs::read_dir("/proc/self/task").expect("/proc/self/task").flatten() {
        if let Ok(s) = std::fs::read_to_string(task.path().join("schedstat")) {
            total += s.split_whitespace().next().and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
        }
    }
    total
}

pub(crate) fn secs() -> u64 {
    std::env::var("BENCH_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(2)
}

pub(crate) fn bench(name: &str, mut f: impl FnMut(i64)) {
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

pub(crate) struct Start {
    a: u64,
    b: u64,
    c: i64,
    pub(crate) t: Instant,
}

impl Start {
    pub(crate) fn now() -> Self {
        Self { a: ALLOCS.load(Ordering::Relaxed), b: BYTES.load(Ordering::Relaxed), c: cpu_ns(), t: Instant::now() }
    }

    pub(crate) fn report(self, name: &str, n: i64) {
        let (a0, b0, c0, t0) = (self.a, self.b, self.c, self.t);
        report(name, n, a0, b0, c0, t0);
    }
}

fn report(name: &str, n: i64, a0: u64, b0: u64, c0: i64, t0: Instant) {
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

const ROWS_SQL: &str = "SELECT g, 'customer-' || g, now(), g * 1.5 FROM generate_series(1, $1::int4) AS g";

mod kinetio_bench;
mod mssql;
mod mysql;

fn main() {
    let only = std::env::args().nth(1).unwrap_or_default();
    let want = |n: &str| only.is_empty() || n.contains(only.as_str());
    if let Ok(url) = std::env::var("DATABASE_URL") {
        postgres(&url, &want);
        kinetio_bench::postgres(&url, &want);
    }
    if let Ok(url) = std::env::var("MYSQL_URL") {
        mysql::run(&url, &want);
        kinetio_bench::mysql(&url, &want);
    }
    if let Ok(url) = std::env::var("MSSQL_URL") {
        mssql::run(&url, &want);
    }
}

pub(crate) const PG_ROWS_SQL: &str = ROWS_SQL;

fn postgres(url: &str, want: &dyn Fn(&str) -> bool) {
    let mut c = Conn::connect(url).unwrap();

    if want("QueryRow") {
        bench("QueryRow/dbio", |i| {
            let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).unwrap();
            assert_eq!(v, i + 1);
        });
    }
    if want("Rows100") {
        bench("Rows100/dbio", |_| {
            let mut rows = c.query(ROWS_SQL, &(100i32,)).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                let _id: i32 = r.get(0).unwrap();
                let _name: &str = r.get(1).unwrap();
                let _at: Timestamp = r.get(2).unwrap();
                let _amount: f64 = r.get(3).unwrap();
                n += 1;
            }
            assert_eq!(n, 100);
        });
        bench("Rows100Owned/dbio", |_| {
            let mut rows = c.query(ROWS_SQL, &(100i32,)).unwrap();
            let mut n = 0;
            while let Some(r) = rows.next().unwrap() {
                let _id: i32 = r.get(0).unwrap();
                let _name: String = r.get(1).unwrap();
                let _at: std::time::SystemTime = r.get(2).unwrap();
                let _amount: f64 = r.get(3).unwrap();
                n += 1;
            }
            assert_eq!(n, 100);
        });
    }

    let table = format!("dbio_bench_{}", std::process::id());
    c.batch_execute(&format!("CREATE UNLOGGED TABLE {table} (id int8, note text)")).unwrap();
    let insert = format!("INSERT INTO {table} VALUES ($1, $2)");

    if want("Transaction") {
        bench("Transaction/dbio", |i| {
            let mut tx = c.transaction().unwrap();
            tx.execute(insert.as_str(), &(i, "note")).unwrap();
            tx.commit().unwrap();
        });
        bench("TransactionBatch10/dbio", |_| {
            let mut tx = c.transaction().unwrap();
            let mut b = tx.batch();
            for i in 0..10i64 {
                b.add(insert.as_str(), &(i, "note"));
            }
            b.send().unwrap().finish().unwrap();
            tx.commit().unwrap();
        });
    }
    if want("Batch10") {
        bench("Batch10/dbio", |_| {
            let mut b = c.batch();
            for i in 0..10i64 {
                b.add("SELECT $1::int8 * 2", &(i,));
            }
            let mut r = b.send().unwrap();
            for _ in 0..10 {
                let _v: i64 = r.query_scalar().unwrap();
            }
            r.finish().unwrap();
        });
    }
    // A hundred queries per round trip: the throughput a pipeline buys.
    if want("Pipeline100") {
        bench("Pipeline100/dbio-batch", |_| {
            let mut b = c.batch();
            for i in 0..100i64 {
                b.add("SELECT $1::int8 + 1", &(i,));
            }
            let mut r = b.send().unwrap();
            for _ in 0..100 {
                let _v: i64 = r.query_scalar().unwrap();
            }
            r.finish().unwrap();
        });
        bench("Pipeline100/dbio-pipeline", |_| {
            let mut b = c.pipeline();
            for i in 0..100i64 {
                b.add("SELECT $1::int8 + 1", &(i,));
            }
            let mut r = b.send().unwrap();
            for _ in 0..100 {
                let _v: i64 = r.query_scalar().unwrap();
            }
            r.finish().unwrap();
        });
        bench("Pipeline100/dbio-serial", |_| {
            for i in 0..100i64 {
                let _v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).unwrap();
            }
        });
    }
    let rows: Vec<(i64, String)> = (0..1000).map(|i| (i, format!("row {i}"))).collect();
    if want("Copy1000") {
        bench("Copy1000/dbio", |_| {
            let n = c.copy_in_rows(&[&table], &["id", "note"], rows.iter().map(|(i, s)| (*i, s.as_str()))).unwrap();
            assert_eq!(n, 1000);
        });
    }
    if want("Insert1000InTransaction") {
        bench("Insert1000InTransaction/dbio", |_| {
            let mut tx = c.transaction().unwrap();
            let mut b = tx.batch();
            for (i, s) in &rows {
                b.add(insert.as_str(), &(*i, s.as_str()));
            }
            b.send().unwrap().finish().unwrap();
            tx.commit().unwrap();
        });
    }
    c.batch_execute(&format!("DROP TABLE {table}")).unwrap();
}
