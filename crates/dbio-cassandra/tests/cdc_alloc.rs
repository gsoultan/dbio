//! Once warm, reading ScyllaDB's CDC logs allocates nothing: windows read,
//! rows copied into the stream's buffers, changes handed on. Counted with a
//! global allocator; skipped unless SCYLLA_URL is set, as in `cdc.rs`.

use dbio_cassandra::Conn;
use dbio_cassandra::cdc::{CdcOptions, Event};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);
/// Where the first allocation counted came from, for the failure message.
static FIRST: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

/// Counts an allocation of `size` bytes, keeping the first one's backtrace.
fn count(size: usize) {
    // Off while the backtrace is taken: it allocates.
    if ON.swap(false, Ordering::SeqCst) {
        if ALLOCS.fetch_add(1, Ordering::SeqCst) == 0 {
            let at = format!("{size} bytes at\n{}", std::backtrace::Backtrace::force_capture());
            if let Ok(mut f) = FIRST.lock() {
                *f = at;
            }
        }
        ON.store(true, Ordering::SeqCst);
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        count(n);
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// Reads `n` changes; the sum of what was read, to keep it from being
/// optimized away.
fn read(s: &mut dbio_cassandra::CdcStream, n: usize, count: bool) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(60);
    let (mut got, mut sum) = (0, 0i64);
    ON.store(count, Ordering::SeqCst);
    while got < n && Instant::now() < deadline {
        match s.next_timeout(Duration::from_secs(2)) {
            Ok(Some(Event::Change(c))) => {
                got += 1;
                let r = c.row();
                sum += i64::from(r.get::<i32, _>("p").unwrap());
                if let Some(a) = c.after() {
                    sum += a.get::<Option<&str>, _>("v").unwrap().map_or(0, |v| v.len() as i64);
                }
                if let Some(b) = c.before() {
                    sum += b.get::<Option<&str>, _>("v").unwrap().map_or(0, |v| v.len() as i64);
                }
                sum += i64::from(c.deleted("v"));
            }
            Ok(_) => {}
            Err(e) => {
                ON.store(false, Ordering::SeqCst);
                panic!("{e}");
            }
        }
    }
    ON.store(false, Ordering::SeqCst);
    assert_eq!(got, n);
    sum
}

#[test]
fn reading_changes_allocates_nothing() {
    let Some(url) = std::env::var("SCYLLA_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&url).unwrap();
    let rf = "{'class': 'SimpleStrategy', 'replication_factor': 1}";
    if c.execute(
        &format!("CREATE KEYSPACE IF NOT EXISTS dbio_cdc WITH replication = {rf} AND tablets = {{'enabled': false}}"),
        &(),
    )
    .is_err()
    {
        c.execute(&format!("CREATE KEYSPACE IF NOT EXISTS dbio_cdc WITH replication = {rf}"), &()).unwrap();
    }
    let t = format!("dbio_cdc.a_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {t} (p int, c int, v text, PRIMARY KEY (p, c)) \
             WITH cdc = {{'enabled': true, 'preimage': true, 'postimage': true}}"
        ),
        &(),
    )
    .unwrap();
    let mut o = CdcOptions::new(&[&t]);
    o.confidence_window(Duration::from_millis(300))
        .window(Duration::from_secs(120))
        .poll_interval(Duration::from_millis(50));
    let mut s = Conn::connect(&url).unwrap().cdc_stream(&o).unwrap();
    let insert = format!("INSERT INTO {t} (p, c, v) VALUES (?, ?, ?)");
    let update = format!("UPDATE {t} SET v = ? WHERE p = ? AND c = ?");
    let delete = format!("DELETE FROM {t} WHERE p = ? AND c = ?");
    let batch = |c: &mut Conn, base: i32| {
        for i in base..base + 100 {
            c.execute(&insert, &(i, 1, "row")).unwrap();
            c.execute(&update, &("changed", i, 1)).unwrap();
            c.execute(&delete, &(i, 1)).unwrap();
        }
    };
    // A window holds what was written between two polls, older than the
    // confidence window: read as the changes are written, its size follows
    // the polls' timing, and a counted window larger than every warm one
    // grows the buffers. So each read waits out the confidence window
    // first, and takes all written before it in one window (with a window
    // long enough): the warm one twice the size of the counted one.
    let settle = || std::thread::sleep(Duration::from_millis(600));
    batch(&mut c, 0);
    batch(&mut c, 1000);
    settle();
    read(&mut s, 600, false);
    batch(&mut c, 2000);
    settle();
    ALLOCS.store(0, Ordering::SeqCst);
    let sum = read(&mut s, 300, true);
    let n = ALLOCS.load(Ordering::SeqCst);
    drop(s);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    assert!(sum > 0);
    assert_eq!(
        n,
        0,
        "{n} allocations for 300 changes; the first, {}",
        FIRST.lock().map(|f| f.clone()).unwrap_or_default()
    );
}
