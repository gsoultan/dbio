//! Once warm, reading Cassandra's commit log allocates nothing: sections
//! read and checked, mutations decoded, changes handed on. Counted with a
//! global allocator; skipped unless CASSANDRA_URL and CASSANDRA_CDC_DIR are
//! set, as in `commitlog.rs`.

use dbio_cassandra::cdc::{CommitLogOptions, LogEvent};
use dbio_cassandra::{CommitLogStream, Conn};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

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

/// Reads `n` changes; the sum of what was read, to keep it from being
/// optimized away.
fn read(s: &mut CommitLogStream, n: usize, count: bool) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(60);
    let (mut got, mut sum) = (0, 0i64);
    ON.store(count, Ordering::SeqCst);
    while got < n && Instant::now() < deadline {
        match s.next_timeout(Duration::from_secs(2)) {
            Ok(Some(LogEvent::Change(c))) => {
                got += 1;
                sum += i64::from(c.key::<i32>("p").unwrap());
                if let Ok(Some(v)) = c.get::<Option<&str>>("v") {
                    sum += v.len() as i64;
                }
                for (_, _, raw) in c.written() {
                    sum += raw.len() as i64;
                }
                sum += c.removed().count() as i64;
            }
            Ok(Some(LogEvent::Commit(p))) => sum += i64::from(p.position().end > 0),
            Ok(None) => {}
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
fn reading_the_commit_log_allocates_nothing() {
    let url = std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty());
    let dir = std::env::var("CASSANDRA_CDC_DIR").ok().filter(|u| !u.is_empty());
    let (Some(url), Some(dir)) = (url, dir) else { return };
    let mut c = Conn::connect(&url).unwrap();
    let ks: String = c
        .query_scalar("SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'dbio_test'", &())
        .unwrap();
    let t = format!("cla_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {t} (p int, c int, v text, l list<int>, m map<text, int>, PRIMARY KEY (p, c)) WITH cdc = true"
        ),
        &(),
    )
    .unwrap();
    let mut o = CommitLogOptions::new(&dir);
    o.tables(&[&format!("{ks}.{t}")]).poll_interval(Duration::from_millis(50));
    let mut s = Conn::connect(&url).unwrap().commitlog_stream(&o).unwrap();
    // Read what is there already.
    while s.next_timeout(Duration::from_millis(300)).unwrap().is_some() {}
    let insert = format!("INSERT INTO {t} (p, c, v, l, m) VALUES (?, 1, 'row', [1, 2, 3], {{'a': 1, 'b': 2}})");
    let update = format!("UPDATE {t} SET v = ?, l = l + [4] WHERE p = ? AND c = 1");
    let delete = format!("DELETE FROM {t} WHERE p = ? AND c = 1");
    let batch = |c: &mut Conn, base: i32| {
        for i in base..base + 100 {
            c.execute(&insert, &(i,)).unwrap();
            c.execute(&update, &("changed", i)).unwrap();
            c.execute(&delete, &(i,)).unwrap();
        }
    };
    batch(&mut c, 0);
    batch(&mut c, 1000);
    read(&mut s, 600, false);
    batch(&mut c, 2000);
    ALLOCS.store(0, Ordering::SeqCst);
    let sum = read(&mut s, 300, true);
    let n = ALLOCS.load(Ordering::SeqCst);
    drop(s);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    assert!(sum > 0);
    assert_eq!(n, 0, "{n} allocations for 300 changes");
}
