//! Once warm, reading a binary log stream allocates nothing. Counted with a
//! global allocator; skipped unless MYSQL_URL is set and the user may
//! replicate.

use dbio_mysql::Conn;
use dbio_mysql::binlog::{BinlogOptions, Event};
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

#[test]
fn reading_changes_allocates_nothing() {
    let Some(url) = std::env::var("MYSQL_URL").ok().filter(|u| !u.is_empty()) else { return };
    // Over TLS (MariaDB 11 and MySQL 8 turn it on), rustls allocates for
    // its records; the driver's own path is what is counted here, as in
    // alloc.rs. A first login as the URL says fills caching_sha2_password's
    // cache, so the plain login below takes the fast path.
    let mut cfg: dbio_mysql::Config = url.parse().unwrap();
    Conn::connect_config(&cfg).unwrap().close().unwrap();
    cfg.ssl_mode(dbio_mysql::SslMode::Disabled);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let t = format!("dbio_cdc_alloc_{}", std::process::id());
    c.execute(format!("DROP TABLE IF EXISTS {t}").as_str(), &()).unwrap();
    c.execute(format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, note VARCHAR(40), at DATETIME(3))").as_str(), &())
        .unwrap();
    let mut opts = BinlogOptions::new(0x5000_0000 | std::process::id() & 0xffff);
    opts.heartbeat(Duration::from_secs(5)).server_timeout(Duration::from_secs(20));
    let mut stream = Conn::connect_config(&cfg).unwrap().binlog_stream(&opts).unwrap();

    let insert = format!("INSERT INTO {t} VALUES (?, 'note', NOW(3))");
    let update = format!("UPDATE {t} SET note = 'changed' WHERE id = ?");
    let delete = format!("DELETE FROM {t} WHERE id = ?");
    let mut round = |i: i64| {
        c.execute(insert.as_str(), &(i,)).unwrap();
        c.execute(update.as_str(), &(i,)).unwrap();
        c.execute(delete.as_str(), &(i,)).unwrap();
        let mut mine = 0;
        let mut sum = 0i64;
        let mut saved = 0u64;
        while mine < 3 {
            match stream.next_timeout(Duration::from_secs(10)).unwrap().expect("a change in time") {
                Event::Rows(rows) if rows.table().name() == t => {
                    for r in rows.iter() {
                        for img in [r.before, r.after].into_iter().flatten() {
                            sum += img.get::<i64, _>("id").unwrap();
                            sum += img.get::<&str, _>("note").unwrap().len() as i64;
                            let at: dbio_mysql::binlog::DateTime = img.get("at").unwrap();
                            sum += i64::from(at.second);
                        }
                    }
                    mine += 1;
                }
                Event::Commit(cm) => saved = cm.position().pos(),
                _ => {}
            }
        }
        // The commit after the last change.
        while let Some(ev) = stream.next_timeout(Duration::from_secs(10)).unwrap() {
            if let Event::Commit(cm) = ev {
                saved = cm.position().pos();
                break;
            }
        }
        assert!(saved > 0);
        assert!(sum > 0);
    };
    for i in 0..20 {
        round(i);
    }
    ON.store(true, Ordering::Relaxed);
    for i in 20..120 {
        round(i);
    }
    ON.store(false, Ordering::Relaxed);
    let n = ALLOCS.load(Ordering::Relaxed);
    // The writing connection's statements are counted too: they allocate
    // nothing once prepared, so any count is the stream's.
    assert_eq!(n, 0, "{n} allocations for 300 changes");
    stream.close().unwrap();
    c.execute(format!("DROP TABLE {t}").as_str(), &()).unwrap();
}
