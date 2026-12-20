//! Once warm, reading a logical replication stream allocates nothing.
//! Counted with a global allocator; skipped unless DATABASE_URL is set and
//! the server has `wal_level = logical`.

use dbio_postgres::replication::{Event, ReplicationOptions};
use dbio_postgres::{Config, Conn, SslMode};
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
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut cfg: Config = url.parse().unwrap();
    cfg.ssl_mode(SslMode::Disable);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let level: String = c.query_scalar("SELECT current_setting('wal_level')", &()).unwrap();
    if level != "logical" {
        return;
    }
    let t = format!("dbio_repl_alloc_{}", std::process::id());
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id int8 PRIMARY KEY, note text, at timestamptz); \
         CREATE PUBLICATION {t}_pub FOR TABLE {t}"
    ))
    .unwrap();
    let mut rcfg = cfg.clone();
    rcfg.replication(true);
    let mut opts = ReplicationOptions::new(&format!("{t}_slot"));
    opts.publication(&format!("{t}_pub")).create_slot(true);
    let mut stream = Conn::connect_config(&rcfg).unwrap().start_replication(&opts).unwrap();

    let insert = format!("INSERT INTO {t} VALUES ($1, 'note', now())");
    let update = format!("UPDATE {t} SET note = 'changed' WHERE id = $1");
    let delete = format!("DELETE FROM {t} WHERE id = $1");
    let mut round = |i: i64| {
        c.execute(insert.as_str(), &(i,)).unwrap();
        c.execute(update.as_str(), &(i,)).unwrap();
        c.execute(delete.as_str(), &(i,)).unwrap();
        let mut commits = 0;
        let mut sum = 0i64;
        while commits < 3 {
            match stream.next_timeout(Duration::from_secs(10)).unwrap().expect("a change in time") {
                Event::Change(ch) => {
                    for tup in [ch.before(), ch.after()].into_iter().flatten() {
                        sum += tup.get::<i64, _>("id").unwrap();
                        if let Some(n) = tup.get::<Option<&str>, _>("note").unwrap() {
                            sum += n.len() as i64;
                        }
                    }
                }
                Event::Commit(cm) => {
                    stream.ack(cm.position());
                    commits += 1;
                }
                _ => {}
            }
        }
        assert!(sum > 0);
    };
    for i in 0..20 {
        round(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 100..200 {
        round(i);
    }
    ON.store(false, Ordering::SeqCst);
    let n = ALLOCS.load(Ordering::SeqCst);
    stream.close().unwrap();
    c.batch_execute(&format!("DROP PUBLICATION {t}_pub; DROP TABLE {t}")).unwrap();
    assert_eq!(n, 0, "300 changes read and acknowledged, with their writes");
}
