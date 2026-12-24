//! Once warm, mining allocates nothing: windows read, transactions held and
//! handed on, values read in place. Skipped unless ORACLE_URL and
//! ORACLE_LOGMINER_URL are set, as in `logminer.rs`.

use dbio_oracle::Conn;
use dbio_oracle::logminer::{Event, LogMinerOptions};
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

fn read(s: &mut dbio_oracle::LogMinerStream, n: usize, count: bool) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(120);
    let (mut got, mut sum) = (0, 0i64);
    ON.store(count, Ordering::SeqCst);
    while got < n && Instant::now() < deadline {
        match s.next_timeout(Duration::from_secs(2)) {
            Ok(Some(Event::Change(c))) => {
                got += 1;
                if let Some(a) = c.after() {
                    sum += a.get("ID").and_then(|v| v.as_i64()).unwrap_or(0);
                    sum += a.get("NAME").and_then(|v| v.as_str()).map_or(0, |v| v.len() as i64);
                }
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
fn mining_allocates_nothing() {
    let (Some(app_url), Some(mine_url)) = (
        std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty()),
        std::env::var("ORACLE_LOGMINER_URL").ok().filter(|u| !u.is_empty()),
    ) else {
        return;
    };
    if let Some(u) = std::env::var("ORACLE_CDB_URL").ok().filter(|u| !u.is_empty()) {
        let mut root = Conn::connect(&u).unwrap();
        let _ = root.execute("ALTER DATABASE ADD SUPPLEMENTAL LOG DATA", &());
        // Start on an empty redo log, so that none fills up while counting:
        // just after a log switch the server can answer ORA-01291, and the
        // stream's recovery from it (the error's message, a checkpoint) is
        // one of the few things that allocates, once a switch.
        root.execute("ALTER SYSTEM SWITCH LOGFILE", &()).unwrap();
    }
    let mut app = Conn::connect(&app_url).unwrap();
    let schema: String = app.query_scalar("SELECT USER FROM DUAL", &()).unwrap();
    let t = format!("DBIO_CDCA_{}", std::process::id());
    let _ = app.execute(&format!("DROP TABLE {t} PURGE"), &());
    app.execute(&format!("CREATE TABLE {t} (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))"), &()).unwrap();
    app.execute(&format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"), &()).unwrap();
    let full = format!("{schema}.{t}");
    let mut o = LogMinerOptions::new();
    o.tables(&[&full]).poll_interval(Duration::from_millis(200));
    let mut s = Conn::connect(&mine_url).unwrap().logminer_stream(&o).unwrap();
    let batch = |app: &mut Conn, base: i64| {
        app.execute(
            &format!("INSERT INTO {t} SELECT {base} + LEVEL, 'row ' || LEVEL FROM DUAL CONNECT BY LEVEL <= 100"),
            &(),
        )
        .unwrap();
        app.execute(&format!("UPDATE {t} SET name = name || '!' WHERE id > {base}"), &()).unwrap();
        app.execute(&format!("DELETE FROM {t} WHERE id > {base}"), &()).unwrap();
    };
    // Warm: twice what is counted, so the arenas have grown to hold any
    // split of the counted changes over LogMiner windows.
    batch(&mut app, 0);
    batch(&mut app, 500);
    read(&mut s, 600, false);
    batch(&mut app, 1000);
    ALLOCS.store(0, Ordering::SeqCst);
    let sum = read(&mut s, 300, true);
    let n = ALLOCS.load(Ordering::SeqCst);
    drop(s);
    let _ = app.execute(&format!("DROP TABLE {t} PURGE"), &());
    assert!(sum > 0);
    assert_eq!(n, 0, "{n} allocations for 300 changes");
}
