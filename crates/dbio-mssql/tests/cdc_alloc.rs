//! Once warm, reading change data allocates nothing: polls, waits on the
//! server, changes, updates paired from two rows and commits. Counted with a
//! global allocator; skipped unless MSSQL_URL is set and SQL Server Agent
//! runs.

use dbio_mssql::Conn;
use dbio_mssql::cdc::{CdcOptions, Event};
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

/// Reads until `want` changes have come, counting with the allocator on.
fn read(s: &mut dbio_mssql::CdcStream, want: usize, count: bool) -> (usize, i64) {
    let deadline = Instant::now() + Duration::from_secs(90);
    let (mut n, mut sum) = (0, 0i64);
    ON.store(count, Ordering::SeqCst);
    while n < want && Instant::now() < deadline {
        match s.next_timeout(Duration::from_secs(1)) {
            Ok(Some(Event::Change(ch))) => {
                n += 1;
                if let Some(r) = ch.after.or(ch.before) {
                    sum += i64::from(r.get::<i32, _>(0usize).unwrap_or(0));
                    let _ = r.get::<&str, _>(1usize);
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
    (n, sum)
}

#[test]
fn reading_changes_allocates_nothing() {
    let Some(url) = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&url).unwrap();
    let agent: Option<i32> = c
        .query_scalar(
            "SELECT COUNT(*) FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%' AND status = 4",
            &(),
        )
        .ok();
    if agent != Some(1) {
        eprintln!("SQL Server Agent is not running; skipping");
        return;
    }
    let on: bool = c.query_scalar("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()", &()).unwrap();
    if !on {
        let _ = c.execute("EXEC sys.sp_cdc_enable_db", &());
    }
    let t = format!("cdca_{}", std::process::id());
    c.execute(&format!("CREATE TABLE dbo.{t} (id int PRIMARY KEY, name nvarchar(40) NOT NULL)"), &()).unwrap();
    let sql = format!("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'{t}', @role_name = NULL");
    let mut tries = 0;
    while let Err(e) = c.execute(&sql, &()) {
        tries += 1;
        assert!(tries < 10 && e.to_string().contains("deadlock"), "{e}");
        std::thread::sleep(Duration::from_millis(500));
    }
    let inst = format!("dbo_{t}");
    let mut o = CdcOptions::new();
    o.capture_instances(&[&inst]).poll_interval(Duration::from_millis(100));
    let mut s = Conn::connect(&url).unwrap().cdc_stream(&o).unwrap();

    // 100 inserts, 100 updates, 100 deletes: once to warm up, then counted.
    let batch = |c: &mut Conn, base: i32| {
        c.execute(
            &format!(
                "INSERT INTO dbo.{t} SELECT {base} + n, CONCAT(N'row ', n) FROM \
                 (SELECT TOP 100 ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS n FROM sys.all_columns) x"
            ),
            &(),
        )
        .unwrap();
        c.execute(&format!("UPDATE dbo.{t} SET name = CONCAT(name, N'!') WHERE id > {base}"), &()).unwrap();
        c.execute(&format!("DELETE FROM dbo.{t} WHERE id > {base}"), &()).unwrap();
    };
    batch(&mut c, 0);
    let (n, _) = read(&mut s, 300, false);
    assert_eq!(n, 300);
    // Some empty polls, warm too.
    let _ = s.next_timeout(Duration::from_millis(300)).unwrap();
    batch(&mut c, 1000);
    ALLOCS.store(0, Ordering::SeqCst);
    let (n, sum) = read(&mut s, 300, true);
    assert_eq!(n, 300);
    assert!(sum > 0);
    let a = ALLOCS.load(Ordering::SeqCst);
    let _ = c.execute(
        &format!("EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'{t}', @capture_instance = N'{inst}'"),
        &(),
    );
    let _ = c.execute(&format!("DROP TABLE dbo.{t}"), &());
    assert_eq!(a, 0, "{a} allocations for 300 changes");
}
