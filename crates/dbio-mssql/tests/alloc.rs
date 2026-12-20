//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless MSSQL_URL is set.

use dbio_mssql::{Conn, DateTime};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Ten thousand rows from constants. Reading the system catalog
/// (`sys.all_objects`) for rows instead deadlocks with the tests that create
/// and drop tables at the same time, and the reader is the victim.
macro_rules! tally {
    () => {
        "(VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) a(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) b(x) \
         CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) c(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) d(x)"
    };
}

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

/// Runs `f` a few times to warm up, then counts what 100 more runs allocate.
fn allocs(mut f: impl FnMut(i32)) -> u64 {
    for i in 0..10 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 0..100 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty()) else { return };
    // The login alone is encrypted (encrypt=false, the default), so what is
    // counted is the driver's own path, not rustls's records. Without the
    // tls feature the URL's encrypt=disable stands.
    #[cfg_attr(not(feature = "tls"), allow(unused_mut))]
    let mut cfg: dbio_mssql::Config = url.parse().unwrap();
    #[cfg(feature = "tls")]
    cfg.encrypt(dbio_mssql::Encrypt::Login);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let table = format!("dbio_alloc_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {table}"), &()).unwrap();
    c.execute(
        &format!("CREATE TABLE {table} (id int PRIMARY KEY, name nvarchar(64), created datetime2(6), amount float)"),
        &(),
    )
    .unwrap();
    c.execute(
        &format!(
            concat!(
                "INSERT INTO {table} SELECT TOP (100) n, CONCAT(N'customer-', n), SYSDATETIME(), n * 1.5 \
                 FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS n FROM ",
                tally!(),
                ") s"
            ),
            table = table
        ),
        &(),
    )
    .unwrap();
    let one = format!("SELECT id, name, created, amount FROM {table} WHERE id = @p1");
    let all_rpc = format!("SELECT id, name, created, amount FROM {table} WHERE id > @p1");
    let all_batch = format!("SELECT id, name, created, amount FROM {table}");
    let update = format!("UPDATE {table} SET amount = @p1 WHERE id = @p2");

    let n = allocs(|i| {
        let v: i32 = c.query_scalar("SELECT @p1 + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "query_scalar");

    let n = allocs(|i| {
        let (id, _, _, _): (i32, String, DateTime, f64) = c.query_one(&one, &(i % 100 + 1,)).unwrap();
        assert_eq!(id, i % 100 + 1);
    });
    // The String in the tuple is the caller's own; the driver adds nothing.
    assert_eq!(n, 100, "query_one with an owned String");

    for q in [&all_rpc, &all_batch] {
        let n = allocs(|_| {
            let mut rows = if q.contains('@') { c.query(q, &(0i32,)) } else { c.query(q, &()) }.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().unwrap() {
                let _: i32 = r.get(0).unwrap();
                let _: &str = r.get(1).unwrap();
                let _: DateTime = r.get(2).unwrap();
                let _: f64 = r.get(3).unwrap();
                k += 1;
            }
            assert_eq!(k, 100);
        });
        assert_eq!(n, 0, "rows: {q}");
    }

    let mut k = 0.0;
    let n = allocs(|i| {
        k += 1.0;
        assert_eq!(c.execute(&update, &(k + 0.25, i % 100 + 1)).unwrap(), 1);
    });
    assert_eq!(n, 0, "execute");

    let read = format!("SELECT amount FROM {table} WHERE id = @p1");
    let n = allocs(|i| {
        let id = i % 100 + 1;
        let mut tx = c.transaction().unwrap();
        let a: f64 = tx.query_scalar(&read, &(id,)).unwrap();
        tx.execute(&update, &(a + 1.0, id)).unwrap();
        tx.commit().unwrap();
    });
    assert_eq!(n, 0, "transaction");

    let n = allocs(|i| {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("UPDATE {table} SET amount = amount WHERE id = 1"), &()).unwrap_or(0);
        let mut sp = tx.savepoint().unwrap();
        sp.execute(&update, &(1.0, i % 100 + 1)).unwrap();
        sp.rollback().unwrap();
        tx.rollback().unwrap();
    });
    // The format! in the closure is the test's own.
    assert_eq!(n, 100, "savepoint");

    let n = allocs(|_| {
        let mut b = c.batch();
        for i in 0..10i32 {
            b.add("SELECT @p1 * 2", &(i,));
        }
        b.add("SELECT 7", &());
        let mut r = b.send().unwrap();
        for i in 0..10i32 {
            assert_eq!(r.query_scalar::<i32>().unwrap(), i * 2);
        }
        assert_eq!(r.query_scalar::<i32>().unwrap(), 7);
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "batch");

    // Larger than a window: sent a window at a time.
    let n = allocs(|_| {
        let mut b = c.batch();
        for i in 0..2000i32 {
            b.add("SELECT @p1 * 2", &(i,));
        }
        let mut r = b.send().unwrap();
        for i in 0..2000i32 {
            assert_eq!(r.query_scalar::<i32>().unwrap(), i * 2);
        }
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "windowed batch");

    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");

    // A whole bulk load: the columns read, INSERT BULK, rows over several
    // packets, the end.
    let bulk = format!("{table}_bulk");
    c.execute(
        &format!("DROP TABLE IF EXISTS {bulk}; CREATE TABLE {bulk} (id int, name nvarchar(64), amount decimal(12,2))"),
        &(),
    )
    .unwrap();
    let n = allocs(|i| {
        let mut b = c.bulk_insert(&bulk, &["id", "name", "amount"]).unwrap();
        for k in 0..1000 {
            b.send(&(i * 1000 + k, "customer", f64::from(k) * 1.5)).unwrap();
        }
        assert_eq!(b.finish().unwrap(), 1000);
    });
    assert_eq!(n, 0, "bulk load");
    c.execute(&format!("DROP TABLE {bulk}"), &()).unwrap();

    // A table-valued parameter of 100 rows.
    let tvp_type = format!("dbo.{table}_tvp");
    c.execute(&format!("IF TYPE_ID('{tvp_type}') IS NOT NULL DROP TYPE {tvp_type}"), &()).unwrap();
    c.execute(&format!("CREATE TYPE {tvp_type} AS TABLE (id int, name nvarchar(64))"), &()).unwrap();
    let rows: Vec<(i32, &str)> = (0..100).map(|i| (i, "customer")).collect();
    let n = allocs(|_| {
        let tvp = dbio_mssql::TableValue::new(&tvp_type, &rows);
        let k: i32 = c.query_scalar("SELECT COUNT(*) FROM @p1", &(tvp,)).unwrap();
        assert_eq!(k, 100);
    });
    assert_eq!(n, 0, "table-valued parameter");
    c.execute(&format!("DROP TYPE {tvp_type}"), &()).unwrap();

    // geometry and hierarchyid read in place and written as text.
    let mut text = String::with_capacity(256);
    let n = allocs(|_| {
        let mut rows = c
            .query(
                "SELECT geometry::STGeomFromText('POLYGON ((0 0, 10 0, 10 10, 0 0))', 0), hierarchyid::Parse('/1/2.5/')",
                &(),
            )
            .unwrap();
        let row = rows.next().unwrap().unwrap();
        text.clear();
        row.get::<dbio_mssql::Spatial<'_>, _>(0).unwrap().write_wkt(&mut text).unwrap();
        row.get::<dbio_mssql::HierarchyId<'_>, _>(1).unwrap().write_path(&mut text).unwrap();
        assert_eq!(text, "POLYGON ((0 0, 10 0, 10 10, 0 0))/1/2.5/");
    });
    assert_eq!(n, 0, "spatial");

    // With a cancel token out, and a cancel between statements.
    let token = c.cancel_token().unwrap();
    let n = allocs(|i| {
        let v: i32 = c.query_scalar("SELECT @p1 + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
        assert!(!token.cancel().unwrap());
    });
    assert_eq!(n, 0, "cancel token");
    drop(token);

    c.execute(&format!("DROP TABLE {table}"), &()).unwrap();

    // MARS: two sessions on one connection, statements on one while the
    // other is in the middle of its rows.
    let mut mcfg = cfg.clone();
    mcfg.mars(true);
    let mut a = Conn::connect_config(&mcfg).unwrap();
    let mut b = a.mars_session().unwrap();
    let n = allocs(|i| {
        let mut rows = a.query(concat!("SELECT TOP (50) 1 FROM ", tally!()), &()).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            k += r.get::<i32, _>(0).unwrap();
            if k == 25 {
                let v: i32 = b.query_scalar("SELECT @p1 + 1", &(i,)).unwrap();
                assert_eq!(v, i + 1);
            }
        }
        assert_eq!(k, 50);
    });
    assert_eq!(n, 0, "mars");
    drop((a, b));

    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &dbio_mssql::Config) {
    use dbio_mssql::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        macro_rules! count {
            ($what:literal, |$i:ident| $body:expr) => {{
                for $i in 0..10i32 {
                    $body;
                }
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
                for $i in 0..100i32 {
                    $body;
                }
                ON.store(false, Ordering::SeqCst);
                assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, $what);
            }};
        }
        count!("kinetio query_scalar", |i| {
            let v: i32 = c.query_scalar("SELECT @p1 + 1", &(i,)).await.unwrap();
            assert_eq!(v, i + 1);
        });
        let seq = concat!("SELECT TOP (@p1) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), N'customer' FROM ", tally!());
        count!("kinetio rows", |_i| {
            let mut rows = c.query(seq, &(100i64,)).await.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().await.unwrap() {
                let _: i64 = r.get(0).unwrap();
                let _: &str = r.get(1).unwrap();
                k += 1;
            }
            assert_eq!(k, 100);
        });
        count!("kinetio transaction", |i| {
            let mut tx = c.transaction().await.unwrap();
            tx.execute("SELECT @p1", &(i,)).await.unwrap();
            tx.commit().await.unwrap();
        });
        let bulk = format!("dbio_alloc_kbulk_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {bulk}; CREATE TABLE {bulk} (id int, name nvarchar(64))"), &())
            .await
            .unwrap();
        count!("kinetio bulk load", |i| {
            let mut b = c.bulk_insert(&bulk, &["id", "name"]).await.unwrap();
            for k in 0..1000 {
                b.send(&(i * 1000 + k, "customer")).await.unwrap();
            }
            assert_eq!(b.finish().await.unwrap(), 1000);
        });
        c.execute(&format!("DROP TABLE {bulk}"), &()).await.unwrap();
        count!("kinetio batch", |_i| {
            let mut b = c.batch();
            for i in 0..10i32 {
                b.add("SELECT @p1 * 2", &(i,)).await;
            }
            let mut r = b.send().await.unwrap();
            for i in 0..10i32 {
                assert_eq!(r.query_scalar::<i32>().await.unwrap(), i * 2);
            }
            r.finish().await.unwrap();
        });
    });
}
