//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless DATABASE_URL is set.

use dbio_postgres::Conn;
use dbio_postgres::types::Timestamp;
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

/// Runs `f` a few times to warm up, then counts what 100 more runs allocate.
fn allocs(mut f: impl FnMut(i64)) -> u64 {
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
    let Some(url) = std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty()) else { return };
    base_backup_streams_without_allocating(&url);
    // Over TLS, rustls allocates for its records (two per round trip); the
    // driver's own path is what is counted here.
    let mut cfg: dbio_postgres::Config = url.parse().unwrap();
    cfg.ssl_mode(dbio_postgres::SslMode::Disable);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let table = format!("dbio_alloc_{}", std::process::id());
    c.batch_execute(&format!("DROP TABLE IF EXISTS {table}; CREATE UNLOGGED TABLE {table} (id int8, note text)"))
        .unwrap();
    let insert = format!("INSERT INTO {table} VALUES ($1, $2)");

    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "query_scalar");

    let n = allocs(|_| {
        let mut rows = c
            .query("SELECT g, 'customer-' || g, now(), g * 1.5 FROM generate_series(1, $1::int4) AS g", &(100i32,))
            .unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            let _: i32 = r.get(0).unwrap();
            let _: &str = r.get(1).unwrap();
            let _: Timestamp = r.get(2).unwrap();
            let _: f64 = r.get(3).unwrap();
            k += 1;
        }
        assert_eq!(k, 100);
    });
    assert_eq!(n, 0, "rows");

    // The richer types: read in place, sent from the stack.
    let pts = [dbio_postgres::types::Point { x: 0.0, y: 0.0 }, dbio_postgres::types::Point { x: 1.0, y: 1.0 }];
    let n = allocs(|i| {
        use dbio_postgres::types::{Array, Inet, Interval, Multirange, Path, Points, Range, Time};
        let r = Range::new(std::ops::Bound::Included(i as i32), std::ops::Bound::Unbounded);
        let path = Path { points: &pts, closed: false };
        let mut rows = c
            .query(
                "SELECT $1::int4range, '{[1,3),[5,7)}'::int4multirange, '10.0.0.0/8'::inet, '1 day 02:00'::interval, \
                 '12:00'::time, ARRAY[[1, 2], [3, 4]], $2::path",
                &(r, path),
            )
            .unwrap();
        let row = rows.next().unwrap().unwrap();
        let back: Range<i32> = row.get(0).unwrap();
        assert_eq!(back, r);
        let m: Multirange<'_, i32> = row.get(1).unwrap();
        assert_eq!(m.map(|r| r.unwrap().empty as usize).sum::<usize>(), 0);
        let _: Inet = row.get(2).unwrap();
        let _: Interval = row.get(3).unwrap();
        let _: Time = row.get(4).unwrap();
        let a: Array<'_, i32> = row.get(5).unwrap();
        assert_eq!(a.map(|v| v.unwrap()).sum::<i32>(), 10);
        let p: Points<'_> = row.get(6).unwrap();
        assert_eq!(p.count(), 2);
        assert!(rows.next().unwrap().is_none());
    });
    assert_eq!(n, 0, "types");

    let n = allocs(|i| {
        let mut tx = c.transaction().unwrap();
        tx.execute(insert.as_str(), &(i, "note")).unwrap();
        tx.commit().unwrap();
    });
    assert_eq!(n, 0, "transaction");

    let n = allocs(|_| {
        let mut b = c.batch();
        for i in 0..10i64 {
            b.add("SELECT $1::int8 * 2", &(i,));
        }
        let mut r = b.send().unwrap();
        for i in 0..10i64 {
            assert_eq!(r.query_scalar::<i64>().unwrap(), i * 2);
        }
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "batch");

    let n = allocs(|_| {
        let mut b = c.pipeline();
        for i in 0..10i64 {
            b.add("SELECT $1::int8 * 2", &(i,));
        }
        let mut r = b.send().unwrap();
        for i in 0..10i64 {
            assert_eq!(r.query_scalar::<i64>().unwrap(), i * 2);
        }
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "pipeline");

    // Larger than two windows: sent a window at a time.
    let n = allocs(|_| {
        let mut b = c.batch();
        for i in 0..5000i64 {
            b.add("SELECT $1::int8 * 2", &(i,));
        }
        let mut r = b.send().unwrap();
        for i in 0..5000i64 {
            assert_eq!(r.query_scalar::<i64>().unwrap(), i * 2);
        }
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "windowed batch");

    let notes: Vec<String> = (0..1000).map(|i| format!("row {i}")).collect();
    let copy = format!("COPY {table} (id, note) FROM STDIN (FORMAT binary)");
    let n = allocs(|_| {
        let mut w = c.copy_in(&copy).unwrap();
        for (i, s) in notes.iter().enumerate() {
            w.write_row(&(i as i64, s.as_str())).unwrap();
        }
        assert_eq!(w.finish().unwrap(), 1000);
    });
    assert_eq!(n, 0, "copy");

    let n = allocs(|_| {
        let rows = notes.iter().enumerate().map(|(i, s)| (i as i64, s.as_str()));
        assert_eq!(c.copy_in_rows(&[&table], &["id", "note"], rows).unwrap(), 1000);
    });
    assert_eq!(n, 0, "copy_in_rows");

    c.batch_execute(&format!("DROP TABLE {table}")).unwrap();

    // hstore sent from pairs and read in place, where the server has it.
    if c.batch_execute("CREATE EXTENSION IF NOT EXISTS hstore").is_ok() {
        let pairs = dbio_postgres::types::Hstore(&[("a", Some("1")), ("b", None)]);
        let n = allocs(|_| {
            c.for_each("SELECT $1::hstore", &(pairs,), |r| {
                let h: dbio_postgres::types::HstoreRef<'_> = r.get(0)?;
                assert_eq!(h.len(), 2);
                assert!(h.iter().all(|(k, _)| matches!(k, std::borrow::Cow::Borrowed(_))));
                Ok(())
            })
            .unwrap();
        });
        assert_eq!(n, 0, "hstore");
    }

    // A large object written and read back in a transaction.
    let mut tx = c.transaction().unwrap();
    let oid = tx.lo_create(0).unwrap();
    let mut buf = [0u8; 4096];
    let n = {
        let mut lo = tx.lo_open(oid, dbio_postgres::LoMode::ReadWrite).unwrap();
        allocs(|i| {
            buf.fill(i as u8);
            lo.seek(std::io::SeekFrom::Start(0)).unwrap();
            assert_eq!(lo.write(&buf).unwrap(), buf.len());
            lo.seek(std::io::SeekFrom::Start(0)).unwrap();
            assert_eq!(lo.read(&mut buf).unwrap(), buf.len());
        })
    };
    assert_eq!(n, 0, "large object");
    tx.rollback().unwrap();

    // A stream that owns the connection, given back at the end.
    let mut held = Some(c);
    let n = allocs(|_| {
        let Some(c) = held.take() else { return };
        let mut s = c.query_stream("SELECT g, 'x' FROM generate_series(1, 100) g", &()).unwrap();
        let mut k = 0;
        while let Some(r) = s.next_timeout(Duration::from_secs(5)).unwrap() {
            k += r.get::<i32, _>(0).unwrap();
        }
        assert_eq!(k, 5050);
        held = s.into_conn();
    });
    assert_eq!(n, 0, "query_stream");
    assert!(held.is_some());

    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &dbio_postgres::Config) {
    use dbio_postgres::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        macro_rules! count {
            ($what:literal, |$i:ident| $body:expr) => {{
                for $i in 0..10i64 {
                    $body;
                }
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
                for $i in 0..100i64 {
                    $body;
                }
                ON.store(false, Ordering::SeqCst);
                assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, $what);
            }};
        }
        count!("kinetio query_scalar", |i| {
            let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(i,)).await.unwrap();
            assert_eq!(v, i + 1);
        });
        count!("kinetio rows", |_i| {
            let mut rows = c.query("SELECT g, 'customer-' || g FROM generate_series(1, 100) AS g", &()).await.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().await.unwrap() {
                let _: i32 = r.get(0).unwrap();
                let _: &str = r.get(1).unwrap();
                k += 1;
            }
            assert_eq!(k, 100);
        });
        count!("kinetio transaction", |i| {
            let mut tx = c.transaction().await.unwrap();
            tx.execute("SELECT $1::int8", &(i,)).await.unwrap();
            tx.commit().await.unwrap();
        });
        count!("kinetio batch", |_i| {
            let mut b = c.batch();
            for i in 0..10i64 {
                b.add("SELECT $1::int8 * 2", &(i,)).await;
            }
            let mut r = b.send().await.unwrap();
            for i in 0..10i64 {
                assert_eq!(r.query_scalar::<i64>().await.unwrap(), i * 2);
            }
            r.finish().await.unwrap();
        });
        count!("kinetio pipeline", |_i| {
            let mut b = c.pipeline();
            for i in 0..10i64 {
                b.add("SELECT $1::int8 * 2", &(i,)).await;
            }
            let mut r = b.send().await.unwrap();
            for i in 0..10i64 {
                assert_eq!(r.query_scalar::<i64>().await.unwrap(), i * 2);
            }
            r.finish().await.unwrap();
        });
    });
}

/// A base backup's data, archives and manifest stream in place: once it
/// has started, reading it to the end allocates nothing.
fn base_backup_streams_without_allocating(url: &str) {
    let mut cfg: dbio_postgres::Config = url.parse().unwrap();
    cfg.ssl_mode(dbio_postgres::SslMode::Disable).physical_replication(true);
    let Ok(mut c) = Conn::connect_config(&cfg) else { return };
    let mut o = dbio_postgres::BaseBackupOptions::new("dbio alloc");
    o.fast_checkpoint(true).progress(true);
    // A first backup warms the read buffer to the size the server's
    // messages need.
    for round in 0..2 {
        let mut b = c.base_backup(&o).unwrap();
        ALLOCS.store(0, Ordering::SeqCst);
        ON.store(round == 1, Ordering::SeqCst);
        let mut bytes = 0usize;
        while let Some(ev) = b.next().unwrap() {
            if let dbio_postgres::BackupEvent::Data(d) = ev {
                bytes += d.len();
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert!(bytes > 1 << 20);
        if round == 1 {
            assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "base backup");
        }
    }
}
