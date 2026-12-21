//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless MYSQL_URL is set.

use dbio_mysql::{Conn, DateTime};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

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
    let Some(url) = std::env::var("MYSQL_URL").ok().filter(|u| !u.is_empty()) else { return };
    // Over TLS, rustls allocates for its records; the driver's own path is
    // what is counted here.
    let mut cfg: dbio_mysql::Config = url.parse().unwrap();
    // caching_sha2_password (MySQL 8) logs in without TLS by its fast path
    // only once the server has cached the account's hash: a first login as
    // the URL says, over TLS or by the RSA key, fills that cache.
    Conn::connect_config(&cfg).unwrap().close().unwrap();
    cfg.ssl_mode(dbio_mysql::SslMode::Disabled);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let table = format!("dbio_alloc_{}", std::process::id());
    c.execute(format!("DROP TABLE IF EXISTS {table}").as_str(), &()).unwrap();
    c.execute(
        format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, name VARCHAR(64), created DATETIME(6), amount DOUBLE)")
            .as_str(),
        &(),
    )
    .unwrap();
    c.execute(
        format!(
            "INSERT INTO {table} WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 100) \
             SELECT n, CONCAT('customer-', n), NOW(6), n * 1.5 FROM s"
        )
        .as_str(),
        &(),
    )
    .unwrap();
    let one = format!("SELECT id, name, created, amount FROM {table} WHERE id = ?");
    let all_bin = format!("SELECT id, name, created, amount FROM {table} WHERE id > ?");
    let all_text = format!("SELECT id, name, created, amount FROM {table}");
    let update = format!("UPDATE {table} SET amount = ? WHERE id = ?");

    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "query_scalar");

    // MySQL's optional metadata: executions that leave the columns out, and
    // the switch the session makes around a text query, allocate nothing.
    {
        let mut ocfg = cfg.clone();
        ocfg.optional_metadata(true);
        let mut o = Conn::connect_config(&ocfg).unwrap();
        let n = allocs(|i| {
            let v: i64 = o.query_scalar("SELECT ? + 1", &(i,)).unwrap();
            assert_eq!(v, i + 1);
        });
        assert_eq!(n, 0, "query_scalar, optional metadata");
        let n = allocs(|i| {
            let v: i64 = o.query_scalar("SELECT ? + 1", &(i,)).unwrap();
            assert_eq!(v, i + 1);
            let v: i64 = o.query_scalar("SELECT 2", &()).unwrap();
            assert_eq!(v, 2);
        });
        assert_eq!(n, 0, "switching metadata, optional metadata");
    }

    let n = allocs(|i| {
        let (id, _, _, _): (i64, String, DateTime, f64) = c.query_one(one.as_str(), &(i % 100 + 1,)).unwrap();
        assert_eq!(id, i % 100 + 1);
    });
    // The String in the tuple is the caller's own; the driver adds nothing.
    assert_eq!(n, 100, "query_one with an owned String");

    for q in [&all_bin, &all_text] {
        let n = allocs(|_| {
            let mut rows =
                if q.contains('?') { c.query(q.as_str(), &(0i64,)) } else { c.query(q.as_str(), &()) }.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().unwrap() {
                let _: i64 = r.get(0).unwrap();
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
        // Each value differs from what the row holds, so the row counts as changed.
        assert_eq!(c.execute(update.as_str(), &(k + 0.25, i % 100 + 1)).unwrap(), 1);
    });
    assert_eq!(n, 0, "execute");

    let read = format!("SELECT amount FROM {table} WHERE id = ?");
    let n = allocs(|i| {
        let id = i % 100 + 1;
        let mut tx = c.transaction().unwrap();
        let a: f64 = tx.query_scalar(read.as_str(), &(id,)).unwrap();
        tx.execute(update.as_str(), &(a + 1.0, id)).unwrap();
        tx.commit().unwrap();
    });
    assert_eq!(n, 0, "transaction");

    let n = allocs(|_| {
        let mut b = c.batch();
        for i in 0..10i64 {
            b.add("SELECT ? * 2", &(i,));
        }
        let mut r = b.send().unwrap();
        for i in 0..10i64 {
            assert_eq!(r.query_scalar::<i64>().unwrap(), i * 2);
        }
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "batch");

    // Larger than two windows: sent a window at a time.
    let n = allocs(|_| {
        let mut b = c.batch();
        for i in 0..5000i64 {
            b.add("SELECT ? * 2", &(i,));
        }
        let mut r = b.send().unwrap();
        for i in 0..5000i64 {
            assert_eq!(r.query_scalar::<i64>().unwrap(), i * 2);
        }
        r.finish().unwrap();
    });
    assert_eq!(n, 0, "windowed batch");

    // The compressed protocol: frames written and inflated into buffers
    // kept from one statement to the next.
    let mut zc = Conn::connect_config(cfg.clone().compress(true)).unwrap();
    let n = allocs(|i| {
        let v: i64 = zc.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
        let mut k = 0;
        zc.for_each(all_bin.as_str(), &(0i64,), |r| {
            let _: &str = r.get(1)?;
            k += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(k, 100);
    });
    assert_eq!(n, 0, "compressed");
    drop(zc);

    // zstd (zlib on MariaDB): read into the same buffers, the reader's
    // tables kept.
    let mut zc = Conn::connect_config(cfg.clone().compression(Some(dbio_mysql::Compression::Zstd(3)))).unwrap();
    let n = allocs(|i| {
        let v: i64 = zc.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
        let mut k = 0;
        zc.for_each(all_bin.as_str(), &(0i64,), |r| {
            let _: &str = r.get(1)?;
            k += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(k, 100);
    });
    assert_eq!(n, 0, "compressed zstd");
    drop(zc);

    // A value streamed ahead with COM_STMT_SEND_LONG_DATA.
    let long = c.prepare(&format!("UPDATE {table} SET name = ? WHERE id = ?")).unwrap();
    let piece = [b'x'; 40];
    let n = allocs(|i| {
        c.send_long_data(long, 0, &piece).unwrap();
        c.send_long_data(long, 0, &piece[..8]).unwrap();
        c.execute(&long, &(dbio_mysql::LongData, i + 1)).unwrap();
    });
    assert_eq!(n, 0, "long data");
    c.close_statement(long).unwrap();

    // A cursor, opened and fetched in batches.
    let cur = c.prepare(&format!("SELECT id, name FROM {table} WHERE id > ?")).unwrap();
    let n = allocs(|_| {
        c.open_cursor(cur, &(50i64,)).unwrap();
        let mut k = 0;
        loop {
            let mut rows = c.fetch(cur, 20).unwrap();
            let mut got = 0;
            while let Some(r) = rows.next().unwrap() {
                let _: &str = r.get(1).unwrap();
                got += 1;
            }
            if got == 0 {
                break;
            }
            k += got;
        }
        assert_eq!(k, 50);
    });
    assert_eq!(n, 0, "cursor");
    c.close_statement(cur).unwrap();

    c.execute(format!("DROP TABLE {table}").as_str(), &()).unwrap();

    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &dbio_mysql::Config) {
    use dbio_mysql::kinetio::Conn;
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
            let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).await.unwrap();
            assert_eq!(v, i + 1);
        });
        let seq = "WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < ?) \
                   SELECT n, CONCAT('customer-', n) FROM s";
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
            tx.execute("SELECT ?", &(i,)).await.unwrap();
            tx.commit().await.unwrap();
        });
        count!("kinetio batch", |_i| {
            let mut b = c.batch();
            for i in 0..10i64 {
                b.add("SELECT ? * 2", &(i,)).await;
            }
            let mut r = b.send().await.unwrap();
            for i in 0..10i64 {
                assert_eq!(r.query_scalar::<i64>().await.unwrap(), i * 2);
            }
            r.finish().await.unwrap();
        });
    });
}
