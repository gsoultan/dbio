//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless ORACLE_URL is set.

use dbio_oracle::{Conn, Timestamp};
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
    let Some(url) = std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty()) else { return };
    let cfg: dbio_oracle::Config = url.parse().unwrap();
    let mut c = Conn::connect_config(&cfg).unwrap();
    let table = format!("dbio_alloc_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {table} PURGE"), &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {table} (id NUMBER(10) PRIMARY KEY, name VARCHAR2(64), created TIMESTAMP(6), \
             amount BINARY_DOUBLE, note CLOB)"
        ),
        &(),
    )
    .unwrap();
    c.execute(
        &format!(
            "INSERT INTO {table} SELECT level, 'customer-' || level, SYSTIMESTAMP, level * 1.5, 'note ' || level \
             FROM dual CONNECT BY level <= 1000"
        ),
        &(),
    )
    .unwrap();
    let one = format!("SELECT id, name, created, amount FROM {table} WHERE id = :1");
    let all = format!("SELECT id, name, created, amount FROM {table} WHERE id > :1 ORDER BY id");
    let all_plain = format!("SELECT id, name, created, amount FROM {table} ORDER BY id");
    let lobs = format!("SELECT id, note FROM {table} WHERE id <= :1 ORDER BY id");
    let update = format!("UPDATE {table} SET amount = :1 WHERE id = :2");

    let n = allocs(|i| {
        let v: i32 = c.query_scalar("SELECT :1 + 1 FROM dual", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "query_scalar");

    let n = allocs(|i| {
        let (id, _, _, _): (i32, String, Timestamp, f64) = c.query_one(&one, &(i % 100 + 1,)).unwrap();
        assert_eq!(id, i % 100 + 1);
    });
    // The String in the tuple is the caller's own; the driver adds nothing.
    assert_eq!(n, 100, "query_one with an owned String");

    for q in [&all, &all_plain] {
        let n = allocs(|_| {
            let mut rows = if q.contains(':') { c.query(q, &(0i32,)) } else { c.query(q, &()) }.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().unwrap() {
                let _: i32 = r.get(0).unwrap();
                let _: &str = r.get(1).unwrap();
                let _: Timestamp = r.get(2).unwrap();
                let _: f64 = r.get(3).unwrap();
                k += 1;
            }
            assert_eq!(k, 1000);
        });
        assert_eq!(n, 0, "rows: {q}");
    }

    let n = allocs(|_| {
        let mut rows = c.query(&lobs, &(300i32,)).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            let _: i32 = r.get(0).unwrap();
            let s: &str = r.get(1).unwrap();
            assert!(s.starts_with("note "));
            k += 1;
        }
        assert_eq!(k, 300);
    });
    assert_eq!(n, 0, "CLOB rows");

    // Rows dropped part-way.
    let n = allocs(|_| {
        let mut rows = c.query(&all, &(0i32,)).unwrap();
        for _ in 0..10 {
            rows.next().unwrap().unwrap();
        }
    });
    assert_eq!(n, 0, "rows dropped part-way");

    let mut k = 0.0;
    let n = allocs(|i| {
        k += 1.0;
        assert_eq!(c.execute(&update, &(k + 0.25, i % 100 + 1)).unwrap(), 1);
    });
    assert_eq!(n, 0, "execute");

    let read = format!("SELECT amount FROM {table} WHERE id = :1");
    let n = allocs(|i| {
        let id = i % 100 + 1;
        let mut tx = c.transaction().unwrap();
        let a: f64 = tx.query_scalar(&read, &(id,)).unwrap();
        tx.execute(&update, &(a + 1.0, id)).unwrap();
        tx.commit().unwrap();
    });
    assert_eq!(n, 0, "transaction");

    let touch = format!("UPDATE {table} SET amount = amount WHERE id = 1");
    let n = allocs(|i| {
        let mut tx = c.transaction().unwrap();
        tx.execute(&touch, &()).unwrap();
        let mut sp = tx.savepoint().unwrap();
        sp.execute(&update, &(1.0, i % 100 + 1)).unwrap();
        sp.rollback().unwrap();
        tx.rollback().unwrap();
    });
    assert_eq!(n, 0, "savepoint");

    // An object bound as a parameter: packed into the connection's buffers.
    {
        use dbio_oracle::object::{Object, Value};
        let _ = c.execute("CREATE OR REPLACE TYPE dbio_alloc_t AS OBJECT (n NUMBER, s VARCHAR2(20))", &());
        let t = c.object_type("dbio_alloc_t").unwrap();
        let o =
            Object::new(&t, vec![Value::Number(dbio_oracle::Number::from_i128(7)), Value::Text("x".into())]).unwrap();
        let n = allocs(|_| {
            let v: i64 = c.query_scalar("SELECT TREAT(:1 AS dbio_alloc_t).n FROM dual", &(&o,)).unwrap();
            assert_eq!(v, 7);
        });
        assert_eq!(n, 0, "object bind");
    }

    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");

    let block = "BEGIN :1 := UPPER(:2); :3 := :3 * 2; END;";
    let n = allocs(|i| {
        let row = c.call(block, &(dbio_oracle::Out::<String>::new(), "abc", i64::from(i))).unwrap();
        assert_eq!(row.get::<&str, _>(0).unwrap(), "ABC");
        assert_eq!(row.get::<i64, _>(1).unwrap(), i64::from(i) * 2);
    });
    assert_eq!(n, 0, "OUT binds");

    let open = "BEGIN OPEN :1 FOR SELECT level, 'customer' FROM dual CONNECT BY level <= :2; END;";
    let n = allocs(|_| {
        let cur: dbio_oracle::RefCursor =
            c.call(open, &(dbio_oracle::Out::<dbio_oracle::RefCursor>::new(), 1000i64)).unwrap().get(0).unwrap();
        let mut rows = c.cursor_rows(cur).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            let _: i64 = r.get(0).unwrap();
            let _: &str = r.get(1).unwrap();
            k += 1;
        }
        assert_eq!(k, 1000);
    });
    assert_eq!(n, 0, "REF CURSOR");

    let ret = "DECLARE c SYS_REFCURSOR; BEGIN OPEN c FOR SELECT level FROM dual CONNECT BY level <= 10; \
               DBMS_SQL.RETURN_RESULT(c); END;";
    let n = allocs(|_| {
        c.execute(ret, &()).unwrap();
        let cur = c.implicit_results().next().unwrap();
        let mut rows = c.cursor_rows(cur).unwrap();
        while rows.next().unwrap().is_some() {}
    });
    assert_eq!(n, 0, "implicit results");

    let many: Vec<(f64, i32)> = (1..=100).map(|i| (f64::from(i), i)).collect();
    let n = allocs(|_| assert_eq!(c.execute_many(&update, &many).unwrap(), 100));
    assert_eq!(n, 0, "execute_many");
    let n = allocs(|_| {
        let (k, errs) = c.execute_many_with_errors(&update, &many).unwrap();
        assert_eq!((k, errs.len()), (100, 0));
    });
    assert_eq!(n, 0, "execute_many_with_errors");

    if c.server_version().0 >= 23 {
        let v = [1.5f32, 2.0, -3.25];
        let n = allocs(|_| {
            let k: i64 = c
                .query_scalar("SELECT VECTOR_DIMENSION_COUNT(TO_VECTOR(:1)) FROM dual", &(dbio_oracle::Vector(&v[..]),))
                .unwrap();
            assert_eq!(k, 3);
            let mut rows = c.query("SELECT TO_VECTOR('[1.5, 2, -3.25]', 3, FLOAT32) FROM dual", &()).unwrap();
            let r = rows.next().unwrap().unwrap();
            let got: dbio_oracle::VectorRef<'_> = r.get(0).unwrap();
            assert!(got.iter::<f32>().eq(v.iter().copied()));
        });
        assert_eq!(n, 0, "VECTOR");

        let n = allocs(|i| {
            let mut rows = c
                .query("SELECT JSON_OBJECT('a' VALUE :1, 'b' VALUE JSON('[1, 2.5, \"x\", null, true]') RETURNING JSON) FROM dual", &(i,))
                .unwrap();
            let r = rows.next().unwrap().unwrap();
            let s: &str = r.get(0).unwrap();
            assert!(s.starts_with("{\"a\":"), "{s}");
        });
        assert_eq!(n, 0, "JSON");
    }

    c.execute("DROP TABLE IF EXISTS dbio_alloc_lob PURGE", &()).unwrap();
    c.execute("CREATE TABLE dbio_alloc_lob (id NUMBER, b BLOB, t CLOB)", &()).unwrap();
    c.execute("INSERT INTO dbio_alloc_lob VALUES (1, EMPTY_BLOB(), EMPTY_CLOB())", &()).unwrap();
    let mut out = Vec::with_capacity(64 * 1024);
    let data = [7u8; 16 * 1024];
    let n = allocs(|i| {
        let mut tx = c.transaction().unwrap();
        {
            let mut lob = tx.lob("SELECT b FROM dbio_alloc_lob WHERE id = 1 FOR UPDATE", &()).unwrap().unwrap();
            lob.write(0, &data).unwrap();
            assert_eq!(lob.len().unwrap(), data.len() as u64);
            out.clear();
            assert_eq!(lob.read(0, data.len() as u64, &mut out).unwrap(), data.len() as u64);
            lob.trim(i as u64).unwrap();
        }
        {
            let mut lob = tx.lob("SELECT t FROM dbio_alloc_lob WHERE id = 1 FOR UPDATE", &()).unwrap().unwrap();
            lob.write_str(0, "héllo wörld €").unwrap();
            out.clear();
            assert_eq!(lob.read(0, 100, &mut out).unwrap(), 13);
        }
        tx.commit().unwrap();
    });
    assert_eq!(n, 0, "LOB");
    c.execute("DROP TABLE dbio_alloc_lob PURGE", &()).unwrap();

    let n = allocs(|i| {
        let e = c.execute(&update, &("not a number", i % 100 + 1)).unwrap_err();
        assert!(e.as_db().is_some());
    });
    // An error and its message, the server's, kept in it: two allocations.
    assert!(n <= 200, "error: {n}");

    c.execute(&format!("DROP TABLE {table} PURGE"), &()).unwrap();

    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &dbio_oracle::Config) {
    use dbio_oracle::kinetio::Conn;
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
            let v: i32 = c.query_scalar("SELECT :1 + 1 FROM dual", &(i,)).await.unwrap();
            assert_eq!(v, i + 1);
        });
        let seq = "SELECT level, 'customer' FROM dual CONNECT BY level <= :1";
        count!("kinetio rows", |_i| {
            let mut rows = c.query(seq, &(1000i64,)).await.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().await.unwrap() {
                let _: i64 = r.get(0).unwrap();
                let _: &str = r.get(1).unwrap();
                k += 1;
            }
            assert_eq!(k, 1000);
        });
        count!("kinetio rows dropped", |_i| {
            let mut rows = c.query(seq, &(1000i64,)).await.unwrap();
            rows.next().await.unwrap().unwrap();
        });
        count!("kinetio transaction", |i| {
            let mut tx = c.transaction().await.unwrap();
            tx.query_scalar::<i32, _>("SELECT :1 FROM dual", &(i,)).await.unwrap();
            tx.commit().await.unwrap();
        });
        count!("kinetio OUT binds", |i| {
            let row = c
                .call(
                    "BEGIN :1 := UPPER(:2); :3 := :3 * 2; END;",
                    &(dbio_oracle::Out::<String>::new(), "abc", i64::from(i)),
                )
                .await
                .unwrap();
            assert_eq!(row.get::<&str, _>(0).unwrap(), "ABC");
            assert_eq!(row.get::<i64, _>(1).unwrap(), i64::from(i) * 2);
        });
        count!("kinetio REF CURSOR", |_i| {
            let cur: dbio_oracle::RefCursor = c
                .call(
                    "BEGIN OPEN :1 FOR SELECT level FROM dual CONNECT BY level <= 500; END;",
                    &(dbio_oracle::Out::<dbio_oracle::RefCursor>::new(),),
                )
                .await
                .unwrap()
                .get(0)
                .unwrap();
            let mut rows = c.cursor_rows(cur).await.unwrap();
            let mut k = 0;
            while rows.next().await.unwrap().is_some() {
                k += 1;
            }
            assert_eq!(k, 500);
        });
        let many: Vec<(i32,)> = (1..=50).map(|i| (i,)).collect();
        count!("kinetio execute_many", |_i| {
            assert_eq!(c.execute_many("DECLARE x NUMBER; BEGIN x := :1; END;", &many).await.unwrap(), 50);
        });
        c.execute("DROP TABLE IF EXISTS dbio_alloc_klob PURGE", &()).await.unwrap();
        c.execute("CREATE TABLE dbio_alloc_klob (id NUMBER, b BLOB)", &()).await.unwrap();
        c.execute("INSERT INTO dbio_alloc_klob VALUES (1, EMPTY_BLOB())", &()).await.unwrap();
        let mut out = Vec::with_capacity(64 * 1024);
        let data = [7u8; 16 * 1024];
        count!("kinetio LOB", |i| {
            let mut tx = c.transaction().await.unwrap();
            {
                let mut lob =
                    tx.lob("SELECT b FROM dbio_alloc_klob WHERE id = 1 FOR UPDATE", &()).await.unwrap().unwrap();
                lob.write(0, &data).await.unwrap();
                out.clear();
                assert_eq!(lob.read(0, data.len() as u64, &mut out).await.unwrap(), data.len() as u64);
                lob.trim(i as u64).await.unwrap();
            }
            tx.commit().await.unwrap();
        });
        c.execute("DROP TABLE dbio_alloc_klob PURGE", &()).await.unwrap();
        count!("kinetio transaction dropped", |i| {
            let mut tx = c.transaction().await.unwrap();
            tx.query_scalar::<i32, _>("SELECT :1 FROM dual", &(i,)).await.unwrap();
        });
    });
}
