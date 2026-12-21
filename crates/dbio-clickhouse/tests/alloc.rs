//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless CLICKHOUSE_URL is set.

use dbio_clickhouse::{Config, Conn, Timestamp};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// Set on the test's own thread: libtest's notice that a test has run
    /// over 60 seconds allocates on its main thread, and is not ours.
    static MINE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn counting() -> bool {
    ON.load(Ordering::Relaxed) && MINE.try_with(|m| m.get()).unwrap_or(false)
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if counting() {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if counting() {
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
    let Some(url) = std::env::var("CLICKHOUSE_URL").ok().filter(|u| !u.is_empty()) else { return };
    MINE.with(|m| m.set(true));
    for compress in [0, 1, 2] {
        let mut cfg: Config = url.parse().unwrap();
        match compress {
            0 => cfg.compress(false),
            1 => cfg.compress(true),
            _ => cfg.compress_zstd(),
        };
        steady_state(&cfg);
        #[cfg(feature = "kinetio")]
        kinetio_steady_state(&cfg);
    }
}

fn steady_state(cfg: &Config) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let table = format!("dbio_alloc_{}", std::process::id());
    let sink = format!("dbio_alloc_sink_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {table}"), &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {table} (id Int64, name String, created DateTime64(6), amount Float64, \
             tags Array(LowCardinality(String)), note Nullable(String)) ENGINE = MergeTree ORDER BY id"
        ),
        &(),
    )
    .unwrap();
    c.execute(
        &format!(
            "INSERT INTO {table} SELECT number + 1, concat('customer-', toString(number + 1)), now64(6), \
             (number + 1) * 1.5, ['a', 'b'], if(number % 2 = 0, NULL, 'n') FROM numbers(1000)"
        ),
        &(),
    )
    .unwrap();
    c.execute(&format!("DROP TABLE IF EXISTS {sink}"), &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {sink} (id Int64, name String, lc LowCardinality(String), at DateTime64(6)) ENGINE = Null"
        ),
        &(),
    )
    .unwrap();
    let one = format!("SELECT id, name, created, amount FROM {table} WHERE id = ?");
    let all = format!("SELECT id, name, created, amount, tags, note FROM {table} WHERE id > ? ORDER BY id");

    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "query_scalar");

    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT ? + length(?)", &(i, "text")).unwrap();
        assert_eq!(v, i + 4);
    });
    assert_eq!(n, 0, "query_scalar with a text parameter");

    let n = allocs(|i| {
        let (id, name, _, _): (i64, &str, Timestamp, f64) = {
            let mut rows = c.query(&one, &(i % 100 + 1,)).unwrap();
            let r = rows.next().unwrap().unwrap();
            let v = (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap(), r.get(3).unwrap());
            (v.0, if v.1 > 0 { "x" } else { "" }, v.2, v.3)
        };
        assert_eq!(id, i % 100 + 1);
        assert_eq!(name, "x");
    });
    assert_eq!(n, 0, "one row");

    let n = allocs(|_| {
        let mut rows = c.query(&all, &(0i64,)).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            let _: i64 = r.get(0).unwrap();
            let _: &str = r.get(1).unwrap();
            let _: Timestamp = r.get(2).unwrap();
            let _: f64 = r.get(3).unwrap();
            let tags: dbio_clickhouse::Array<'_> = r.get(4).unwrap();
            assert_eq!(tags.len(), 2);
            let _: Option<&str> = r.get(5).unwrap();
            k += 1;
        }
        assert_eq!(k, 1000);
    });
    assert_eq!(n, 0, "1000 rows");

    let n = allocs(|_| {
        let mut rows = c.query("SELECT number, toString(number) FROM numbers(100000)", &()).unwrap();
        let mut k = 0u64;
        while let Some(r) = rows.next().unwrap() {
            let _: u64 = r.get(0).unwrap();
            let _: &str = r.get(1).unwrap();
            k += 1;
        }
        assert_eq!(k, 100_000);
    });
    assert_eq!(n, 0, "100000 rows");

    // Rows dropped part-way.
    let n = allocs(|_| {
        let mut rows = c.query(&all, &(0i64,)).unwrap();
        for _ in 0..10 {
            rows.next().unwrap().unwrap();
        }
    });
    assert_eq!(n, 0, "rows dropped part-way");

    let ins_sql = format!("INSERT INTO {sink}");
    let n = allocs(|i| {
        let mut ins = c.insert(&ins_sql).unwrap();
        for k in 0..1000 {
            ins.append(&(i * 1000 + k, "name", "lc", Timestamp::from_unix_micros(k))).unwrap();
        }
        assert_eq!(ins.end().unwrap(), 1000);
    });
    assert_eq!(n, 0, "insert");

    let n = allocs(|i| {
        let mut ins = c.insert(&ins_sql).unwrap();
        ins.append(&(i, "name", "lc", Timestamp::from_unix_micros(i))).unwrap();
        ins.end().unwrap();
    });
    assert_eq!(n, 0, "insert of one row");

    let exec = format!("INSERT INTO {sink} (id, name) VALUES (?, ?)");
    let n = allocs(|i| {
        assert_eq!(c.execute(&exec, &(i, "it's")).unwrap(), 1);
    });
    assert_eq!(n, 0, "execute");

    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");

    let n = allocs(|_| {
        let mut k = 0u64;
        c.for_each(
            "SELECT if(number % 2 = 0, number::Variant(String, UInt64), concat('s', toString(number))::Variant(String, UInt64)) FROM numbers(10000)",
            &(),
            |r| {
                match r.value(0)?.variant() {
                    Some((0, v)) => k += v.get::<&str>()?.len() as u64,
                    Some((_, v)) => k += v.get::<u64>()?,
                    None => {}
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(k > 0);
    });
    assert_eq!(n, 0, "Variant rows");

    // Dynamic: each block names its types, and its nodes are rebuilt from
    // them into the space the last block left.
    let n = allocs(|_| {
        let mut k = 0u64;
        c.for_each(
            "SELECT multiIf(number % 3 = 0, number::Dynamic, number % 3 = 1, toString(number)::Dynamic, [number]::Dynamic) FROM numbers(10000)",
            &(),
            |r| {
                match r.value(0)?.dynamic() {
                    Some(("String", v)) => k += v.get::<&str>()?.len() as u64,
                    Some(("UInt64", v)) => k += v.get::<u64>()?,
                    Some((_, v)) => k += v.get::<dbio_clickhouse::Array<'_>>()?.len() as u64,
                    None => {}
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(k > 0);
    });
    assert_eq!(n, 0, "Dynamic rows");

    // JSON read natively: each block names its paths, typed ones first.
    let mut jc = {
        let mut cfg = cfg.clone();
        cfg.setting("output_format_native_write_json_as_string", "0");
        Conn::connect_config(&cfg).unwrap()
    };
    let n = allocs(|_| {
        let mut k = 0u64;
        jc.for_each(
            "SELECT if(number % 2 = 0, toJSONString(map('k', number)), toJSONString(map('o', toString(number))))::JSON(t UInt8) FROM numbers(10000)",
            &(),
            |r| {
                let j = r.value(0)?.json().unwrap();
                for (p, v) in j.iter() {
                    match p {
                        "t" => k += v.get::<u8>()? as u64,
                        _ => match v.dynamic() {
                            Some(("String", v)) => k += v.get::<&str>()?.len() as u64,
                            Some((_, v)) => k += v.get::<i64>()? as u64,
                            None => {}
                        },
                    }
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(k > 0);
    });
    assert_eq!(n, 0, "JSON rows");

    // Sparse columns: each block's map of the rows that hold a value.
    let sparse = format!("dbio_alloc_sparse_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {sparse}"), &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {sparse} (id UInt64, v UInt64, s String) ENGINE = MergeTree ORDER BY id \
             SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5"
        ),
        &(),
    )
    .unwrap();
    c.execute(
        &format!(
            "INSERT INTO {sparse} SELECT number, if(number % 10 = 0, number, 0), if(number % 10 = 0, 'x', '') \
             FROM numbers(10000)"
        ),
        &(),
    )
    .unwrap();
    c.execute(&format!("OPTIMIZE TABLE {sparse} FINAL"), &()).unwrap();
    let q = format!("SELECT v, s FROM {sparse}");
    let n = allocs(|_| {
        let mut k = 0u64;
        c.for_each(&q, &(), |r| {
            k += r.get::<u64, _>(0)? + r.get::<&str, _>(1)?.len() as u64;
            Ok(())
        })
        .unwrap();
        assert_eq!(k, (0..10000u64).filter(|i| i % 10 == 0).map(|i| i + 1).sum());
    });
    assert_eq!(n, 0, "sparse rows");

    // Aggregate function states, each read into its value.
    let n = allocs(|_| {
        let mut k = 0u64;
        c.for_each(
            "SELECT countState(), sumState(number), maxState(toString(number)), uniqExactState(number % 10) \
             FROM numbers(10000) GROUP BY number % 100",
            &(),
            |r| {
                k += r.get::<u64, _>(0)?
                    + r.get::<u64, _>(1)?
                    + r.get::<&str, _>(2)?.len() as u64
                    + r.get::<u64, _>(3)?;
                Ok(())
            },
        )
        .unwrap();
        assert!(k > 0);
    });
    assert_eq!(n, 0, "aggregate function states");
    c.execute(&format!("DROP TABLE {sparse}"), &()).unwrap();

    let mut ids = dbio_clickhouse::ExternalTable::new("ids", &[("id", "UInt64"), ("name", "String")]).unwrap();
    let n = allocs(|i| {
        ids.clear();
        for k in 0..100u64 {
            ids.append(&(k * 2, "name")).unwrap();
        }
        c.external_table(&ids).unwrap();
        c.set_query_id("dbio-alloc-query");
        let v: u64 =
            c.query_scalar("SELECT count() FROM numbers(?) WHERE number IN (SELECT id FROM ids)", &(200 + i,)).unwrap();
        assert_eq!(v, 100);
        assert!(c.progress().read_rows >= 200);
    });
    assert_eq!(n, 0, "external table and query id");

    let n = allocs(|_| {
        let e = c.execute("SELECT * FROM no_such_table_dbio", &()).unwrap_err();
        assert!(e.as_db().is_some());
    });
    // An error and its name and message, the server's, kept in it.
    assert!(n <= 300, "error: {n}");

    c.execute(&format!("DROP TABLE {table}"), &()).unwrap();
    c.execute(&format!("DROP TABLE {sink}"), &()).unwrap();
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config) {
    use dbio_clickhouse::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        let sink = format!("dbio_alloc_ksink_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {sink}"), &()).await.unwrap();
        c.execute(&format!("CREATE TABLE {sink} (id Int64, name String) ENGINE = Null"), &()).await.unwrap();
        let ins_sql = format!("INSERT INTO {sink}");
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
        let seq = "SELECT number, 'customer' FROM numbers(?)";
        count!("kinetio rows", |_i| {
            let mut rows = c.query(seq, &(1000u64,)).await.unwrap();
            let mut k = 0;
            while let Some(r) = rows.next().await.unwrap() {
                let _: u64 = r.get(0).unwrap();
                let _: &str = r.get(1).unwrap();
                k += 1;
            }
            assert_eq!(k, 1000);
        });
        count!("kinetio rows dropped", |_i| {
            let mut rows = c.query(seq, &(1000u64,)).await.unwrap();
            rows.next().await.unwrap().unwrap();
        });
        count!("kinetio insert", |i| {
            let mut ins = c.insert(&ins_sql).await.unwrap();
            for k in 0..100 {
                ins.append(&(i + k, "name")).await.unwrap();
            }
            ins.end().await.unwrap();
        });
        count!("kinetio ping", |_i| c.ping().await.unwrap());
        let mut ids = dbio_clickhouse::ExternalTable::new("ids", &[("id", "UInt64")]).unwrap();
        count!("kinetio external table", |i| {
            ids.clear();
            for k in 0..100u64 {
                ids.append(&(k,)).unwrap();
            }
            c.external_table(&ids).unwrap();
            let v: u64 =
                c.query_scalar("SELECT count() FROM numbers(?) WHERE number IN ids", &(100 + i as u64,)).await.unwrap();
            assert_eq!(v, 100);
        });
        c.execute(&format!("DROP TABLE {sink}"), &()).await.unwrap();
    });
}
