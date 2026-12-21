//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless CASSANDRA_URL is set.

use dbio_cassandra::{BatchKind, Compressor, Config, Conn, List, Row, Session, Uuid};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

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

fn read(r: &Row<'_>) -> (i32, usize, f64, usize) {
    let tags: List<&str> = r.get(3).unwrap();
    (r.get(0).unwrap(), r.get::<&str, _>(1).unwrap().len(), r.get(2).unwrap(), tags.len())
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut cfg: Config = url.parse().unwrap();
    cfg.page_size(300);
    steady_state(&cfg);
    session_steady_state(&cfg);
    cfg.compression(true);
    steady_state(&cfg);
    cfg.compressor(Some(Compressor::Snappy));
    steady_state(&cfg);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
    // Native protocol v5, its segments plain and compressed.
    if v5() {
        cfg.compressor(None).protocol_version(5);
        session_steady_state(&cfg);
        steady_state(&cfg);
        cfg.compression(true);
        steady_state(&cfg);
        #[cfg(feature = "kinetio")]
        kinetio_steady_state(&cfg);
    }
}

/// Whether the node speaks native protocol v5 (Cassandra 4 and newer).
fn v5() -> bool {
    let Some(u) = std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty()) else { return false };
    let mut cfg: Config = u.parse().unwrap();
    cfg.protocol_version(5);
    Conn::connect_config(&cfg).is_ok()
}

/// A session: the statement's route, its partition's token and the node's
/// pool cost nothing once the session has seen the statement.
fn session_steady_state(cfg: &Config) {
    let s = Session::connect_config(cfg).unwrap();
    let t = format!("salloc_{}", std::process::id());
    s.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    s.execute(&format!("CREATE TABLE {t} (p int, id int, name text, PRIMARY KEY (p, id))"), &()).unwrap();
    // The schema events the statements above caused are read, once the
    // session next looks, before counting.
    std::thread::sleep(Duration::from_millis(700));
    s.execute("SELECT key FROM system.local", &()).unwrap();
    let ins = format!("INSERT INTO {t} (p, id, name) VALUES (?, ?, ?)");
    let one = format!("SELECT name FROM {t} WHERE p = ? AND id = ?");
    let n = allocs(|i| {
        assert!(s.execute(&ins, &(i, i, "name")).unwrap());
        let v: String = s.query_scalar(&one, &(i, i)).unwrap();
        assert_eq!(v, "name");
    });
    // query_scalar into a String allocates the String: one per call.
    assert_eq!(n, 100, "session statements");
    let n = allocs(|i| {
        let mut c = s.conn_for(&one, &(i, i)).unwrap();
        let mut rows = c.query(&one, &(i, i)).unwrap();
        assert_eq!(rows.next().unwrap().unwrap().get::<&str, _>(0).unwrap(), "name");
    });
    assert_eq!(n, 0, "session rows on a routed connection");
    let n = allocs(|i| {
        let k = s.for_each(&one, &(i, i), |r| r.get::<&str, _>(0).map(|_| ())).unwrap();
        assert_eq!(k, 1);
    });
    assert_eq!(n, 0, "session for_each");

    // Speculative execution armed, the node listed under two names: a
    // statement answered before the delay costs nothing more.
    let mut spec = cfg.clone();
    let (h, p) = (cfg.hosts()[0].0.clone(), cfg.hosts()[0].1);
    let other = if h == "127.0.0.1" { "localhost" } else { "127.0.0.1" };
    spec.host(&h, p)
        .add_host(other, p)
        .discovery(false)
        .idempotent(true)
        .speculative_execution(Some(Duration::from_secs(5)));
    let s2 = Session::connect_config(&spec).unwrap();
    let n = allocs(|i| {
        assert!(s2.execute(&ins, &(i, i, "name")).unwrap());
        let k = s2.for_each(&one, &(i, i), |r| r.get::<&str, _>(0).map(|_| ())).unwrap();
        assert_eq!(k, 1);
    });
    assert_eq!(n, 0, "session, speculative execution armed");
    assert_eq!(s2.speculative_executions(), 0);
    s.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

fn steady_state(cfg: &Config) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let t = format!("alloc_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(
        &format!("CREATE TABLE {t} (p int, id int, name text, amount double, tags list<text>, at timestamp, u uuid, PRIMARY KEY (p, id))"),
        &(),
    )
    .unwrap();
    let ins = format!("INSERT INTO {t} (p, id, name, amount, tags, at, u) VALUES (?, ?, ?, ?, ?, ?, ?)");
    let at = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let u = Uuid::new_v4();
    let mut b = c.batch(BatchKind::Unlogged);
    for i in 0..1000 {
        b.add(&ins, &(1, i, "customer", i as f64 * 1.5, ["a", "b"], at, u));
    }
    b.send().unwrap();

    let one = format!("SELECT id, name, amount, tags FROM {t} WHERE p = ? AND id = ?");
    let n = allocs(|i| {
        let mut rows = c.query(&one, &(1, i)).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!(read(&r).0, i);
    });
    assert_eq!(n, 0, "a row by its key");

    let all = format!("SELECT id, name, amount, tags FROM {t} WHERE p = ?");
    let n = allocs(|_| {
        let mut rows = c.query(&all, &(1,)).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            read(&r);
            k += 1;
        }
        assert_eq!(k, 1000);
    });
    assert_eq!(n, 0, "1000 rows over 4 pages");

    let unprepared = format!("SELECT id, name, amount, tags FROM {t} WHERE p = 1");
    let n = allocs(|_| {
        let mut rows = c.query(&unprepared, &()).unwrap();
        for _ in 0..500 {
            read(&rows.next().unwrap().unwrap());
        }
    });
    assert_eq!(n, 0, "an unprepared query over pages, dropped part-way");

    let up = format!("UPDATE {t} SET name = ?, amount = ? WHERE p = ? AND id = ?");
    let n = allocs(|i| {
        assert!(c.execute(&up, &("updated", 2.5, 1, i)).unwrap());
    });
    assert_eq!(n, 0, "update");

    let scalar = format!("SELECT id FROM {t} WHERE p = ? AND id = ?");
    let n = allocs(|i| {
        let v: i32 = c.query_scalar(&scalar, &(1, i)).unwrap();
        assert_eq!(v, i);
    });
    assert_eq!(n, 0, "query_scalar");

    let sink = format!("alloc_sink_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {sink}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {sink} (p int, id int, name text, PRIMARY KEY (p, id))"), &()).unwrap();
    let ins_sink = format!("INSERT INTO {sink} (p, id, name) VALUES (?, ?, ?)");
    let del_sink = format!("DELETE FROM {sink} WHERE p = ?");
    let n = allocs(|i| {
        let mut b = c.batch(BatchKind::Unlogged);
        for k in 0..100 {
            b.add(&ins_sink, &(i, k, "x"));
        }
        assert!(b.send().unwrap());
        c.execute(&del_sink, &(i,)).unwrap();
    });
    assert_eq!(n, 0, "a batch of 100 inserts");

    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");

    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    c.execute(&format!("DROP TABLE {sink}"), &()).unwrap();
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config) {
    use dbio_cassandra::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        let t = format!("kalloc_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).await.unwrap();
        c.execute(
            &format!(
                "CREATE TABLE {t} (p int, id int, name text, amount double, tags list<text>, PRIMARY KEY (p, id))"
            ),
            &(),
        )
        .await
        .unwrap();
        let ins = format!("INSERT INTO {t} (p, id, name, amount, tags) VALUES (?, ?, ?, ?, ?)");
        let one = format!("SELECT id, name, amount, tags FROM {t} WHERE p = ? AND id = ?");
        let all = format!("SELECT id, name, amount, tags FROM {t} WHERE p = ?");
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            let mut b = c.batch(BatchKind::Unlogged);
            for i in 0..1000 {
                b.add(&ins, &(1, i, "customer", i as f64, ["a", "b"])).await;
            }
            b.send().await.unwrap();
            for i in 0..50 {
                let mut rows = c.query(&one, &(1, i)).await.unwrap();
                assert_eq!(read(&rows.next().await.unwrap().unwrap()).0, i);
                c.execute(&ins, &(1, i, "k", 1.0, ["c"])).await.unwrap();
            }
            for _ in 0..5 {
                let mut rows = c.query(&all, &(1,)).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    read(&r);
                    k += 1;
                }
                assert_eq!(k, 1000);
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();

        let s = dbio_cassandra::kinetio::Session::connect_config(cfg).await.unwrap();
        s.execute(&format!("CREATE TABLE {t} (p int, id int, name text, PRIMARY KEY (p, id))"), &()).await.unwrap();
        kinetio::time::sleep(Duration::from_millis(700)).await;
        s.execute("SELECT key FROM system.local", &()).await.unwrap();
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..50 {
                s.execute(ins_s(&t), &(i, i, "name")).await.unwrap();
                let k = s.for_each(one_s(&t), &(i, i), |r| r.get::<&str, _>(0).map(|_| ())).await.unwrap();
                assert_eq!(k, 1);
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio session");

        // Speculative execution armed: the node is listed under two names,
        // so each statement has a second node to go to, and the timer
        // that would send it there costs nothing when the first answers.
        let mut spec = cfg.clone();
        let (h, p) = (cfg.hosts()[0].0.clone(), cfg.hosts()[0].1);
        let other = if h == "127.0.0.1" { "localhost" } else { "127.0.0.1" };
        spec.host(&h, p)
            .add_host(other, p)
            .discovery(false)
            .idempotent(true)
            .speculative_execution(Some(Duration::from_secs(5)));
        let s2 = dbio_cassandra::kinetio::Session::connect_config(&spec).await.unwrap();
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..50 {
                s2.execute(ins_s(&t), &(i, i, "name")).await.unwrap();
                s2.execute(one_s(&t), &(i, i)).await.unwrap();
            }
        }
        ON.store(false, Ordering::SeqCst);
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio session, speculative execution armed");
        assert_eq!(s2.speculative_executions(), 0);
        s.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
    });
}

#[cfg(feature = "kinetio")]
fn ins_s(t: &str) -> &'static str {
    static S: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    S.get_or_init(|| format!("INSERT INTO {t} (p, id, name) VALUES (?, ?, ?)"))
}

#[cfg(feature = "kinetio")]
fn one_s(t: &str) -> &'static str {
    static S: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    S.get_or_init(|| format!("SELECT name FROM {t} WHERE p = ? AND id = ?"))
}
