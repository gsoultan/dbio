//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless TRINO_URL is set.

use dbio_trino::{Conn, Row};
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

/// Runs `f` a few times to warm up, then counts what 20 more runs allocate.
fn allocs(mut f: impl FnMut(i64)) -> u64 {
    for i in 0..5 {
        f(i);
    }
    ALLOCS.store(0, Ordering::SeqCst);
    ON.store(true, Ordering::SeqCst);
    for i in 0..20 {
        f(i);
    }
    ON.store(false, Ordering::SeqCst);
    ALLOCS.load(Ordering::SeqCst)
}

fn read(r: &Row<'_>) -> (i64, usize) {
    (r.get("x").unwrap(), r.get::<&str, _>("s").unwrap().len())
}

/// 3000 rows: more than one page.
const MANY: &str = "SELECT a * 1000 + b AS x, 'customer \"' || CAST(b AS VARCHAR) AS s, X'0102' AS v, \
                    CAST(b AS DOUBLE) AS d FROM UNNEST(sequence(0, 2)) AS s(a) CROSS JOIN UNNEST(sequence(1, 1000)) AS t(b)";

/// A coordinator and its storage in one: answers by the request's path,
/// for ever, on each connection it takes.
fn spooling_server() -> u16 {
    use std::io::{Read, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let ok = |body: &str| format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len()).into_bytes();
    let info = ok(r#"{"nodeVersion":{"version":"1"},"starting":false}"#);
    // [[1,"a"],[2,"b"]] in base64.
    let page = ok(&format!(
        r#"{{"id":"q","columns":[{{"name":"n","type":"integer"}},{{"name":"s","type":"varchar"}}],"data":{{"encoding":"json","segments":[{{"type":"inline","data":"W1sxLCJhIl0sWzIsImIiXV0="}},{{"type":"spooled","uri":"http://127.0.0.1:{port}/v1/spooled/download/1","ackUri":"http://127.0.0.1:{port}/v1/spooled/ack/1","headers":{{"x-k":["v"]}}}}]}}}}"#
    ));
    let segment = ok(r#"[[3,"c"],[4,"d"]]"#);
    let ack = ok("");
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            let (info, page, segment, ack) = (info.clone(), page.clone(), segment.clone(), ack.clone());
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut b = [0u8; 4096];
                loop {
                    let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        match s.read(&mut b) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&b[..n]),
                        }
                        continue;
                    };
                    let head = std::str::from_utf8(&buf[..p]).unwrap_or_default();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("Content-Length: "))
                        .and_then(|v| v.parse::<usize>().ok())
                        .unwrap_or(0);
                    if buf.len() < p + 4 + len {
                        match s.read(&mut b) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&b[..n]),
                        }
                        continue;
                    }
                    let reply = if head.starts_with("GET /v1/info") {
                        &info
                    } else if head.starts_with("POST") {
                        &page
                    } else if head.starts_with("GET /v1/spooled/download") {
                        &segment
                    } else {
                        &ack
                    };
                    buf.drain(..p + 4 + len);
                    if s.write_all(reply).is_err() {
                        return;
                    }
                }
            });
        }
    });
    port
}

fn spooled(port: u16) {
    let mut cfg = dbio_trino::Config::new();
    cfg.host("127.0.0.1", port).spooling(true);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let n = allocs(|_| {
        let mut rows = c.query("SELECT n, s", &()).unwrap();
        let mut sum = 0;
        while let Some(r) = rows.next().unwrap() {
            sum += r.get::<i32, _>(0).unwrap();
            assert_eq!(r.get::<&str, _>(1).unwrap().len(), 1);
        }
        assert_eq!(sum, 10);
    });
    assert_eq!(n, 0, "spooled segments");
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    // The scripted server's threads allocate too: it runs alone first.
    spooled(spooling_server());
    let Some(url) = std::env::var("TRINO_URL").ok().filter(|u| !u.is_empty()) else { return };
    steady_state(&url);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url);
}

fn steady_state(url: &str) {
    let mut c = Conn::connect(url).unwrap();
    let n = allocs(|i| {
        let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).unwrap();
        assert_eq!(v, i + 1);
    });
    assert_eq!(n, 0, "a scalar");
    let n = allocs(|i| {
        let mut rows = c.query("SELECT ?, ?, ?", &(i, 1.5, "it's")).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!(r.get::<i64, _>(0).unwrap(), i);
        assert_eq!(r.get::<f64, _>(1).unwrap(), 1.5);
        assert_eq!(r.get::<&str, _>(2).unwrap(), "it's");
    });
    assert_eq!(n, 0, "a row of parameters");
    let n = allocs(|_| {
        let mut rows = c.query(MANY, &()).unwrap();
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            k += read(&r).0;
            assert_eq!(r.get::<&[u8], _>("v").unwrap(), [1, 2]);
        }
        assert_eq!(k, 3000 * 3001 / 2);
    });
    assert_eq!(n, 0, "3000 rows");
    let n = allocs(|_| {
        let k = c.for_each(MANY, &(), |r| read(r).1.ge(&9).then_some(()).ok_or(dbio_trino::Error::NoRows)).unwrap();
        assert_eq!(k, 3000);
    });
    assert_eq!(n, 0, "for_each");
    let n = allocs(|_| {
        // Dropped part-way: cancelled with the next request.
        let mut rows = c.query(MANY, &()).unwrap();
        rows.next().unwrap().unwrap();
    });
    assert_eq!(n, 0, "rows dropped early");
    let n = allocs(|_| {
        c.execute("SELECT 1", &()).unwrap();
    });
    assert_eq!(n, 0, "execute");
    let n = allocs(|_| {
        c.execute("SET SESSION query_max_run_time = '1h'", &()).unwrap();
    });
    assert_eq!(n, 0, "a session change");
    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");
    let n = allocs(|_| {
        let mut pages = 0;
        c.execute_with("SELECT count(*) FROM UNNEST(sequence(1, 9000))", &(), |s| {
            pages += 1;
            assert!(s.completed_splits <= s.total_splits);
        })
        .unwrap();
        assert!(pages >= 1);
        assert_eq!(c.stats().state, dbio_trino::QueryState::Finished);
    });
    assert_eq!(n, 0, "execute_with progress");
    let n = allocs(|_| {
        let mut rows = c.query("SELECT ARRAY[1, 2], MAP(ARRAY['a'], ARRAY[1])", &()).unwrap();
        let r = rows.next().unwrap().unwrap();
        let a: dbio_trino::Json = r.get(0).unwrap();
        assert_eq!(a.iter().filter_map(|v| v.as_i64()).sum::<i64>(), 3);
        let m: dbio_trino::Json = r.get(1).unwrap();
        assert_eq!(m.get("a").and_then(|v| v.as_i64()), Some(1));
    });
    assert_eq!(n, 0, "arrays and maps as JSON");
}

#[cfg(feature = "kinetio")]
fn kinetio_steady_state(url: &str) {
    use dbio_trino::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect(url).await.unwrap();
        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for i in 0..5 {
                let v: i64 = c.query_scalar("SELECT ? + 1", &(i,)).await.unwrap();
                assert_eq!(v, i + 1);
                let mut rows = c.query(MANY, &()).await.unwrap();
                let mut k = 0;
                while let Some(r) = rows.next().await.unwrap() {
                    k += read(&r).0;
                }
                assert_eq!(k, 3000 * 3001 / 2);
                c.execute("SELECT 1", &()).await.unwrap();
                c.execute("SET SESSION query_max_run_time = '1h'", &()).await.unwrap();
                c.ping().await.unwrap();
                c.execute_with("SELECT 1", &(), |_| {}).await.unwrap();
                assert_eq!(c.stats().state, dbio_trino::QueryState::Finished);
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio");
        c.close().await.unwrap();
    });
}
