//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless TRINO_URL is set.

use dbio_trino::{Conn, PollOptions, Row};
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
/// Its segments are `[[1,"a"],[2,"b"]]` inline and `[[3,"c"],[4,"d"]]` in
/// storage, in `encoding`.
fn spooling_server(encoding: &str) -> u16 {
    use std::io::{Read, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let ok = |body: &[u8]| {
        let mut r = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        r.extend_from_slice(body);
        r
    };
    let encode = |plain: &[u8]| -> (Vec<u8>, String) {
        let meta = format!(r#","metadata":{{"uncompressedSize":{}}}"#, plain.len());
        match encoding {
            "json+lz4" => {
                let mut out = Vec::new();
                dbio_core::lz4::encode(&mut out, plain, &mut vec![0; dbio_core::lz4::TABLE]);
                (out, meta)
            }
            // Frames from the zstd library, of the two segments.
            "json+zstd" if plain[2] == b'1' => {
                (hex("28b52ffd24118900005b5b312c2261225d2c5b322c2262225d5d42b417f3"), meta)
            }
            "json+zstd" => (hex("28b52ffd24118900005b5b332c2263225d2c5b342c2264225d5d06d0a7db"), meta),
            _ => (plain.to_vec(), String::new()),
        }
    };
    let info = ok(br#"{"nodeVersion":{"version":"1"},"starting":false}"#);
    let (inline, inline_meta) = encode(br#"[[1,"a"],[2,"b"]]"#);
    let mut inline_b64 = String::new();
    dbio_core::base64::encode(&inline, &mut inline_b64);
    let (stored, stored_meta) = encode(br#"[[3,"c"],[4,"d"]]"#);
    let page = ok(format!(
        r#"{{"id":"q","columns":[{{"name":"n","type":"integer"}},{{"name":"s","type":"varchar"}}],"data":{{"encoding":"{encoding}","segments":[{{"type":"inline","data":"{inline_b64}"{inline_meta}}},{{"type":"spooled","uri":"http://127.0.0.1:{port}/v1/spooled/download/1","ackUri":"http://127.0.0.1:{port}/v1/spooled/ack/1","headers":{{"x-k":["v"]}}{stored_meta}}}]}}}}"#
    ).as_bytes());
    let segment = ok(&stored);
    let ack = ok(b"");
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

fn hex(h: &str) -> Vec<u8> {
    (0..h.len()).step_by(2).map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap()).collect()
}

fn spooled(encoding: &str) {
    let port = spooling_server(encoding);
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
    assert_eq!(n, 0, "spooled segments in {encoding}");
}

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    // The scripted server's threads allocate too: it runs alone first.
    for encoding in ["json", "json+zstd", "json+lz4"] {
        spooled(encoding);
    }
    let Some(url) = std::env::var("TRINO_URL").ok().filter(|u| !u.is_empty()) else { return };
    steady_state(&url);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&url);
    let t = format!("dbio_allocpoll_{}", std::process::id());
    let mut c = Conn::connect(&url).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {t} AS SELECT n AS seq, CAST(TIMESTAMP '2024-01-01 00:00:00' + n * INTERVAL '1' SECOND AS timestamp(3)) AS ts, \
             'k' || CAST(n AS varchar) AS k FROM UNNEST(sequence(0, 2399)) AS x(n)"
        ),
        &(),
    )
    .unwrap();
    poll(&url, &t);
    #[cfg(feature = "kinetio")]
    kinetio_poll(&url, &t);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

fn poll_options(table: &str) -> PollOptions {
    let mut o = PollOptions::new(table, "ts");
    o.tiebreak("k").from_beginning().batch(400).interval(Duration::from_millis(5));
    o
}

/// 110 runs of 10 changes: 1100 rows over three polls, a timestamp cursor
/// cast back to its type.
fn poll(url: &str, table: &str) {
    let c = Conn::connect(url).unwrap();
    let mut s = c.poll_stream(&poll_options(table)).unwrap();
    let mut text = String::with_capacity(64);
    let mut want = 0;
    let n = allocs(|_| {
        for _ in 0..10 {
            let ch = s.next().unwrap();
            assert_eq!(ch.get::<i64, _>("seq").unwrap(), want);
            text.clear();
            ch.write_position(&mut text).unwrap();
            want += 1;
        }
    });
    assert_eq!(n, 0, "poll stream");
}

#[cfg(feature = "kinetio")]
fn kinetio_poll(url: &str, table: &str) {
    use dbio_trino::kinetio::Conn;
    kinetio::block_on(async {
        let c = Conn::connect(url).await.unwrap();
        let mut s = c.poll_stream(&poll_options(table)).await.unwrap();
        let mut text = String::with_capacity(64);
        for round in 0..2 {
            if round == 1 {
                ALLOCS.store(0, Ordering::SeqCst);
                ON.store(true, Ordering::SeqCst);
            }
            for _ in 0..900 {
                let ch = s.next().await.unwrap();
                text.clear();
                ch.write_position(&mut text).unwrap();
            }
            ON.store(false, Ordering::SeqCst);
        }
        assert_eq!(ALLOCS.load(Ordering::SeqCst), 0, "kinetio poll stream");
    });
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
