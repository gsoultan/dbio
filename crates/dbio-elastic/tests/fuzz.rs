//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point. The client must return an error or a result, never panic
//! and never hang. A fake cluster answers each request from a script.

use dbio_elastic::{Bulk, Config, Conn, Refresh, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

const INFO: &[u8] = br#"{"name":"n","cluster_name":"c","version":{"number":"8.17.0"}}"#;

/// One body that every reader finds its part in: a search's, a bulk's, a
/// SQL page's, a document's and a count's.
const BODY: &[u8] = br#"{"took":3,"timed_out":false,"_scroll_id":"s\u00e9","hits":{"total":{"value":2,"relation":"eq"},"max_score":1.5,"hits":[{"_index":"i","_id":"a\"1","_score":1.5,"_source":{"x":[1,{"y":null}]},"sort":[1,"a"]},{"_index":"i","_id":"b","_score":null}]},"aggregations":{"n":{"value":2}},"errors":true,"items":[{"index":{"_index":"i","_id":"1","_version":1,"result":"created","status":201}},{"create":{"_index":"i","_id":"2","status":409,"error":{"type":"x"}}}],"columns":[{"name":"n","type":"long"},{"name":"s","type":"keyword"},{"name":"d","type":"double"},{"name":"b","type":"boolean"},{"name":"g","type":"geo_point"}],"rows":[[1,"x\u00e9\"",1.5,true,{"lat":1}],[null,"","NaN",false,[1,2]]],"_index":"i","_id":"x","_version":2,"result":"updated","_seq_no":5,"_primary_term":1,"found":true,"_source":{"a":"b"},"count":12,"id":"p1","pit_id":"p2","docs":[{"_index":"i","_id":"1","found":true,"_version":1,"_source":{"a":1}},{"_id":"2","error":{"type":"x"}}],"responses":[{"hits":{"hits":[{"_id":"m"}]},"status":200},{"error":{"type":"y"},"status":404}],"nodes":{"n1":{"http":{"publish_address":"h/127.0.0.1:1"}},"n2":{"http":{"publish_address":"[::1]:2"}}}}"#;

fn ok(body: &[u8]) -> Vec<u8> {
    let mut r = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n", body.len())
        .into_bytes();
    r.extend_from_slice(body);
    r
}

fn chunked(body: &[u8], size: usize) -> Vec<u8> {
    let mut r = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for c in body.chunks(size) {
        r.extend_from_slice(format!("{:x};ext=1\r\n", c.len()).as_bytes());
        r.extend_from_slice(c);
        r.extend_from_slice(b"\r\n");
    }
    r.extend_from_slice(b"0\r\nTrailer: x\r\n\r\n");
    r
}

/// Reads one request: its head and its Content-Length's body.
fn read_request(s: &mut TcpStream) -> bool {
    let mut buf = Vec::new();
    let mut b = [0u8; 4096];
    loop {
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..p]).to_ascii_lowercase();
            let len = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() >= p + 4 + len {
                return true;
            }
        }
        match s.read(&mut b) {
            Ok(0) | Err(_) => return false,
            Ok(n) => buf.extend_from_slice(&b[..n]),
        }
    }
}

/// A server that answers requests with `script`, in order, on one
/// connection, then hangs up.
fn serve(script: Vec<Vec<u8>>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        for reply in script {
            if !read_request(&mut s) {
                return;
            }
            if s.write_all(&reply).is_err() {
                return;
            }
        }
    });
    port
}

fn config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.node("127.0.0.1", port)
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)))
        .max_response(64 << 10);
    cfg
}

const OPS: usize = 11;

/// Runs operation `op` against a server that answers it with `reply`,
/// reading all it can.
fn op(c: &mut Conn, op: usize) {
    match op {
        0 => {
            if let Ok(r) = c.search("i", "{}") {
                let _ = (r.total(), r.total_relation(), r.aggregations(), r.scroll_id(), format!("{r:?}"));
                for h in r.hits() {
                    let _ = (h.id, h.index, h.source, h.raw, h.score);
                    let j = h.json();
                    let _ = (j.path("x.1.y"), j.entries().count(), j.get("x").map(|x| x.iter().count()));
                }
            }
        }
        1 => {
            let mut bulk = Bulk::new();
            bulk.index("i", "1", "{}");
            if let Ok(r) = c.bulk(&mut bulk, Refresh::No) {
                let _ = (r.errors(), r.took(), format!("{r:?}"));
                for it in r.items() {
                    let _ = (it.action, it.id, it.error, it.failed());
                }
            }
        }
        2 => {
            let Ok(mut rows) = c.query("SELECT 1", &()) else { return };
            // A server that sends pages for ever sends rows for ever.
            for _ in 0..100 {
                let Ok(Some(r)) = rows.next() else { break };
                for i in 0..r.len() {
                    let _ = r.value(i);
                    let _ = r.get::<Value<'_>, _>(i);
                    let _ = r.get::<i64, _>(i);
                    let _ = r.get::<f64, _>(i);
                    let _ = r.get::<&str, _>(i);
                    let _ = r.get::<bool, _>(i);
                }
                let _ = format!("{r:?}");
            }
        }
        3 => {
            let _ = c.get("i", "x");
        }
        4 => {
            let _ = c.index("i", "x", "{}", Refresh::No).map(|w| format!("{w:?}"));
        }
        5 => {
            let _ = c.count("i", "");
        }
        7 => {
            if let Ok(mut p) = c.pit_search("i", r#"{"size":2}"#, Duration::from_secs(1)) {
                for _ in 0..100 {
                    let Ok(Some(p)) = p.next() else { break };
                    for h in p.hits() {
                        let _ = (h.id, h.sort);
                    }
                }
            }
        }
        8 => {
            if let Ok(r) = c.mget("i", &["1", "2"]) {
                let _ = format!("{r:?}");
                for d in r.docs() {
                    let _ = (d.id, d.found, d.source, d.error, d.version);
                }
            }
        }
        9 => {
            let mut ms = dbio_elastic::MultiSearch::new();
            ms.add("i", "{}").add("", "");
            if let Ok(mut r) = c.msearch(&mut ms) {
                for i in 0..r.len() + 1 {
                    if let Ok(s) = r.get(i) {
                        let _ = (s.len(), s.total(), s.hits().map(|h| h.id.len()).sum::<usize>());
                    }
                }
            }
        }
        10 => {
            let _ = c.sniff().map(|_| format!("{c:?}"));
        }
        _ => {
            if let Ok(mut s) = c.scroll("i", "{}", Duration::from_secs(1)) {
                for _ in 0..100 {
                    let Ok(Some(p)) = s.next() else { break };
                    let _ = p.len();
                }
            }
        }
    }
}

/// A fake cluster: it answers `GET /` with its info and any other request
/// with the reply set, then hangs up.
struct Fake {
    port: u16,
    reply: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
}

fn fake() -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let reply = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let r2 = reply.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            loop {
                let mut line = [0u8; 6];
                let Ok(n) = s.peek(&mut line) else { break };
                if !read_request(&mut s) {
                    break;
                }
                let info = line.get(..n) == Some(b"GET / ");
                let r = if info { ok(INFO) } else { r2.lock().unwrap().clone() };
                if s.write_all(&r).is_err() || !info {
                    break;
                }
            }
        }
    });
    Fake { port, reply }
}

impl Fake {
    /// Runs the operations `ops` against `reply`, reading all it can.
    fn run(&self, reply: Vec<u8>, ops: impl IntoIterator<Item = usize>) {
        *self.reply.lock().unwrap() = reply;
        for n in ops {
            if let Ok(mut c) = Conn::connect_config(&config(self.port)) {
                op(&mut c, n);
            }
        }
    }
}

#[test]
fn whole_script_reads() {
    for reply in [ok(BODY), chunked(BODY, 7), chunked(BODY, 1)] {
        let port = serve(vec![ok(INFO), reply.clone(), reply.clone(), reply.clone(), reply.clone(), reply, ok(b"{}")]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let r = c.search("i", "{}").unwrap();
        assert_eq!((r.total(), r.len(), r.scroll_id()), (2, 2, "sé"));
        assert_eq!(r.hit(0).unwrap().source, r#"{"x":[1,{"y":null}]}"#);
        let mut bulk = Bulk::new();
        bulk.delete("i", "1");
        let r = c.bulk(&mut bulk, Refresh::No).unwrap();
        assert!(r.item(1).unwrap().failed());
        assert_eq!(c.get("i", "x").unwrap(), Some(r#"{"a":"b"}"#));
        assert_eq!(c.count("i", "").unwrap(), 12);
        let mut rows = c.query("SELECT 1", &()).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!((r.get::<i64, _>(0).unwrap(), r.get::<&str, _>(1).unwrap()), (1, "xé\""));
        assert_eq!(r.value(4).unwrap(), Value::Json(r#"{"lat":1}"#));
        let r = rows.next().unwrap().unwrap();
        assert!(r.is_null(0) && r.get::<f64, _>("d").unwrap().is_nan());
        assert!(rows.next().unwrap().is_none());
        // The same connection serves the next request.
        c.request("GET", "/", "").unwrap();
    }
}

fn gzipped(body: &[u8]) -> Vec<u8> {
    let mut packed = Vec::new();
    dbio_core::gzip::Gzip::new().pack(body, &mut packed);
    let mut r =
        format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n", packed.len()).into_bytes();
    r.extend_from_slice(&packed);
    r
}

#[test]
fn gzip_bodies_read_and_break_safely() {
    // Whole, the gzip body reads as the plain one.
    let port = serve(vec![ok(INFO), gzipped(BODY), gzipped(BODY)]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    let r = c.search("i", "{}").unwrap();
    assert_eq!((r.total(), r.len(), r.hit(0).unwrap().sort), (2, 2, r#"[1,"a"]"#));
    assert_eq!(c.count("i", "").unwrap(), 12);
    let f = fake();
    let full = gzipped(BODY);
    let head = full.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    for at in head..full.len() {
        let mut r = full.clone();
        r[at] ^= 0x5a;
        f.run(r, [at % OPS]);
    }
    // A body cut short, with the length to match; and one that claims to
    // unpack to more than the limit.
    for cut in (head..full.len()).step_by(7) {
        let body = &full[head..cut];
        let mut r =
            format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        r.extend_from_slice(body);
        f.run(r, [cut % OPS]);
    }
    let mut big = full.clone();
    let n = big.len();
    big[n - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
    f.run(big, 0..OPS);
}

#[test]
fn truncated_bodies() {
    let f = fake();
    for cut in 0..BODY.len() {
        f.run(ok(&BODY[..cut]), [cut % OPS, (cut + 3) % OPS]);
    }
}

#[test]
fn corrupted_bodies() {
    let f = fake();
    for at in 0..BODY.len() {
        for (k, b) in [b'"', b']', b'{', b',', b'\\', b'0', 0xff].into_iter().enumerate() {
            let mut body = BODY.to_vec();
            body[at] = b;
            f.run(ok(&body), [(at + k) % OPS]);
        }
    }
}

#[test]
fn truncated_and_corrupted_responses() {
    let f = fake();
    let full = chunked(BODY, 100);
    for cut in 0..full.len() {
        f.run(full[..cut].to_vec(), [cut % OPS]);
    }
    for at in 0..full.len() {
        for (k, b) in b"\r0f".iter().enumerate() {
            let mut r = full.clone();
            r[at] = *b;
            f.run(r, [(at + k) % OPS]);
        }
    }
}

#[test]
fn hostile_responses() {
    let f = fake();
    let deep = format!("{{\"hits\":{{\"hits\":{}}}}}", "[".repeat(100_000));
    let rows =
        format!("{{\"columns\":[{{\"name\":\"a\",\"type\":\"long\"}}],\"rows\":[{}]}}", "[1],".repeat(5000) + "[1]");
    for r in [
        b"HTTP/1.1 200 OK\r\nContent-Length: 99999999999\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffff\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10000000\r\n".to_vec(),
        [b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec(), b"1;".repeat(10_000)].concat(),
        b"HTTP/1.1 200 OK\r\nX: y\r\n".repeat(100_000),
        b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 401 No\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 500 Oops\r\nContent-Length: 5\r\n\r\nhello".to_vec(),
        b"HTTP/1.1 404 No\r\nContent-Length: 34\r\n\r\n{\"error\":{\"type\":\"\\ud800\\u12\"}}".to_vec(),
        b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\n\r\n{\"count\":1}".to_vec(),
        b"garbage\r\n\r\n".to_vec(),
        ok(deep.as_bytes()),
        ok(rows.as_bytes()),
        ok(b"{\"columns\":[{\"name\":\"a\",\"type\":\"long\"}],\"rows\":[[1,2]]}"),
        ok(b"{\"columns\":[{\"name\":\"a\",\"type\":\"long\"}],\"rows\":[[\"x\"]],\"cursor\":\"c\"}"),
        ok(b"{\"rows\":[[1]],\"cursor\":\"c\"}"),
        ok(b"{\"columns\":[{\"name\":\"a\",\"type\":\"long\"}],\"rows\":[],\"cursor\":\"c\"}"),
        ok(b"{\"_source\":1,\"found\":true}"),
        ok(b"[1]"),
        ok(b"{\"count\":-1}"),
        ok(b"{\"hits\":{\"total\":-5,\"hits\":[1,\"x\",null]}}"),
        ok(b"{\"items\":[{\"index\":5},{}]}"),
    ] {
        f.run(r, 0..OPS);
    }
}

#[test]
fn a_silent_server_times_out() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        read_request(&mut s);
        s.write_all(&ok(INFO)).unwrap();
        read_request(&mut s);
        // Starts an answer, then says nothing more.
        s.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n{\"a\":").unwrap();
        std::thread::sleep(Duration::from_secs(5));
        drop(s);
    });
    let mut cfg = config(port);
    cfg.read_timeout(Duration::from_millis(300));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let start = std::time::Instant::now();
    assert!(c.search("i", "{}").is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(!c.is_closed());
}
