//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point. The client must return an error or a result, never panic
//! and never hang. A fake server answers each request from a script.

use dbio_weaviate::{Batch, Config, Conn, GetRequest, NearVector, Object, Value, Where};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const META: &[u8] = br#"{"hostname":"http://0.0.0.0:8080","modules":{},"version":"1.28.4"}"#;

/// One body that every reader finds its part in: a GraphQL answer's
/// hits and count, an object's, a batch delete's.
const BODY: &[u8] = br#"{"data":{"Get":{"A":[{"_additional":{"certainty":0.99,"distance":1.7e-7,"id":"x\u0041","vector":[0.1,0.2],"score":"0.5"},"n":3,"t":"r\u00e9\"","o":{"p":[1,{"q":null}]}},{"_additional":{"id":"b"},"n":null}]},"Aggregate":{"A":[{"meta":{"count":2}}]}},"class":"A","id":"00000000-0000-0000-0000-000000000001","properties":{"n":3},"vector":[1,2e-3],"creationTimeUnix":17,"results":{"failed":1,"matches":3}}"#;

/// A batch's answer.
const BATCH: &[u8] = br#"[{"id":"a","result":{"status":"SUCCESS"}},{"id":"b\"","result":{"errors":{"error":[{"message":"bad \"n\""}]},"status":"FAILED"}}]"#;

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

/// Reads one request: its head and its Content-Length's body. Returns its
/// request line.
fn read_request(s: &mut TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut b = [0u8; 4096];
    loop {
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..p]).to_string();
            let len = head
                .to_ascii_lowercase()
                .lines()
                .find_map(|l| l.strip_prefix("content-length: ").map(str::to_owned))
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() >= p + 4 + len {
                return head.lines().next().map(str::to_owned);
            }
        }
        match s.read(&mut b) {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&b[..n]),
        }
    }
}

/// A server that answers requests with `script`, in order, on one
/// connection, then hangs up; it records the request lines.
fn serve(script: Vec<Vec<u8>>) -> (u16, Arc<Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        for reply in script {
            let Some(line) = read_request(&mut s) else { return };
            seen2.lock().unwrap().push(line);
            if s.write_all(&reply).is_err() {
                return;
            }
        }
    });
    (port, seen)
}

fn config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .api_key("k")
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)))
        .max_response(64 << 10);
    cfg
}

const OPS: usize = 7;

/// Runs operation `op`, reading all it can.
fn op(c: &mut Conn, op: usize) {
    match op {
        0 => {
            let req = GetRequest {
                class: "A",
                properties: &["n", "t"],
                near_vector: Some(NearVector { vector: &[1.0], ..Default::default() }),
                ..Default::default()
            };
            let Ok(mut hits) = c.search(&req) else { return };
            let _ = (hits.len(), format!("{hits:?}"));
            while let Ok(Some(h)) = hits.next() {
                let _ = (h.id, h.distance, h.certainty, h.score, h.vector.iter().count(), format!("{h:?}"));
                for i in 0..h.row.len() {
                    let _ = (h.row.value(i), h.row.key(i), h.row.is_null(i));
                    let _ = h.get::<Value<'_>, _>(i);
                    let _ = h.get::<i64, _>(i);
                    let _ = h.get::<f64, _>(i);
                    let _ = h.get::<&str, _>(i);
                    let _ = h.get::<bool, _>(i);
                }
                let _ = h.get::<&str, _>("t");
            }
        }
        1 => {
            let _ = c.count("A", Some(&Where::eq(&["n"], 1)), "t");
        }
        2 => {
            let _ = c.get("A", "00000000-0000-0000-0000-000000000001", "", true).map(|s| {
                let _ = s.map(|s| (s.vector.iter().count(), format!("{s:?}")));
            });
        }
        3 => {
            let mut batch = Batch::new();
            let _ = batch.add(&Object { class: "A", ..Default::default() });
            let _ = batch.add(&Object { class: "A", ..Default::default() });
            if let Ok(r) = c.batch_create(&mut batch) {
                let _ = (r.failed(), format!("{r:?}"));
                for it in r.items() {
                    let _ = (it.id, it.error, it.failed);
                }
            }
        }
        4 => {
            let _ = c.create(&Object { class: "A", properties: "{}", ..Default::default() }).map(|s| format!("{s:?}"));
        }
        5 => {
            let _ = c.batch_delete("A", &Where::eq(&["n"], 1), "", true);
            let _ = c.graphql("{x}", "");
        }
        _ => {
            let _ = c.meta().map(|m| format!("{m:?}"));
            let _ = c.class("A");
            let _ = c.exists("A", "00000000-0000-0000-0000-000000000001", "");
        }
    }
}

/// A fake server: it answers `GET /v1/meta` with its version and any
/// other request with the reply set, then hangs up.
struct Fake {
    port: u16,
    reply: Arc<Mutex<Vec<u8>>>,
}

fn fake() -> Fake {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let reply = Arc::new(Mutex::new(Vec::new()));
    let r2 = reply.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { return };
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            while let Some(line) = read_request(&mut s) {
                let info = line.starts_with("GET /v1/meta ");
                let r = if info { ok(META) } else { r2.lock().unwrap().clone() };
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
    for (reply, batch) in
        [(ok(BODY), ok(BATCH)), (chunked(BODY, 7), chunked(BATCH, 7)), (chunked(BODY, 1), chunked(BATCH, 1))]
    {
        let (port, seen) =
            serve(vec![ok(META), reply.clone(), reply.clone(), reply.clone(), batch, reply.clone(), ok(META)]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let req = GetRequest { class: "A", properties: &["n", "t"], limit: 2, ..Default::default() };
        let mut hits = c.search(&req).unwrap();
        assert_eq!(hits.len(), 2);
        let h = hits.next().unwrap().unwrap();
        assert_eq!((h.id, h.distance, h.certainty, h.score), ("xA", Some(1.7e-7), Some(0.99), Some(0.5)));
        assert_eq!((h.get::<i64, _>("n").unwrap(), h.get::<&str, _>("t").unwrap()), (3, "ré\""));
        assert_eq!(h.row.value("o").unwrap(), Value::Json(r#"{"p":[1,{"q":null}]}"#));
        assert_eq!(h.vector.iter().collect::<Vec<_>>(), [0.1, 0.2]);
        let h = hits.next().unwrap().unwrap();
        assert!(h.row.is_null("n") && h.id == "b");
        assert!(hits.next().unwrap().is_none());
        assert_eq!(c.count("A", None, "").unwrap(), 2);
        let s = c.get("A", "00000000-0000-0000-0000-000000000001", "", true).unwrap().unwrap();
        assert_eq!((s.class, s.properties, s.created), ("A", r#"{"n":3}"#, 17));
        assert_eq!(s.vector.iter().collect::<Vec<_>>(), [1.0, 0.002]);
        let mut batch = Batch::new();
        batch.add(&Object { class: "A", ..Default::default() }).unwrap();
        batch.add(&Object { class: "A", properties: r#"{"n":"x"}"#, ..Default::default() }).unwrap();
        let r = c.batch_create(&mut batch).unwrap();
        assert_eq!((r.failed(), r.item(1).unwrap().error, r.item(1).unwrap().id), (1, "bad \"n\"", "b\""));
        assert_eq!(c.batch_delete("A", &Where::gt(&["n"], 1), "t", false).unwrap(), (3, 1));
        assert_eq!(c.meta().unwrap().version, "1.28.4");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen,
            [
                "GET /v1/meta HTTP/1.1",
                "POST /v1/graphql HTTP/1.1",
                "POST /v1/graphql HTTP/1.1",
                "GET /v1/objects/A/00000000-0000-0000-0000-000000000001?include=vector HTTP/1.1",
                "POST /v1/batch/objects HTTP/1.1",
                "DELETE /v1/batch/objects?tenant=t HTTP/1.1",
                "GET /v1/meta HTTP/1.1",
            ]
        );
    }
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
    let deep = format!("{{\"data\":{{\"Get\":{{\"A\":{}}}}}}}", "[".repeat(100_000));
    let many = format!("{{\"data\":{{\"Get\":{{\"A\":[{}]}}}}}}", "{\"n\":1},".repeat(5000) + "{}");
    let wide = format!(
        "{{\"data\":{{\"Get\":{{\"A\":[{{{}\"z\":1}}]}}}}}}",
        (0..5000).map(|i| format!("\"k{i}\":{i},")).collect::<String>()
    );
    for r in [
        b"HTTP/1.1 200 OK\r\nContent-Length: 99999999999\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffff\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10000000\r\n".to_vec(),
        [b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec(), b"1;".repeat(10_000)].concat(),
        b"HTTP/1.1 200 OK\r\nX: y\r\n".repeat(100_000),
        b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 401 No\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 404 No\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 500 Oops\r\nContent-Length: 5\r\n\r\nhello".to_vec(),
        b"HTTP/1.1 422 No\r\nContent-Length: 37\r\n\r\n{\"error\":[{\"message\":\"\\ud800\\u12\"}]}".to_vec(),
        b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\n\r\n{\"data\":{}}".to_vec(),
        b"garbage\r\n\r\n".to_vec(),
        ok(deep.as_bytes()),
        ok(many.as_bytes()),
        ok(wide.as_bytes()),
        ok(b"{\"errors\":[{\"message\":1},2,{\"message\":\"\\ud800\"}]}"),
        ok(b"{\"errors\":[]}"),
        ok(b"{\"data\":{\"Get\":{\"A\":[1,2]}}}"),
        ok(b"{\"data\":{\"Get\":{\"A\":[{\"_additional\":{\"id\":5,\"vector\":[\"x\"]}}]}}}"),
        ok(b"{\"data\":{\"Aggregate\":{\"A\":[{\"meta\":{\"count\":-1}}]}}}"),
        ok(b"[{\"id\":1},{\"result\":{\"errors\":{\"error\":[1,{\"message\":2}]}}}]"),
        ok(b"[]"),
        ok(b"{\"results\":{\"matches\":-1}}"),
        ok(b"{\"vector\":[1,\"x\"]}"),
        ok(b"[1]"),
        ok(b""),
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
        s.write_all(&ok(META)).unwrap();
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
    assert!(c.count("A", None, "").is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(!c.is_closed());
}
