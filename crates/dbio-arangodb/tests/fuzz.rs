//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point. The client must return an error or a result, never panic
//! and never hang. A fake server answers each request from a script.

use dbio_arangodb::{CollectionOptions, Config, Conn, Format, QueryOptions, Value, WriteOptions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const VERSION: &[u8] = br#"{"server":"arango","version":"3.12.4","license":"community"}"#;

/// One body that every reader finds its part in: a batch's, a document's,
/// a list's.
const BODY: &[u8] = br#"{"result":[{"_key":"a\"1","n":1,"s":"x\u00e9\"","f":1.5,"b":true,"z":null,"o":{"p":[1,{"q":null}]}},2,"s",[1,2],{"name":"c","id":"9","type":3,"isSystem":false}],"hasMore":false,"count":5,"cached":false,"extra":{"stats":{"writesExecuted":0},"warnings":[]},"error":false,"code":201,"_id":"c/a\"1","_key":"a\"1","_rev":"_r\u00e9","new":{"x":1},"version":"3.12.4"}"#;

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
                return Some(String::from_utf8_lossy(&buf).into_owned());
            }
        }
        match s.read(&mut b) {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&b[..n]),
        }
    }
}

/// A server that answers requests with `script`, in order, on one
/// connection, then hangs up; it records the requests.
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
        .user("root", "pw")
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)))
        .max_response(64 << 10);
    cfg
}

const OPS: usize = 10;

/// Runs operation `op`, reading all it can.
fn op(c: &mut Conn, op: usize) {
    match op {
        0 | 1 => {
            let opts = QueryOptions { count: op == 1, ..Default::default() };
            let Ok(mut cur) = c.query_with("RETURN 1", &(("a", 1),), &opts) else { return };
            let _ = (cur.count(), cur.extra(), cur.has_more(), format!("{cur:?}"));
            // A server that sends batches for ever sends results for ever.
            for _ in 0..100 {
                let Ok(Some(r)) = cur.next() else { break };
                for i in 0..r.len() {
                    let _ = (r.value(i), r.key(i), r.is_null(i));
                    let _ = r.get::<Value<'_>, _>(i);
                    let _ = r.get::<i64, _>(i);
                    let _ = r.get::<f64, _>(i);
                    let _ = r.get::<&str, _>(i);
                    let _ = r.get::<bool, _>(i);
                }
                let _ = (r.get::<&str, _>("s"), r.json(), r.is_object(), format!("{r:?}"));
            }
        }
        2 => {
            let opts = WriteOptions { return_new: true, if_match: "_r", ..Default::default() };
            let _ = c.create_document("c", "{}", &opts).map(|m| format!("{m:?}"));
        }
        3 => {
            let _ = c.read_document("c", "k").map(|d| format!("{d:?}"));
        }
        4 => {
            let _ = c.collections();
            let _ = c.databases();
        }
        6 => {
            let _ = c.create_documents("c", "[{}]", &WriteOptions::default()).map(|b| format!("{b:?}"));
            let _ = c.import("c", "{}\n", &dbio_arangodb::ImportOptions::default()).map(|s| format!("{s:?}"));
        }
        7 => {
            let opts = dbio_arangodb::TransactionOptions { write: &["c"], ..Default::default() };
            if c.begin_transaction(&opts).is_ok() {
                let _ = c.read_document("c", "k");
                let _ = c.commit();
            }
        }
        8 => {
            let opts = dbio_arangodb::TransactionOptions::default();
            let _ = c.js_transaction("function () { return 1; }", "", &opts).map(str::len);
        }
        9 => {
            let _ = c.views().map(|v| format!("{v:?}"));
            let _ = c.view_properties("v").map(str::len);
        }
        _ => {
            let _ = c.version();
            let _ = c.request("GET", "/_api/x", "");
        }
    }
}

/// A fake server: it answers a version request with its version and any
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
                let info = line.starts_with("GET /_db/_system/_api/version ");
                let r = if info { ok(VERSION) } else { r2.lock().unwrap().clone() };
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
        let (port, _) = serve(vec![ok(VERSION), reply.clone(), reply.clone(), reply.clone(), ok(VERSION)]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let mut cur = c.query("RETURN 1", &()).unwrap();
        assert_eq!((cur.count(), cur.extra()), (Some(5), r#"{"stats":{"writesExecuted":0},"warnings":[]}"#));
        let r = cur.next().unwrap().unwrap();
        assert_eq!((r.len(), r.key(0), r.get::<&str, _>("_key").unwrap()), (7, Some("_key"), "a\"1"));
        assert_eq!((r.get::<i64, _>("n").unwrap(), r.get::<&str, _>("s").unwrap()), (1, "xé\""));
        assert_eq!(r.value("o").unwrap(), Value::Json(r#"{"p":[1,{"q":null}]}"#));
        assert!(r.is_null("z") && r.get::<bool, _>("b").unwrap());
        let r = cur.next().unwrap().unwrap();
        assert_eq!((r.len(), r.get::<i64, _>(0).unwrap(), r.is_object()), (1, 2, false));
        assert_eq!(cur.next().unwrap().unwrap().get::<&str, _>(0).unwrap(), "s");
        assert_eq!(cur.next().unwrap().unwrap().get::<&str, _>(0).unwrap(), "[1,2]");
        assert!(cur.next().unwrap().unwrap().is_object());
        assert!(cur.next().unwrap().is_none());
        let m = c.create_document("c", "{}", &WriteOptions { return_new: true, ..Default::default() }).unwrap();
        assert_eq!((m.key, m.id, m.rev, m.new), ("a\"1", "c/a\"1", "_ré", r#"{"x":1}"#));
        let d = c.read_document("c", "k").unwrap();
        assert_eq!(d.rev, "_ré");
        assert_eq!(c.version().unwrap(), "3.12.4");
    }
}

#[test]
fn a_cursor_left_open_is_deleted() {
    let first = br#"{"result":[1,2],"hasMore":true,"id":"77"}"#;
    let next = br#"{"result":[3],"hasMore":true,"id":"77"}"#;
    let (port, seen) = serve(vec![ok(VERSION), ok(first), ok(next), ok(b"{}"), ok(VERSION), ok(first), ok(b"{}")]);
    let mut cfg = config(port);
    cfg.batch_size(2).database("my db");
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut cur = c.query("FOR i IN 1..9 RETURN i", &()).unwrap();
    let mut n = 0;
    while let Some(r) = cur.next().unwrap() {
        n += r.get::<i64, _>(0).unwrap();
        if n == 6 {
            break;
        }
    }
    assert_eq!(c.version().unwrap(), "3.12.4");
    let mut cur = c.query("RETURN 1", &()).unwrap();
    cur.next().unwrap();
    c.close().unwrap();
    let seen: Vec<String> =
        seen.lock().unwrap().iter().map(|r| r.lines().next().unwrap_or_default().to_owned()).collect();
    assert_eq!(
        seen,
        [
            "GET /_db/my%20db/_api/version HTTP/1.1",
            "POST /_db/my%20db/_api/cursor HTTP/1.1",
            "POST /_db/my%20db/_api/cursor/77 HTTP/1.1",
            "DELETE /_db/my%20db/_api/cursor/77 HTTP/1.1",
            "GET /_db/my%20db/_api/version HTTP/1.1",
            "POST /_db/my%20db/_api/cursor HTTP/1.1",
            "DELETE /_db/my%20db/_api/cursor/77 HTTP/1.1",
        ]
    );
    let _ = CollectionOptions::default();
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
    let deep = format!("{{\"result\":{}}}", "[".repeat(100_000));
    let many = format!("{{\"result\":[{}],\"hasMore\":false}}", "{\"a\":1},".repeat(5000) + "1");
    let wide =
        format!("{{\"result\":[{{{}\"z\":1}}]}}", (0..5000).map(|i| format!("\"k{i}\":{i},")).collect::<String>());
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
        b"HTTP/1.1 404 No\r\nContent-Length: 47\r\n\r\n{\"errorNum\":-1,\"errorMessage\":\"\\ud800\\u12\"} ".to_vec(),
        b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\n\r\n{\"result\":[1]}".to_vec(),
        b"garbage\r\n\r\n".to_vec(),
        ok(deep.as_bytes()),
        ok(many.as_bytes()),
        ok(wide.as_bytes()),
        ok(b"{\"result\":[1],\"hasMore\":true}"),
        ok(b"{\"result\":[1],\"hasMore\":true,\"id\":7}"),
        ok(b"{\"result\":[],\"hasMore\":true,\"id\":\"7\"}"),
        ok(b"{\"result\":{\"a\":1},\"count\":-1}"),
        ok(b"{\"result\":[{\"a\":1,\"a\":2,\"\":3}],\"count\":1e99}"),
        ok(b"{\"_key\":1,\"_rev\":[]}"),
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
        s.write_all(&ok(VERSION)).unwrap();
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
    assert!(c.query("RETURN 1", &()).is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(!c.is_closed());
}

#[test]
fn hostile_batches_transactions_and_views() {
    let f = fake();
    for body in [
        &br#"{"result":{"id":"a\r\nx-y: z"}}"#[..],
        br#"{"result":{"id":7}}"#,
        br#"{"result":{}}"#,
        br#"{"result":"x"}"#,
        br#"[{"error":true},{"error":"t"},1,[{"error":true}]]"#,
        br#"[{"error":true"#,
        br#"{"created":-1,"errors":1e99,"empty":"x","updated":[],"ignored":{}}"#,
        br#"{"result":[{"name":1,"type":[]},2]}"#,
        br#"{"result":{"a":[1,2,3]},"error":false}"#,
        b"[]",
        b"{}",
    ] {
        f.run(ok(body), 6..OPS);
    }
}

#[test]
fn a_transaction_id_goes_with_every_request() {
    let (port, seen) = serve(vec![
        ok(VERSION),
        ok(br#"{"error":false,"code":201,"result":{"id":"123","status":"running"}}"#),
        ok(br#"{"_key":"k","_id":"c/k","_rev":"r"}"#),
        ok(br#"{"error":false,"result":{"id":"123","status":"committed"}}"#),
        ok(br#"{"_key":"k","_id":"c/k","_rev":"r"}"#),
    ]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    let opts = dbio_arangodb::TransactionOptions {
        read: &["r"],
        write: &["c"],
        exclusive: &["x"],
        wait_for_sync: true,
        allow_implicit: true,
        lock_timeout: Some(Duration::from_millis(1500)),
        max_size: 1 << 20,
    };
    assert_eq!(c.begin_transaction(&opts).unwrap(), "123");
    c.read_document("c", "k").unwrap();
    c.commit().unwrap();
    c.read_document("c", "k").unwrap();
    let seen = seen.lock().unwrap();
    assert!(seen[1].contains(r#""collections":{"read":["r"],"write":["c"],"exclusive":["x"]},"waitForSync":true,"allowImplicit":true,"lockTimeout":1.500,"maxTransactionSize":1048576"#), "{}", seen[1]);
    assert!(seen[2].contains("x-arango-trx-id: 123\r\n"), "{}", seen[2]);
    assert!(seen[3].starts_with("PUT /_db/_system/_api/transaction/123 "), "{}", seen[3]);
    assert!(!seen[4].contains("x-arango-trx-id"), "{}", seen[4]);
    assert!(c.commit().is_err());
}

// ---- VelocyPack ---------------------------------------------------------------

/// A value to write as VelocyPack.
enum V {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    F(f64),
    S(&'static str),
    A(Vec<V>),
    O(Vec<(&'static str, V)>),
}

/// Writes `v` as VelocyPack, its arrays and objects in the layout `l`
/// picks: compact, or with an index table of 1, 2 or 8-byte offsets.
fn vp(v: &V, l: &mut usize, out: &mut Vec<u8>) {
    match v {
        V::Null => out.push(0x18),
        V::Bool(b) => out.push(if *b { 0x1a } else { 0x19 }),
        V::Int(n) if (0..=9).contains(n) => out.push(0x30 + *n as u8),
        V::Int(n) if (-6..0).contains(n) => out.push((0x40 + *n) as u8),
        V::Int(n) => {
            out.push(0x27);
            out.extend_from_slice(&n.to_le_bytes());
        }
        V::UInt(n) => {
            out.push(0x2f);
            out.extend_from_slice(&n.to_le_bytes());
        }
        V::F(f) => {
            out.push(0x1b);
            out.extend_from_slice(&f.to_le_bytes());
        }
        V::S(s) if s.len() <= 126 => {
            out.push(0x40 + s.len() as u8);
            out.extend_from_slice(s.as_bytes());
        }
        V::S(s) => {
            out.push(0xbf);
            out.extend_from_slice(&(s.len() as u64).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        V::A(items) if items.is_empty() => out.push(0x01),
        V::O(items) if items.is_empty() => out.push(0x0a),
        V::A(_) | V::O(_) => {
            let object = matches!(v, V::O(_));
            let mut body = Vec::new();
            let mut offs = Vec::new();
            match v {
                V::A(items) => {
                    for it in items {
                        offs.push(body.len());
                        vp(it, l, &mut body);
                    }
                }
                V::O(items) => {
                    for (k, it) in items {
                        offs.push(body.len());
                        vp(&V::S(k), l, &mut body);
                        vp(it, l, &mut body);
                    }
                }
                _ => unreachable!(),
            }
            *l += 1;
            let n = offs.len();
            match *l % 3 {
                0 => {
                    // Compact: lengths 7 bits a byte.
                    let var = |mut x: usize, o: &mut Vec<u8>| loop {
                        let b = (x & 0x7f) as u8;
                        x >>= 7;
                        if x == 0 {
                            o.push(b);
                            break;
                        }
                        o.push(b | 0x80);
                    };
                    let mut tail = Vec::new();
                    var(n, &mut tail);
                    tail.reverse();
                    let mut total = 1 + body.len() + tail.len();
                    let mut head = Vec::new();
                    loop {
                        head.clear();
                        var(total + head.len(), &mut head);
                        let mut h2 = Vec::new();
                        var(1 + head.len() + body.len() + tail.len(), &mut h2);
                        if h2.len() == head.len() {
                            total = 1 + head.len() + body.len() + tail.len();
                            head.clear();
                            var(total, &mut head);
                            break;
                        }
                        total += 1;
                    }
                    out.push(if object { 0x14 } else { 0x13 });
                    out.extend_from_slice(&head);
                    out.extend_from_slice(&body);
                    out.extend_from_slice(&tail);
                }
                1 if 3 + 2 + body.len() + n <= 255 => {
                    // 1-byte lengths, with two bytes of padding.
                    let start = 3 + 2;
                    let len = start + body.len() + n;
                    out.extend_from_slice(&[if object { 0x0f } else { 0x06 }, len as u8, n as u8, 0, 0]);
                    out.extend_from_slice(&body);
                    out.extend(offs.iter().map(|o| (start + o) as u8));
                }
                _ => {
                    // 8-byte lengths, the count at the end.
                    let start = 9;
                    let len = start + body.len() + 8 * n + 8;
                    out.push(if object { 0x12 } else { 0x09 });
                    out.extend_from_slice(&(len as u64).to_le_bytes());
                    out.extend_from_slice(&body);
                    for o in &offs {
                        out.extend_from_slice(&((start + o) as u64).to_le_bytes());
                    }
                    out.extend_from_slice(&(n as u64).to_le_bytes());
                }
            }
        }
    }
}

/// [`BODY`] as VelocyPack.
fn vp_body() -> Vec<u8> {
    use V::*;
    let doc = O(vec![
        ("_key", S("a\"1")),
        ("n", Int(1)),
        ("s", S("x\u{e9}\"")),
        ("f", F(1.5)),
        ("b", Bool(true)),
        ("z", Null),
        ("o", O(vec![("p", A(vec![Int(1), O(vec![("q", Null)])]))])),
    ]);
    let body = O(vec![
        (
            "result",
            A(vec![
                doc,
                Int(2),
                S("s"),
                A(vec![Int(1), Int(2)]),
                O(vec![("name", S("c")), ("id", S("9")), ("type", Int(3)), ("isSystem", Bool(false))]),
                F(3.0),
                UInt(u64::MAX),
                Int(-3),
                Int(-1_000_000),
                S(
                    "a long string, longer than one hundred and twenty-six bytes, so that it takes the head with an eight-byte length.....",
                ),
            ]),
        ),
        ("hasMore", Bool(false)),
        ("count", Int(10)),
        ("cached", Bool(false)),
        ("extra", O(vec![("stats", O(vec![("writesExecuted", Int(0))])), ("warnings", A(vec![]))])),
        ("error", Bool(false)),
        ("code", Int(201)),
        ("_id", S("c/a\"1")),
        ("_key", S("a\"1")),
        ("_rev", S("_r\u{e9}")),
        ("new", O(vec![("x", Int(1))])),
        ("version", S("3.12.4")),
    ]);
    let mut out = Vec::new();
    vp(&body, &mut 0, &mut out);
    out
}

fn ok_vp(body: &[u8]) -> Vec<u8> {
    let mut r =
        format!("HTTP/1.1 200 OK\r\nContent-Type: application/x-velocypack\r\nContent-Length: {}\r\n\r\n", body.len())
            .into_bytes();
    r.extend_from_slice(body);
    r
}

#[test]
fn velocypack_reads() {
    let body = vp_body();
    let mut version = Vec::new();
    vp(&V::O(vec![("server", V::S("arango")), ("version", V::S("3.12.4"))]), &mut 0, &mut version);
    let err = br#"{"code":404,"error":true,"errorMessage":"no such cursor","errorNum":1600}"#;
    let mut reply404 = ok(err);
    reply404.splice(9..15, b"404 NF".iter().copied());
    let (port, seen) =
        serve(vec![ok_vp(&version), ok_vp(&body), ok_vp(&body), ok_vp(&body), ok_vp(&version), ok_vp(&body), reply404]);
    let mut cfg = config(port);
    cfg.format(Format::VelocyPack);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut cur = c.query("RETURN 1", &()).unwrap();
    assert_eq!((cur.count(), cur.extra()), (Some(10), r#"{"stats":{"writesExecuted":0},"warnings":[]}"#));
    let r = cur.next().unwrap().unwrap();
    assert_eq!((r.len(), r.key(0), r.get::<&str, _>("_key").unwrap()), (7, Some("_key"), "a\"1"));
    assert_eq!((r.get::<i64, _>("n").unwrap(), r.get::<&str, _>("s").unwrap()), (1, "x\u{e9}\""));
    assert_eq!(r.get::<f64, _>("f").unwrap(), 1.5);
    assert_eq!(r.value("o").unwrap(), Value::Json(r#"{"p":[1,{"q":null}]}"#));
    assert!(r.is_null("z") && r.get::<bool, _>("b").unwrap() && r.is_object());
    assert_eq!(r.json(), r#"{"_key":"a\"1","n":1,"s":"xé\"","f":1.5,"b":true,"z":null,"o":{"p":[1,{"q":null}]}}"#);
    assert_eq!(format!("{r:?}"), r.json());
    let r = cur.next().unwrap().unwrap();
    assert_eq!((r.len(), r.get::<i64, _>(0).unwrap(), r.is_object(), r.json()), (1, 2, false, "2"));
    assert_eq!(cur.next().unwrap().unwrap().get::<&str, _>(0).unwrap(), "s");
    let r = cur.next().unwrap().unwrap();
    assert_eq!((r.get::<&str, _>(0).unwrap(), r.json()), ("[1,2]", "[1,2]"));
    assert!(cur.next().unwrap().unwrap().is_object());
    // A whole double is an integer, as the server's JSON writes it; one past
    // i64 a double.
    assert_eq!(cur.next().unwrap().unwrap().value(0).unwrap(), Value::Int(3));
    assert_eq!(cur.next().unwrap().unwrap().value(0).unwrap(), Value::Double(u64::MAX as f64));
    assert_eq!(cur.next().unwrap().unwrap().value(0).unwrap(), Value::Int(-3));
    assert_eq!(cur.next().unwrap().unwrap().value(0).unwrap(), Value::Int(-1_000_000));
    assert!(cur.next().unwrap().unwrap().get::<&str, _>(0).unwrap().ends_with("length....."));
    assert!(cur.next().unwrap().is_none());
    let m = c.create_document("c", "{}", &WriteOptions { return_new: true, ..Default::default() }).unwrap();
    assert_eq!((m.key, m.id, m.rev, m.new), ("a\"1", "c/a\"1", "_r\u{e9}", r#"{"x":1}"#));
    let d = c.read_document("c", "k").unwrap();
    assert_eq!(d.rev, "_r\u{e9}");
    assert!(d.json.starts_with(r#"{"result":[{"_key":"a\"1","n":1,"#));
    assert_eq!(c.version().unwrap(), "3.12.4");
    assert!(c.request("GET", "/_api/x", "").unwrap().ends_with(r#""version":"3.12.4"}"#));
    // An error that comes as JSON is read as JSON.
    let e = c.read_document("c", "k").unwrap_err();
    assert!(e.to_string().contains("no such cursor"), "{e}");
    assert!(seen.lock().unwrap()[1].contains("Accept: application/x-velocypack"));
}

#[test]
fn broken_velocypack_never_panics() {
    let body = vp_body();
    let f = fake();
    let run = |reply: Vec<u8>, ops: [usize; 2]| {
        *f.reply.lock().unwrap() = reply;
        for n in ops {
            let mut cfg = config(f.port);
            cfg.format(Format::VelocyPack);
            if let Ok(mut c) = Conn::connect_config(&cfg) {
                op(&mut c, n);
            }
        }
    };
    for cut in 0..body.len() {
        run(ok_vp(&body[..cut]), [cut % OPS, (cut + 3) % OPS]);
    }
    for at in 0..body.len() {
        for (k, b) in [0x00u8, 0x01, 0x0b, 0x13, 0x18, 0x27, 0x3f, 0x7f, 0xbf, 0xc8, 0xff].into_iter().enumerate() {
            let mut v = body.clone();
            v[at] = b;
            run(ok_vp(&v), [(at + k) % OPS, (at + k + 5) % OPS]);
        }
    }
}
