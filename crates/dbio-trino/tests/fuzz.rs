//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point. The client must return an error or a result, never panic
//! and never hang. A fake coordinator answers each request from a script.

use dbio_trino::{Config, Conn, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

const INFO: &[u8] = br#"{"nodeVersion":{"version":"1"},"starting":false}"#;

const PAGE: &[u8] = br#"{"id":"q1","nextUri":"http://h:1/v1/statement/q1/2","columns":[{"name":"a","type":"bigint"},{"name":"s","type":"varchar"},{"name":"b","type":"varbinary"},{"name":"j","type":"array(integer)"},{"name":"d","type":"double"}],"data":[[1,"x\u00e9\"","AAE=",[1,[2]],"NaN"],[null,"y",null,null,1.5e3]],"stats":{"state":"RUNNING"}}"#;
const LAST: &[u8] = br#"{"id":"q1","data":[[-9223372036854775808,"",  "",[],-0.0]],"error":null,"updateCount":3}"#;

fn ok(body: &[u8]) -> Vec<u8> {
    let mut r = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n", body.len())
        .into_bytes();
    r.extend_from_slice(body);
    r
}

fn chunked(body: &[u8]) -> Vec<u8> {
    let mut r = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Trino-Set-Session: a=b%20c\r\n\r\n".to_vec();
    for c in body.chunks(37) {
        r.extend_from_slice(format!("{:x}\r\n", c.len()).as_bytes());
        r.extend_from_slice(c);
        r.extend_from_slice(b"\r\n");
    }
    r.extend_from_slice(b"0\r\n\r\n");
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

/// A coordinator that answers requests with `script`, in order, on one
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

/// Connects to a coordinator answering with `script` after the ping, runs
/// a query and reads all it can.
fn run(script: Vec<Vec<u8>>) {
    let mut all = vec![ok(INFO)];
    all.extend(script);
    let port = serve(all);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).max_response(64 << 10);
    let Ok(mut c) = Conn::connect_config(&cfg) else { return };
    let Ok(mut rows) = c.query("SELECT 1", &()) else { return };
    while let Ok(Some(r)) = rows.next() {
        for i in 0..r.len() {
            let _ = r.value(i);
            let _ = r.get::<Value<'_>, _>(i);
            let _ = r.get::<i64, _>(i);
            let _ = r.get::<&str, _>(i);
        }
        let _ = format!("{r:?}");
    }
}

#[test]
fn whole_script_reads() {
    let mut all = vec![ok(INFO), ok(PAGE), chunked(LAST)];
    let port = serve(std::mem::take(&mut all));
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut rows = c.query("SELECT 1", &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<&str, _>(1).unwrap(), "xé\"");
    assert_eq!(r.get::<&[u8], _>(2).unwrap(), [0, 1]);
    assert_eq!(r.value(3).unwrap(), Value::Json("[1,[2]]"));
    assert!(r.get::<f64, _>(4).unwrap().is_nan());
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<f64, _>(4).unwrap(), 1500.0);
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<i64, _>(0).unwrap(), i64::MIN);
    assert!(rows.next().unwrap().is_none());
    assert_eq!(rows.update_count(), Some(3));
    assert_eq!(c.session_property("a"), Some("b c"));
}

#[test]
fn truncated_bodies() {
    for cut in 0..PAGE.len() {
        let body = &PAGE[..cut];
        run(vec![ok(body)]);
    }
    for cut in 0..LAST.len() {
        run(vec![ok(PAGE), ok(&LAST[..cut])]);
    }
}

#[test]
fn corrupted_bodies() {
    for at in 0..PAGE.len() {
        for b in [b'"', b'[', b']', b'{', b'}', b',', b'\\', b'0', 0xff, b'x'] {
            let mut body = PAGE.to_vec();
            body[at] = b;
            run(vec![ok(&body), ok(LAST)]);
        }
    }
}

#[test]
fn truncated_and_corrupted_responses() {
    let full = chunked(PAGE);
    for cut in 0..full.len() {
        run(vec![full[..cut].to_vec()]);
    }
    for at in 0..full.len().min(200) {
        for b in *b"\r\n0f: " {
            let mut r = full.clone();
            r[at] = b;
            run(vec![r]);
        }
    }
}

#[test]
fn hostile_responses() {
    let deep = format!("{{\"id\":\"q\",\"columns\":[],\"data\":{}}}", "[".repeat(100_000));
    for r in [
        b"HTTP/1.1 200 OK\r\nContent-Length: 99999999999\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffff\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10000000\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nX: y\r\n".repeat(100_000),
        b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 401 No\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 500 Oops\r\nContent-Length: 5\r\n\r\nhello".to_vec(),
        b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}".to_vec(),
        b"garbage\r\n\r\n".to_vec(),
        ok(deep.as_bytes()),
        ok(br#"{"data":[[1]]}"#),
        ok(br#"{"columns":[{"name":"a","type":"bigint"}],"data":[[1,2]]}"#),
        ok(br#"{"columns":[{"name":"a","type":"bigint"}],"data":[["x"]]}"#),
        ok(br#"{"columns":[{"name":"a","type":"varbinary"}],"data":[["!!"]]}"#),
        ok(br#"{"nextUri":"no-slash"}"#),
        ok(br#"{"nextUri":"/a\r\nX: y"}"#),
        ok(br#"{"error":{"message":"m","errorCode":1e99,"errorLocation":{"lineNumber":"x"}}}"#),
        ok(br#"{"columns":"x"}"#),
    ] {
        run(vec![r]);
    }
}

#[test]
fn a_silent_coordinator_times_out() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        read_request(&mut s);
        s.write_all(&ok(INFO)).unwrap();
        // Says nothing more.
        std::thread::sleep(Duration::from_secs(5));
        drop(s);
    });
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_millis(300));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let start = std::time::Instant::now();
    assert!(c.query("SELECT 1", &()).is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
}
