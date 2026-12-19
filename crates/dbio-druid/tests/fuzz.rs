//! Broken and hostile responses: truncated, corrupted and oversized at
//! every point. The client must return an error or a result, never panic
//! and never hang. A fake Druid answers each request from a script.

use dbio_druid::{Config, Conn, Error, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

const ROWS: &[u8] = b"[\"t\",\"n\",\"s\",\"d\",\"b\",\"a\",\"x\"]\n\
[\"LONG\",\"LONG\",\"STRING\",\"DOUBLE\",\"LONG\",\"ARRAY<STRING>\",\"COMPLEX<json>\"]\n\
[\"TIMESTAMP\",\"BIGINT\",\"VARCHAR\",\"DOUBLE\",\"BOOLEAN\",\"ARRAY\",\"OTHER\"]\n\
[\"2026-01-02T03:04:05.006Z\",1,\"x\\u00e9\\\"\",\"NaN\",1,[\"a\",[\"b\"]],{\"k\":null}]\n\
[null,-9223372036854775808,\"\",1.5e3,false,[],null]\n\
\n";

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
    cfg.host("127.0.0.1", port)
        .read_timeout(Duration::from_secs(1))
        .connect_timeout(Some(Duration::from_secs(1)))
        .max_response(64 << 10)
        .max_row(4096);
    cfg
}

/// Connects to a server answering with `script` after the ping, runs a
/// query and reads all it can.
fn run(script: Vec<Vec<u8>>) {
    let mut all = vec![ok(b"true")];
    all.extend(script);
    let port = serve(all);
    let Ok(mut c) = Conn::connect_config(&config(port)) else { return };
    let Ok(mut rows) = c.query("SELECT 1", &()) else { return };
    while let Ok(Some(r)) = rows.next() {
        for i in 0..r.len() {
            let _ = r.value(i);
            let _ = r.get::<Value<'_>, _>(i);
            let _ = r.get::<i64, _>(i);
            let _ = r.get::<&str, _>(i);
            let _ = r.get::<dbio_druid::Timestamp, _>(i);
        }
        let _ = format!("{r:?}");
    }
}

#[test]
fn whole_script_reads() {
    for reply in [ok(ROWS), chunked(ROWS, 7), chunked(ROWS, 1), chunked(ROWS, 4096)] {
        let port = serve(vec![ok(b"true"), reply, ok(br#"{"version":"34.0.0"}"#)]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let mut rows = c.query("SELECT 1", &()).unwrap();
        assert_eq!(rows.columns()[5].type_name(), "ARRAY<STRING>");
        let r = rows.next().unwrap().unwrap();
        assert_eq!(r.get::<dbio_druid::Timestamp, _>("t").unwrap().millis % 1000, 6);
        assert_eq!(r.get::<&str, _>(2).unwrap(), "xé\"");
        assert!(r.get::<f64, _>(3).unwrap().is_nan());
        assert!(r.get::<bool, _>(4).unwrap());
        assert_eq!(r.value(5).unwrap(), Value::Json(r#"["a",["b"]]"#));
        assert_eq!(r.value(6).unwrap(), Value::Json(r#"{"k":null}"#));
        let r = rows.next().unwrap().unwrap();
        assert_eq!(r.get::<i64, _>(1).unwrap(), i64::MIN);
        assert_eq!(r.get::<f64, _>(3).unwrap(), 1500.0);
        assert!(!r.get::<bool, _>(4).unwrap());
        assert!(r.is_null(0));
        assert!(rows.next().unwrap().is_none());
        assert!(rows.next().unwrap().is_none());
        // The same connection serves the next request.
        assert_eq!(c.server_version().unwrap(), "34.0.0");
    }
}

#[test]
fn a_result_cut_short() {
    let cut = &ROWS[..ROWS.len() - 1];
    let port = serve(vec![ok(b"true"), ok(cut)]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    let mut rows = c.query("SELECT 1", &()).unwrap();
    assert!(rows.next().unwrap().is_some());
    assert!(rows.next().unwrap().is_some());
    assert!(matches!(rows.next(), Err(Error::Truncated)));
}

#[test]
fn truncated_bodies() {
    for cut in 0..ROWS.len() {
        run(vec![ok(&ROWS[..cut])]);
    }
}

#[test]
fn corrupted_bodies() {
    for at in 0..ROWS.len() {
        for b in [b'"', b'[', b']', b'{', b'}', b',', b'\\', b'0', b'\n', 0xff, b'x'] {
            let mut body = ROWS.to_vec();
            body[at] = b;
            run(vec![ok(&body)]);
        }
    }
}

#[test]
fn truncated_and_corrupted_responses() {
    let full = chunked(ROWS, 50);
    for cut in 0..full.len() {
        run(vec![full[..cut].to_vec()]);
    }
    for at in 0..full.len() {
        for b in *b"\r\n0f: " {
            let mut r = full.clone();
            r[at] = b;
            run(vec![r]);
        }
    }
}

#[test]
fn hostile_responses() {
    let deep = format!("[\"a\"]\n[\"LONG\"]\n[\"BIGINT\"]\n{}\n\n", "[".repeat(100_000));
    let long = format!("[\"a\"]\n[\"STRING\"]\n[\"VARCHAR\"]\n[\"{}\"]\n\n", "x".repeat(10_000));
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
        b"HTTP/1.1 400 Bad\r\nContent-Length: 30\r\n\r\n{\"errorMessage\":\"\\ud800\\u12\"}".to_vec(),
        b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\n\r\n[\"a\"]\n[\"LONG\"]\n[\"BIGINT\"]\n[1]\n".to_vec(),
        b"garbage\r\n\r\n".to_vec(),
        ok(deep.as_bytes()),
        ok(long.as_bytes()),
        ok(b"[\"a\"]\n[\"LONG\",\"LONG\"]\n[\"BIGINT\"]\n\n"),
        ok(b"[\"a\"]\n[\"LONG\"]\n[\"BIGINT\"]\n[1,2]\n\n"),
        ok(b"[\"a\"]\n[\"LONG\"]\n[\"BIGINT\"]\n[\"x\"]\n\n"),
        ok(b"[\"a\"]\n[\"LONG\"]\n[\"BIGINT\"]\n\n[1]\n"),
        ok(b"[\"a\"]\n[\"LONG\"]\n[\"TIMESTAMP\"]\n[\"2026-02-30\"]\n[1e400]\n\n"),
        ok(b"{\"a\":1}\n"),
    ] {
        run(vec![r]);
    }
}

#[test]
fn a_silent_server_times_out() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        read_request(&mut s);
        s.write_all(&ok(b"true")).unwrap();
        read_request(&mut s);
        // Starts a result, then says nothing more.
        s.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n[\"a\"]\r\n").unwrap();
        std::thread::sleep(Duration::from_secs(5));
        drop(s);
    });
    let mut cfg = config(port);
    cfg.read_timeout(Duration::from_millis(300));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let start = std::time::Instant::now();
    assert!(c.query("SELECT 1", &()).is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(!c.is_closed());
}

const DONE: &[u8] = br#"{"queryId":"query-1","state":"SUCCESS","durationMs":12,"schema":[{"name":"x","type":"BIGINT","nativeType":"LONG"},{"name":"j","type":"OTHER","nativeType":"COMPLEX<json>"}],"result":{"numTotalRows":2,"totalSizeInBytes":40,"pages":[{"id":0},{"id":1}]}}"#;

#[test]
fn statements_read_their_state_and_results() {
    let failed = br#"{"queryId":"query-2","state":"FAILED","durationMs":3,"errorDetails":{"error":"druidException","errorCode":"invalidInput","category":"INVALID_INPUT","errorMessage":"no such table"}}"#;
    let port = serve(vec![
        ok(b"true"),
        ok(br#"{"queryId":"query-1","state":"ACCEPTED","durationMs":-1}"#),
        ok(br#"{"queryId":"query-1","state":"RUNNING"}"#),
        ok(DONE),
        ok(b"[1,{\"a\":[2]}]\n[2,null]\n\n"),
        ok(b"[3,{}]\n\n"),
        ok(failed),
        ok(br#"{"queryId":"query-3","state":"CANCELED"}"#),
    ]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    let st = c.submit("SELECT ?", &(1,)).unwrap();
    assert_eq!((st.id.as_str(), st.state, st.duration_ms), ("query-1", dbio_druid::StatementState::Accepted, None));
    let st = c.wait_statement("query-1", Duration::from_secs(5)).unwrap();
    assert_eq!((st.rows, st.bytes, st.pages, st.duration_ms), (2, 40, 2, Some(12)));
    let mut rows = c.results("query-1").unwrap();
    assert_eq!(rows.columns()[1].type_name(), "COMPLEX<json>");
    let r = rows.next().unwrap().unwrap();
    let j: dbio_druid::Json = r.get(1).unwrap();
    assert_eq!(j.path("a.0").and_then(|v| v.as_i64()), Some(2));
    assert!(r.get::<Option<dbio_druid::Json>, _>(1).unwrap().is_some());
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<i64, _>(0).unwrap(), 2);
    assert!(r.get::<Option<dbio_druid::Json>, _>(1).unwrap().is_none());
    assert!(rows.next().unwrap().is_none());
    let mut rows = c.results_page("query-1", 1).unwrap();
    assert_eq!(rows.next().unwrap().unwrap().get::<i64, _>(0).unwrap(), 3);
    assert!(rows.next().unwrap().is_none());
    match c.wait_statement("query-2", Duration::from_secs(5)) {
        Err(Error::Db(e)) => assert_eq!((e.code.as_str(), e.message.as_str()), ("invalidInput", "no such table")),
        other => panic!("{other:?}"),
    }
    assert!(c.wait_statement("query-3", Duration::from_secs(5)).is_err());
}

#[test]
fn broken_statements_are_refused() {
    for body in [
        &b"{}"[..],
        br#"{"queryId":5}"#,
        br#"{"queryId":"q","state":"SUCCESS","schema":[{"name":1}]}"#,
        br#"{"queryId":"q","state":"SUCCESS","schema":"x","result":{"pages":"y","numTotalRows":-4}}"#,
        br#"{"queryId":"q","state":"SUCCESS","result":{"pages":[1,2,]}}"#,
        br#"{"queryId":"q","state":"FAILED","errorDetails":{"errorMessage":7}}"#,
        br#"{"queryId":"q","state":"#,
        b"[1,2]",
    ] {
        let port = serve(vec![ok(b"true"), ok(body), ok(b"[1]\n\n")]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        let _ = c.statement("q").map(|s| format!("{s:?}"));
        let _ = c.wait_statement("q", Duration::from_millis(300)).map(|s| format!("{s:?}"));
        if let Ok(mut rows) = c.results("q") {
            while let Ok(Some(_)) = rows.next() {}
        }
    }
    // A statement not done has no results to read.
    let port = serve(vec![ok(b"true"), ok(br#"{"queryId":"q","state":"RUNNING"}"#)]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    assert!(matches!(c.results("q"), Err(Error::Usage(_))));
    // Results dropped part-read: nothing is cancelled, the client goes on.
    let port = serve(vec![ok(b"true"), ok(DONE), ok(b"[1,null]\n[2,null]\n\n"), ok(b"true")]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    {
        let mut rows = c.results("query-1").unwrap();
        rows.next().unwrap().unwrap();
    }
    c.ping().unwrap();
}
