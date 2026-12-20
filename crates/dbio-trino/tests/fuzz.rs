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
            if let Ok(j) = r.get::<dbio_trino::Json<'_>, _>(i) {
                let _ = j.iter().count();
                let _ = j.entries().count();
                let _ = j.at(0).and_then(|v| v.as_str());
                let _ = j.path("a.b");
            }
        }
        let _ = format!("{r:?}");
    }
    let _ = format!("{:?}", rows.stats());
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

#[test]
fn stats_read_whatever_comes() {
    let page = br#"{"id":"q1","nextUri":"http://h:1/v1/statement/q1/2","stats":{"state":"PLANNING","queued":true,"scheduled":false,"progressPercentage":42.5,"nodes":3,"totalSplits":10,"queuedSplits":2,"runningSplits":3,"completedSplits":5,"cpuTimeMillis":7,"wallTimeMillis":8,"queuedTimeMillis":9,"elapsedTimeMillis":10,"processedRows":11,"processedBytes":12,"physicalInputBytes":13,"peakMemoryBytes":14,"spilledBytes":15,"rootStage":{"stageId":"0","subStages":[]}}}"#;
    let last = br#"{"id":"q1","stats":{"state":"FINISHED","progressPercentage":"x","nodes":-1,"totalSplits":1e400,"completedSplits":99999999999999999999999,"queued":"yes"},"updateCount":1}"#;
    let port = serve(vec![ok(INFO), ok(page), ok(last)]);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut seen = Vec::new();
    c.execute_with("SELECT 1", &(), |s| seen.push(*s)).unwrap();
    assert_eq!(seen.len(), 2);
    let first = seen[0];
    assert_eq!(first.state, dbio_trino::QueryState::Planning);
    assert!(first.queued && !first.scheduled);
    assert_eq!(first.progress, Some(0.425));
    assert_eq!(
        (first.nodes, first.total_splits, first.queued_splits, first.running_splits, first.completed_splits),
        (3, 10, 2, 3, 5)
    );
    assert_eq!((first.cpu_time_ms, first.wall_time_ms, first.queued_time_ms, first.elapsed_time_ms), (7, 8, 9, 10));
    assert_eq!(
        (
            first.processed_rows,
            first.processed_bytes,
            first.physical_input_bytes,
            first.peak_memory_bytes,
            first.spilled_bytes
        ),
        (11, 12, 13, 14, 15)
    );
    // Values of the wrong kind or out of range read as nothing.
    let s = c.stats();
    assert_eq!(s.state, dbio_trino::QueryState::Finished);
    assert_eq!((s.progress, s.nodes, s.total_splits, s.completed_splits, s.queued), (None, 0, 0, 0, false));
}

#[test]
fn broken_stats_are_refused_or_read() {
    let bodies: [&[u8]; 6] = [
        br#"{"id":"q1","stats":{"state":}}"#,
        br#"{"id":"q1","stats":[1,2]}"#,
        br#"{"id":"q1","stats":"RUNNING"}"#,
        br#"{"id":"q1","stats":{"state":"RUNNING""#,
        br#"{"id":"q1","stats":{"state":"\u0000","nodes":[{"a":1}]}}"#,
        br#"{"id":"q1","stats":null}"#,
    ];
    for b in bodies {
        let port = serve(vec![ok(INFO), ok(b)]);
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1));
        let mut c = Conn::connect_config(&cfg).unwrap();
        let _ = c.execute_with("SELECT 1", &(), |s| {
            let _ = format!("{s:?}");
        });
    }
}

/// Reads one request and returns its head and body, as text.
fn take_request(s: &mut TcpStream) -> Option<String> {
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
                return Some(String::from_utf8_lossy(&buf).into_owned());
            }
        }
        match s.read(&mut b) {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&b[..n]),
        }
    }
}

/// A coordinator that answers with `script`, one connection after
/// another, and keeps each request it got.
fn serve_recording(script: Vec<Vec<u8>>) -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        let mut script = script.into_iter();
        while let Ok((mut s, _)) = l.accept() {
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            while let Some(req) = take_request(&mut s) {
                log.lock().unwrap().push(req);
                let Some(reply) = script.next() else { return };
                if s.write_all(&reply).is_err() {
                    break;
                }
            }
        }
    });
    (port, seen)
}

fn unauthorized(challenge: &str) -> Vec<u8> {
    format!("HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: {challenge}\r\nContent-Length: 0\r\n\r\n").into_bytes()
}

#[test]
fn external_login_gets_a_token_and_shares_it() {
    let challenge = r#"Bearer x_redirect_server="http://127.0.0.1/oauth2/token/initiate/ab", x_token_server="http://127.0.0.1/oauth2/token/ab""#;
    let (port, seen) = serve_recording(vec![
        ok(INFO),
        unauthorized(challenge),
        ok(br#"{"nextUri":"http://127.0.0.1/oauth2/token/ab?n=2"}"#),
        ok(br#"{"token":"t0k\u0065n"}"#),
        ok(br#"{"id":"q","columns":[{"name":"a","type":"integer"}],"data":[[7]]}"#),
        // A second client of the same Config: the token goes with its ping.
        ok(INFO),
        // Expired: the shared token is the one refused, so it logs in again.
        unauthorized(challenge),
        ok(br#"{"token":"fresh"}"#),
        ok(br#"{"id":"q","columns":[{"name":"a","type":"integer"}],"data":[[8]]}"#),
    ]);
    let opened = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let o = opened.clone();
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .poll_timeout(Duration::from_secs(2))
        .external_auth(move |url| o.lock().unwrap().push(url.into()), Duration::from_secs(5));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let v: i32 = c.query_scalar("SELECT 7", &()).unwrap();
    assert_eq!(v, 7);
    assert_eq!(*opened.lock().unwrap(), ["http://127.0.0.1/oauth2/token/initiate/ab"]);
    // The fake coordinator serves one connection at a time.
    c.close().unwrap();
    let mut c2 = Conn::connect_config(&cfg).unwrap();
    let v: i32 = c2.query_scalar("SELECT 8", &()).unwrap();
    assert_eq!(v, 8);
    let seen = seen.lock().unwrap();
    assert!(seen[2].starts_with("GET /oauth2/token/ab HTTP/1.1"), "{}", seen[2]);
    assert!(seen[3].starts_with("GET /oauth2/token/ab?n=2 HTTP/1.1"), "{}", seen[3]);
    // The statement sent again, with the token and its body.
    assert!(seen[4].starts_with("POST /v1/statement"), "{}", seen[4]);
    assert_eq!(seen[4].matches("Authorization: ").count(), 1, "{}", seen[4]);
    assert!(seen[4].contains("Authorization: Bearer t0ken\r\n"), "{}", seen[4]);
    assert!(seen[4].ends_with("SELECT 7"), "{}", seen[4]);
    assert!(seen[5].contains("Authorization: Bearer t0ken\r\n"), "{}", seen[5]);
    assert!(seen[8].contains("Authorization: Bearer fresh\r\n"), "{}", seen[8]);
    assert!(seen[8].ends_with("SELECT 8"), "{}", seen[8]);
}

#[test]
fn external_login_failures() {
    let challenge = r#"Bearer x_token_server="http://127.0.0.1/oauth2/token/ab""#;
    let cases: Vec<(Vec<Vec<u8>>, &str)> = vec![
        // The token server says no.
        (vec![unauthorized(challenge), ok(br#"{"error":"denied"}"#)], "denied"),
        // A token server on another host is not asked.
        (vec![unauthorized(r#"Bearer x_token_server="http://evil.example/t""#)], "another host"),
        // A token that cannot go in a header.
        (vec![unauthorized(challenge), ok(br#"{"token":"a\r\nX: y"}"#)], "header"),
        // Neither a token nor where to ask next.
        (vec![unauthorized(challenge), ok(br#"{}"#)], "nextUri"),
        // Refused even with the token: no second login.
        (vec![unauthorized(challenge), ok(br#"{"token":"t"}"#), unauthorized(challenge)], "refused the credentials"),
        // A 401 without a login to ask for.
        (vec![unauthorized("Basic realm=\"x\"")], "refused the credentials"),
        // Broken replies.
        (vec![unauthorized(challenge), ok(br#"{"token":"#)], ""),
        (vec![unauthorized(challenge), b"HTTP/1.1 500 Oops\r\nContent-Length: 2\r\n\r\nno".to_vec()], "500"),
    ];
    for (script, want) in cases {
        let mut all = vec![ok(INFO)];
        all.extend(script);
        let (port, _) = serve_recording(all);
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).external_auth(|_| {}, Duration::from_secs(3));
        let mut c = Conn::connect_config(&cfg).unwrap();
        let e = c.execute("SELECT 1", &()).unwrap_err().to_string();
        assert!(e.contains(want), "{e} lacks {want}");
    }
}

#[test]
fn external_login_gives_up_in_time() {
    let challenge = r#"Bearer x_token_server="/oauth2/token/ab""#;
    let mut script = vec![ok(INFO), unauthorized(challenge)];
    script.extend((0..50).map(|_| ok(br#"{"nextUri":"/oauth2/token/ab"}"#)));
    let (port, _) = serve_recording(script);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).external_auth(|_| {}, Duration::from_millis(900));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let start = std::time::Instant::now();
    let e = c.execute("SELECT 1", &()).unwrap_err().to_string();
    assert!(e.contains("timeout"), "{e}");
    assert!(start.elapsed() < Duration::from_secs(3));
}

fn b64(data: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in data.chunks(3) {
        let n = c.iter().enumerate().fold(0u32, |n, (i, &b)| n | (u32::from(b) << (16 - 8 * i)));
        for i in 0..4 {
            if i <= c.len() {
                out.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[test]
fn spooled_segments_read_inline_and_from_storage() {
    let (storage, seen) = serve_recording(vec![
        b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /real/1\r\nContent-Length: 0\r\n\r\n".to_vec(),
        ok(br#"[[3,"c"],[4,"d\"q"]]"#),
        ok(b""),
        ok(br#"[[5,"e"]]"#),
        ok(b""),
    ]);
    let inline = b64(br#"[[1,"a"],[2,"b"]]"#).replace('/', "\\/");
    let page = format!(
        r#"{{"id":"q","nextUri":"http://127.0.0.1/v1/statement/q/2","columns":[{{"name":"n","type":"integer"}},{{"name":"s","type":"varchar"}}],"data":{{"encoding":"json","segments":[{{"type":"inline","data":"{inline}","metadata":{{"rowOffset":0,"rowsCount":2,"segmentSize":20}}}},{{"type":"spooled","uri":"http://127.0.0.1:{storage}/v1/spooled/download/1","ackUri":"http://127.0.0.1:{storage}/v1/spooled/ack/1","metadata":{{"rowOffset":2,"rowsCount":2}},"headers":{{"x-trino-key":["k\u0031"],"x-two":["a","b"]}}}}]}}}}"#
    );
    let last = format!(
        r#"{{"id":"q","data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"http://127.0.0.1:{storage}/v1/spooled/download/2","ackUri":"http://127.0.0.1:{storage}/v1/spooled/ack/2"}},{{"type":"inline","data":"{}"}}]}}}}"#,
        b64(b"[]")
    );
    let (port, coordinator) = serve_recording(vec![ok(INFO), ok(page.as_bytes()), ok(last.as_bytes())]);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(2)).spooling(true);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut rows = c.query("SELECT n, s", &()).unwrap();
    let mut got = Vec::new();
    while let Some(r) = rows.next().unwrap() {
        got.push((r.get::<i32, _>(0).unwrap(), r.get::<&str, _>(1).unwrap().to_owned()));
    }
    let want: Vec<(i32, String)> =
        [(1, "a"), (2, "b"), (3, "c"), (4, "d\"q"), (5, "e")].iter().map(|&(n, s)| (n, s.into())).collect();
    assert_eq!(got, want);
    let posted = &coordinator.lock().unwrap()[1];
    assert!(posted.contains("X-Trino-Query-Data-Encoding: json+zstd,json+lz4,json\r\n"), "{posted}");
    let seen = seen.lock().unwrap();
    assert!(seen[0].starts_with("GET /v1/spooled/download/1 HTTP/1.1\r\n"), "{}", seen[0]);
    assert!(seen[0].contains("x-trino-key: k1\r\nx-two: a\r\nx-two: b\r\n"), "{}", seen[0]);
    assert!(seen[1].starts_with("GET /real/1 "), "{}", seen[1]);
    assert!(seen[1].contains("x-trino-key: k1\r\n"), "{}", seen[1]);
    assert!(seen[2].starts_with("GET /v1/spooled/ack/1 "), "{}", seen[2]);
    assert!(seen[3].starts_with("GET /v1/spooled/download/2 "), "{}", seen[3]);
    assert!(!seen[3].contains("x-trino-key"), "{}", seen[3]);
    assert!(seen[4].starts_with("GET /v1/spooled/ack/2 "), "{}", seen[4]);
    c.ping().unwrap_err(); // The fake coordinator has no more answers.
}

#[test]
fn compressed_segments_are_read() {
    let cols = r#""columns":[{"name":"n","type":"integer"},{"name":"s","type":"varchar"}]"#;
    let mut lz4 = Vec::new();
    let plain = br#"[[1,"a"],[2,"a"],[3,"a"],[1,"a"],[2,"a"],[3,"a"],[1,"a"],[2,"a"],[3,"a"]]"#;
    dbio_core::lz4::encode(&mut lz4, plain, &mut vec![0; dbio_core::lz4::TABLE]);
    let cases = [
        ("json+lz4", b64(&lz4), plain.len()),
        // A zstd frame of [[1,"a"],[2,"b"]].
        ("json+zstd", "KLUv/SQRiQAAW1sxLCJhIl0sWzIsImIiXV1CtBfz".to_string(), 17),
    ];
    for (enc, data, n) in cases {
        let body = format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"{enc}","segments":[{{"type":"inline","data":"{data}","metadata":{{"segmentSize":{},"uncompressedSize":{n}}}}},{{"type":"inline","data":"{}"}}]}}}}"#,
            data.len(),
            b64(br#"[[10,"x"]]"#)
        );
        let port = serve(vec![ok(INFO), ok(body.as_bytes())]);
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).spooling(true);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let mut rows = c.query("SELECT n", &()).unwrap();
        let mut sum = 0;
        while let Some(r) = rows.next().unwrap() {
            sum += r.get::<i32, _>(0).unwrap();
        }
        assert_eq!(sum, if enc == "json+lz4" { 28 } else { 13 }, "{enc}");
    }
    // An encoding not asked for is refused.
    let cols = r#""columns":[{"name":"n","type":"integer"}]"#;
    let body = format!(
        r#"{{"id":"q",{cols},"data":{{"encoding":"json+zstd","segments":[{{"type":"inline","data":"{}"}}]}}}}"#,
        b64(b"[[1]]")
    );
    let port = serve(vec![ok(INFO), ok(body.as_bytes())]);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).spooling_encoding("json").unwrap();
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(c.query("SELECT n", &()).and_then(|mut r| r.next().map(|_| ())).is_err());
}

#[test]
fn broken_segments_are_refused() {
    let cols = r#""columns":[{"name":"n","type":"integer"}]"#;
    let bodies = [
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json+snappy","segments":[{{"type":"inline","data":"W1sxXV0="}}]}}}}"#
        ),
        // Compressed segments that are broken, or claim too much.
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json+zstd","segments":[{{"type":"inline","data":"W1sxXV0=","metadata":{{"uncompressedSize":5}}}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json+lz4","segments":[{{"type":"inline","data":"W1sxXV0=","metadata":{{"uncompressedSize":5}}}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json+lz4","segments":[{{"type":"inline","data":"{}","metadata":{{"uncompressedSize":4000000000}}}}]}}}}"#,
            b64(&[0x50, b'[', b'[', b'1', b']', b']'])
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json+zstd","segments":[{{"type":"inline","data":"KLUv/SQRiQAAW1sxLCJhIl0sWzIsImIiXV1CtBfz","metadata":{{"uncompressedSize":16}}}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"inline","data":"W1sxXV0=","metadata":{{"uncompressedSize":5}}}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json+zstd","segments":[{{"type":"inline","data":"W1sxXV0=","metadata":{{"uncompressedSize":-1}}}}]}}}}"#
        ),
        format!(r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"inline","data":"!!"}}]}}}}"#),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"inline","data":"{}"}}]}}}}"#,
            b64(b"{}")
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"inline","data":"{}"}}]}}}}"#,
            b64(b"[[1]")
        ),
        format!(r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"odd"}}]}}}}"#),
        format!(r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled"}}]}}}}"#),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"ftp://x/y"}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"http://u@h/y"}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"http://127.0.0.1:1/y"}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"http://h/y","headers":{{"a":["x\r\nB: y"]}}}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"http://h/y","headers":{{"a b":["x"]}}}}]}}}}"#
        ),
        format!(
            r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"inline","data":"W1sxXV0="}} {{}}]}}}}"#
        ),
        r#"{"id":"q","data":{"encoding":"json","segments":[{"type":"inline","data":"W1sxXV0="}]}}"#.to_string(),
        format!(r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":"x"}}}}"#),
    ];
    for b in bodies {
        let port = serve(vec![ok(INFO), ok(b.as_bytes())]);
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).spooling(true);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let r = c.query("SELECT 1", &()).and_then(|mut rows| {
            let mut n = 0;
            while rows.next()?.is_some() {
                n += 1;
            }
            Ok(n)
        });
        assert!(r.is_err(), "{b}: {r:?}");
    }
    // Storage that fails or says no.
    let (storage, _) = serve_recording(vec![b"HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied".to_vec()]);
    let body = format!(
        r#"{{"id":"q",{cols},"data":{{"encoding":"json","segments":[{{"type":"spooled","uri":"http://127.0.0.1:{storage}/s"}}]}}}}"#
    );
    let port = serve(vec![ok(INFO), ok(body.as_bytes())]);
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).poll_timeout(Duration::from_secs(1)).spooling(true);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut rows = c.query("SELECT 1", &()).unwrap();
    let e = rows.next().unwrap_err().to_string();
    assert!(e.contains("403") && e.contains("denied"), "{e}");
}
