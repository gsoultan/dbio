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
        (first.processed_rows, first.processed_bytes, first.physical_input_bytes, first.peak_memory_bytes, first.spilled_bytes),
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
