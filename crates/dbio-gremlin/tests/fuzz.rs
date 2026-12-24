//! A scripted server, to drive the replies a real one rarely sends, and
//! broken input: the driver must return errors, never panic or hang.

use dbio_gremlin::{Config, Conn, Error, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

/// A frame from the server: unmasked.
fn frame(op: u8, fin: bool, payload: &[u8]) -> Vec<u8> {
    let mut f = vec![if fin { 0x80 | op } else { op }];
    match payload.len() {
        n @ 0..=125 => f.push(n as u8),
        n @ 126..=0xFFFF => {
            f.push(126);
            f.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            f.push(127);
            f.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    f.extend_from_slice(payload);
    f
}

fn reply(id: &str, code: u32, data: &str) -> Vec<u8> {
    frame(2, true, reply_json(id, code, data).as_bytes())
}

fn reply_json(id: &str, code: u32, data: &str) -> String {
    format!(
        r#"{{"requestId":"{id}","status":{{"message":"","code":{code},"attributes":{{"@type":"g:Map","@value":[]}}}},"result":{{"data":{data},"meta":{{"@type":"g:Map","@value":[]}}}}}}"#
    )
}

/// Reads one client frame and returns its opcode and unmasked payload.
fn read_frame(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut h = [0u8; 2];
    s.read_exact(&mut h).ok()?;
    let mut n = (h[1] & 0x7F) as u64;
    if n == 126 {
        let mut b = [0u8; 2];
        s.read_exact(&mut b).ok()?;
        n = u16::from_be_bytes(b) as u64;
    } else if n == 127 {
        let mut b = [0u8; 8];
        s.read_exact(&mut b).ok()?;
        n = u64::from_be_bytes(b);
    }
    assert!(h[1] & 0x80 != 0, "a client frame must be masked");
    let mut mask = [0u8; 4];
    s.read_exact(&mut mask).ok()?;
    let mut p = vec![0u8; n as usize];
    s.read_exact(&mut p).ok()?;
    for (i, b) in p.iter_mut().enumerate() {
        *b ^= mask[i & 3];
    }
    Some((h[0] & 0x0F, p))
}

/// The request's id and op.
fn request(p: &[u8]) -> (String, String) {
    let n = p[0] as usize;
    if &p[1..1 + n] == b"application/vnd.graphbinary-v1.0" {
        let b = &p[1 + n..];
        assert_eq!(b[0], 0x81);
        let id = uuid_text(&b[1..17]);
        let len = i32::from_be_bytes(b[17..21].try_into().unwrap()) as usize;
        let op = String::from_utf8(b[21..21 + len].to_vec()).unwrap();
        return (id, op);
    }
    assert_eq!(&p[1..1 + n], b"application/vnd.gremlin-v3.0+json");
    let json = std::str::from_utf8(&p[1 + n..]).unwrap();
    let id = json.split(r#""@value":""#).nth(1).unwrap()[..36].to_string();
    let op = json.split(r#""op":""#).nth(1).unwrap().split('"').next().unwrap().to_string();
    (id, op)
}

fn uuid_text(b: &[u8]) -> String {
    let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
}

fn handshake(s: &mut TcpStream) -> Option<()> {
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        s.read_exact(&mut b).ok()?;
        head.push(b[0]);
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("GET /gremlin HTTP/1.1\r\n"), "{head}");
    let key = head.lines().find_map(|l| l.strip_prefix("Sec-WebSocket-Key: ")).unwrap();
    use sha1::Digest;
    let mut h = sha1::Sha1::new();
    h.update(key.as_bytes());
    h.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    let mut accept = String::new();
    dbio_core::base64::encode(&h.finalize(), &mut accept);
    let r = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    s.write_all(r.as_bytes()).ok()
}

/// A server for one connection: `answer` gets each request's id and op and
/// returns the bytes to send back.
fn serve(answer: impl FnMut(&str, &str, &[u8]) -> Vec<u8> + Send + 'static) -> Config {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let mut answer = answer;
    std::thread::spawn(move || {
        // One connection at a time, for as long as the test makes them.
        while let Ok((mut s, _)) = l.accept() {
            if handshake(&mut s).is_none() {
                continue;
            }
            while let Some((op, p)) = read_frame(&mut s) {
                match op {
                    0x9 => {
                        let _ = s.write_all(&frame(0xA, true, &p));
                    }
                    0x8 => break,
                    0xA => {}
                    _ => {
                        let (id, kind) = request(&p);
                        if s.write_all(&answer(&id, &kind, &p)).is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });
    let mut c = Config::new();
    c.host("127.0.0.1", port).connect_timeout(Some(Duration::from_secs(5))).io_timeout(Some(Duration::from_secs(5)));
    c
}

#[test]
fn traversers_stand_for_their_bulk() {
    let cfg = serve(|id, _, _| {
        reply(
            id,
            200,
            r#"{"@type":"g:List","@value":[{"@type":"g:Traverser","@value":{"bulk":{"@type":"g:Int64","@value":3},"value":"a"}},{"@type":"g:Traverser","@value":{"bulk":{"@type":"g:Int64","@value":0},"value":"z"}},"b"]}"#,
        )
    });
    let mut c = Conn::connect_config(&cfg).unwrap();
    let all: Vec<String> = c.query_all("x", &()).unwrap();
    assert_eq!(all, ["a", "a", "a", "b"]);
}

#[test]
fn a_huge_bulk_is_refused() {
    let cfg = serve(|id, _, _| {
        reply(
            id,
            200,
            r#"{"@type":"g:List","@value":[{"@type":"g:Traverser","@value":{"bulk":{"@type":"g:Int64","@value":9223372036854775807},"value":1}}]}"#,
        )
    });
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut r = c.submit("x", &()).unwrap();
    let e = r.next().unwrap_err();
    assert!(matches!(e, Error::Protocol(_)), "{e:?}");
    assert!(c.is_closed());
}

#[test]
fn a_login_is_answered_with_sasl_plain() {
    let cfg = serve(|id, op, p| match op {
        "eval" => {
            let mut out = reply(id, 407, "null");
            out.extend(frame(0x9, true, b"hi"));
            out
        }
        "authentication" => {
            let json = std::str::from_utf8(p).unwrap();
            // base64("\0ada\0s3cret")
            if json.contains(r#""sasl":"AGFkYQBzM2NyZXQ=""#) && json.contains(r#""saslMechanism":"PLAIN""#) {
                reply(id, 200, r#"{"@type":"g:List","@value":["ok"]}"#)
            } else {
                reply(id, 401, "null")
            }
        }
        _ => panic!("{op}"),
    });
    let mut cfg2 = cfg.clone();
    cfg2.user("ada", "s3cret");
    let mut c = Conn::connect_config(&cfg2).unwrap();
    assert_eq!(c.query_one::<String, _>("x", &()).unwrap(), "ok");

    // Without a login to give, the connection cannot go on.
    let cfg = serve(|id, _, _| reply(id, 407, "null"));
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.execute("x", &()).unwrap_err().code(), Some(401));
    assert!(c.is_closed());
}

#[test]
fn fragments_batches_and_control_frames() {
    let cfg = serve(|id, _, _| {
        let first = reply_json(id, 206, r#"{"@type":"g:List","@value":[1,2]}"#);
        let (a, b) = first.split_at(first.len() / 2);
        let mut out = frame(2, false, a.as_bytes());
        out.extend(frame(0x9, true, b"ping"));
        out.extend(frame(0xA, true, b"stray pong"));
        out.extend(frame(0, true, b.as_bytes()));
        out.extend(reply(id, 206, "null"));
        out.extend(reply(id, 204, "null"));
        out
    });
    let mut c = Conn::connect_config(&cfg).unwrap();
    let all: Vec<i64> = c.query_all("x", &()).unwrap();
    assert_eq!(all, [1, 2]);
    c.ping().unwrap();
}

#[test]
fn broken_replies_close_the_connection() {
    type Case = Box<dyn Fn(&str) -> Vec<u8> + Send>;
    let cases: Vec<Case> = vec![
        Box::new(|_| reply("00000000-0000-0000-0000-000000000000", 200, "[]")),
        Box::new(|_| frame(8, true, &1011u16.to_be_bytes())),
        Box::new(|_| frame(1, true, b"{not json")),
        Box::new(|_| frame(1, true, &[0xff, 0xfe])),
        Box::new(|id| reply(id, 70000, "[]")),
        Box::new(|_| vec![0x82, 0x7F, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
        Box::new(|_| vec![0xC2, 0x00]),
        Box::new(|_| frame(0, true, b"x")),
        Box::new(|_| frame(0x9, false, b"x")),
        Box::new(|_| frame(0x3, true, b"x")),
        Box::new(|_| vec![0x82, 0x80, 0, 0, 0, 0]),
        Box::new(|id| reply(id, 200, &"[".repeat(1000))),
    ];
    for (i, case) in cases.into_iter().enumerate() {
        let cfg = serve(move |id, _, _| case(id));
        let mut c = Conn::connect_config(&cfg).unwrap();
        let e = c.execute("x", &()).unwrap_err();
        assert!(e.is_fatal(), "case {i}: {e:?}");
        assert!(c.is_closed(), "case {i}");
    }
}

#[test]
fn bad_upgrades() {
    for answer in [
        "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: wrong\r\n\r\n",
        "SSH-2.0-OpenSSH\r\n\r\n",
    ] {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut s, _) = l.accept().unwrap();
            let mut b = [0u8; 4096];
            let _ = s.read(&mut b);
            let _ = s.write_all(answer.as_bytes());
            std::thread::sleep(Duration::from_millis(200));
        });
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port);
        let e = Conn::connect_config(&cfg).unwrap_err();
        assert!(matches!(e, Error::Upgrade(401) | Error::Protocol(_)), "{e:?}");
    }
}

#[test]
fn a_silent_server_hits_the_connect_timeout() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        std::thread::sleep(Duration::from_secs(3));
        drop(s);
    });
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).connect_timeout(Some(Duration::from_millis(300)));
    let start = std::time::Instant::now();
    assert!(matches!(Conn::connect_config(&cfg), Err(Error::Io(_))));
    assert!(start.elapsed() < Duration::from_secs(2));
}

/// Walks a value whole, as a caller might.
fn walk(v: Value<'_>, depth: u32) {
    if depth > 200 {
        return;
    }
    let _ = format!("{v:?}");
    let _ = v.get::<i64>();
    let _ = v.get::<f64>();
    let _ = v.get::<String>();
    let _ = v.get::<std::time::SystemTime>();
    let _ = v.get::<dbio_gremlin::Bytes>();
    let _ = v.get::<Vec<String>>();
    match v {
        Value::List(l) | Value::Set(l) => l.iter().flatten().for_each(|v| walk(v, depth + 1)),
        Value::Map(m) => m.iter().flatten().for_each(|(k, v)| {
            walk(k, depth + 1);
            walk(v, depth + 1)
        }),
        Value::Vertex(x) => {
            let _ = x.id();
            x.properties().flatten().for_each(|p| {
                let _ = p.value().map(|v| walk(v, depth + 1));
                p.properties().flatten().for_each(|(_, v)| walk(v, depth + 1));
            });
        }
        Value::Edge(e) => {
            let _ = (e.out_v(), e.in_v(), e.value::<f64>("weight"));
            e.properties().flatten().for_each(|(_, v)| walk(v, depth + 1));
        }
        Value::Path(p) => {
            if let Ok(l) = p.objects() {
                l.iter().flatten().for_each(|v| walk(v, depth + 1));
            }
            let _ = p.labels();
        }
        Value::Typed(t) => {
            let _ = t.value().map(|v| walk(v, depth + 1));
        }
        Value::Object(o) => o.iter().flatten().for_each(|(_, v)| walk(v, depth + 1)),
        _ => {}
    }
}

const SAMPLE: &str = r#"{"@type":"g:List","@value":[{"@type":"g:Vertex","@value":{"id":{"@type":"g:Int64","@value":1},"label":"person","properties":{"name":[{"@type":"g:VertexProperty","@value":{"id":{"@type":"g:Int64","@value":0},"value":"mar\u006bo\n","label":"name","properties":{"since":{"@type":"g:Property","@value":{"key":"since","value":{"@type":"g:Date","@value":1500}}}}}}]}}},{"@type":"g:Edge","@value":{"id":{"@type":"g:Int64","@value":7},"label":"knows","inVLabel":"person","outVLabel":"person","inV":{"@type":"g:Int64","@value":2},"outV":{"@type":"g:Int64","@value":1},"properties":{"weight":{"@type":"g:Property","@value":{"key":"weight","value":{"@type":"gx:BigDecimal","@value":0.5}}}}}},{"@type":"g:Path","@value":{"labels":{"@type":"g:List","@value":[{"@type":"g:Set","@value":["a"]}]},"objects":{"@type":"g:List","@value":["x",{"@type":"g:UUID","@value":"41d2e28a-20a4-4ab0-b379-d810dede3786"}]}}},{"@type":"g:Map","@value":[{"@type":"g:T","@value":"id"},{"@type":"g:Int32","@value":5},"k",{"@type":"gx:ByteBuffer","@value":"AAH/"}]},{"@type":"g:BulkSet","@value":["x",{"@type":"g:Int64","@value":2}]},{"@type":"g:Double","@value":"NaN"},{"@type":"gx:BigInteger","@value":123456789012345678901234567890},{"@type":"x:Odd","@value":{"a":[true,null,-1.5e3]}},"\ud83e\udd80"]}"#;

#[test]
fn broken_values_never_panic() {
    // The sample reads whole.
    let cfg = serve(|id, _, _| reply(id, 200, SAMPLE));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let n = c
        .for_each("x", &(), |v| {
            walk(v, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(n, 9);

    // Then each byte of it, changed, and cut short.
    let mut rng = 0x2545_F491_4F6C_DD1Du64;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let sample = SAMPLE.as_bytes().to_vec();
    let cases: Vec<Vec<u8>> = (0..1500)
        .map(|i| {
            let mut s = sample.clone();
            match i % 3 {
                0 => {
                    let k = next() as usize % s.len();
                    const B: &[u8] = b"{}[]\",:0123456789-.eE\\u@ \x00\xff";
                    s[k] = B[next() as usize % B.len()];
                }
                1 => s.truncate(next() as usize % s.len()),
                _ => {
                    let k = next() as usize % s.len();
                    s.remove(k);
                }
            }
            s
        })
        .collect();
    let cases = std::sync::Arc::new(std::sync::Mutex::new(cases.into_iter()));
    let feed = cases.clone();
    let cfg = serve(move |id, _, _| {
        let data = feed.lock().unwrap().next().unwrap_or_else(|| b"[]".to_vec());
        let mut msg = format!(
            r#"{{"requestId":"{id}","status":{{"message":"","code":200,"attributes":{{}}}},"result":{{"data":"#
        )
        .into_bytes();
        msg.extend(data);
        msg.extend(b"}}");
        frame(2, true, &msg)
    });
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut fatal = 0;
    for _ in 0..1500 {
        match c.for_each("x", &(), |v| {
            walk(v, 0);
            Ok(())
        }) {
            Err(e) if e.is_fatal() => {
                // A reply that is not JSON closes the connection.
                assert!(c.is_closed());
                fatal += 1;
                c = Conn::connect_config(&cfg).unwrap();
            }
            _ => {}
        }
    }
    assert!(fatal > 100, "{fatal}");
}

/// What a bytecode request, a session's requests and its close look like
/// on the wire, and a close the server refuses.
#[test]
fn bytecode_and_session_requests() {
    use std::sync::{Arc, Mutex};
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let s = seen.clone();
    let cfg = serve(move |id, op, p| {
        let json = String::from_utf8_lossy(&p[34..]).into_owned();
        let mut s = s.lock().unwrap();
        s.push(json);
        let closes = s.iter().filter(|r| r.contains(r#""op":"close""#)).count();
        match op {
            // The second close is refused.
            "close" if closes > 1 => reply(id, 500, "null"),
            "close" => reply(id, 204, "null"),
            _ => reply(id, 200, r#"{"@type":"g:List","@value":[{"@type":"g:Int64","@value":1}]}"#),
        }
    });
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut t = dbio_gremlin::Bytecode::new();
    t.step("V", &[]).step("has", &[&"k", &dbio_gremlin::P::within(&[1, 2])]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 1);
    c.begin_session(false).unwrap();
    assert_eq!(c.query_one::<i64, _>("1", &()).unwrap(), 1);
    c.commit().unwrap();
    c.end_session().unwrap();
    {
        let seen = seen.lock().unwrap();
        assert!(seen[0].contains(r#""op":"bytecode","processor":"traversal","args":{"gremlin":{"@type":"g:Bytecode","@value":{"step":[["V"],["has","k",{"@type":"g:P","@value":{"predicate":"within","value":{"@type":"g:List","@value":[{"@type":"g:Int32","@value":1},{"@type":"g:Int32","@value":2}]}}}]]}},"aliases":{"g":"g"}}"#), "{}", seen[0]);
        let session = seen[1].split(r#""session":""#).nth(1).unwrap()[..36].to_string();
        assert!(
            seen[1].contains(r#""processor":"session""#) && seen[1].contains(r#""manageTransaction":false"#),
            "{}",
            seen[1]
        );
        assert!(seen[2].contains(r#""op":"bytecode","processor":"session""#) && seen[2].contains(r#"["tx","commit"]"#));
        assert!(seen[2].contains(&session));
        assert!(seen[3].contains(r#""op":"close","processor":"session","args":{"session":""#), "{}", seen[3]);
        assert!(seen[3].contains(&session) && seen[3].ends_with(r#""}}"#), "{}", seen[3]);
    }
    // A close the server refuses closes the connection, which ends the
    // session there too.
    c.begin_session(true).unwrap();
    c.execute("1", &()).unwrap();
    assert!(matches!(c.end_session(), Err(Error::Server(_))));
    assert!(!c.in_session());
    assert!(c.is_closed());
}

/// Bytecode that cannot be written is refused before anything is sent.
#[test]
fn bad_bytecode_is_refused() {
    struct Unwritable;
    impl dbio_gremlin::ToValue for Unwritable {
        fn to_value(&self, _: &mut Vec<u8>) -> dbio_gremlin::Result<()> {
            Err(Error::Usage("not this one"))
        }
    }
    let cfg = serve(|id, _, _| reply(id, 200, "null"));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut t = dbio_gremlin::Bytecode::new();
    t.step("V", &[]).step("is", &[&Unwritable]);
    assert!(matches!(c.traverse_execute(&t), Err(Error::Usage("not this one"))));
    assert!(!c.is_closed());
    assert_eq!(c.traverse_execute(t.clear().step("V", &[])).unwrap(), 0);
}

// ---- GraphBinary ----

/// GraphBinary values, written by hand.
mod gb {
    pub fn s(out: &mut Vec<u8>, v: &str) {
        out.extend_from_slice(&(v.len() as i32).to_be_bytes());
        out.extend_from_slice(v.as_bytes());
    }
    pub fn fs(out: &mut Vec<u8>, v: &str) {
        out.extend_from_slice(&[0x03, 0]);
        s(out, v);
    }
    pub fn long(out: &mut Vec<u8>, n: i64) {
        out.extend_from_slice(&[0x02, 0]);
        out.extend_from_slice(&n.to_be_bytes());
    }
    pub fn int(out: &mut Vec<u8>, n: i32) {
        out.extend_from_slice(&[0x01, 0]);
        out.extend_from_slice(&n.to_be_bytes());
    }
    pub fn null(out: &mut Vec<u8>) {
        out.extend_from_slice(&[0xFE, 1]);
    }
    pub fn head(out: &mut Vec<u8>, code: u8, n: usize) {
        out.extend_from_slice(&[code, 0]);
        out.extend_from_slice(&(n as i32).to_be_bytes());
    }

    /// A list of one of each kind of value.
    pub fn sample() -> Vec<u8> {
        let mut o = Vec::new();
        head(&mut o, 0x09, 15);
        // A vertex with a property with a meta-property.
        o.extend_from_slice(&[0x11, 0]);
        long(&mut o, 1);
        s(&mut o, "person");
        head(&mut o, 0x09, 1);
        o.extend_from_slice(&[0x12, 0]);
        long(&mut o, 0);
        s(&mut o, "name");
        fs(&mut o, "marko\n");
        null(&mut o);
        head(&mut o, 0x09, 1);
        o.extend_from_slice(&[0x0F, 0]);
        s(&mut o, "since");
        o.extend_from_slice(&[0x04, 0]);
        o.extend_from_slice(&1500i64.to_be_bytes());
        null(&mut o);
        // An edge with a property.
        o.extend_from_slice(&[0x0D, 0]);
        long(&mut o, 7);
        s(&mut o, "knows");
        long(&mut o, 2);
        s(&mut o, "person");
        long(&mut o, 1);
        s(&mut o, "person");
        null(&mut o);
        head(&mut o, 0x09, 1);
        o.extend_from_slice(&[0x0F, 0]);
        s(&mut o, "weight");
        // A big decimal: 0.5.
        o.extend_from_slice(&[0x22, 0]);
        o.extend_from_slice(&1i32.to_be_bytes());
        o.extend_from_slice(&1i32.to_be_bytes());
        o.push(5);
        null(&mut o);
        // A path.
        o.extend_from_slice(&[0x0E, 0]);
        head(&mut o, 0x09, 1);
        head(&mut o, 0x0B, 1);
        fs(&mut o, "a");
        head(&mut o, 0x09, 2);
        fs(&mut o, "x");
        o.extend_from_slice(&[0x0C, 0]);
        o.extend_from_slice(&[
            0x41, 0xd2, 0xe2, 0x8a, 0x20, 0xa4, 0x4a, 0xb0, 0xb3, 0x79, 0xd8, 0x10, 0xde, 0xde, 0x37, 0x86,
        ]);
        // A map with a T key and a byte buffer.
        head(&mut o, 0x0A, 2);
        o.extend_from_slice(&[0x20, 0]);
        fs(&mut o, "id");
        int(&mut o, 5);
        fs(&mut o, "k");
        head(&mut o, 0x25, 3);
        o.extend_from_slice(&[0, 1, 0xFF]);
        // A bulk set.
        head(&mut o, 0x2A, 1);
        fs(&mut o, "x");
        o.extend_from_slice(&2i64.to_be_bytes());
        // NaN.
        o.extend_from_slice(&[0x07, 0]);
        o.extend_from_slice(&f64::NAN.to_be_bytes());
        // A big integer: 123456789012345678901234567890.
        let n = 123456789012345678901234567890i128.to_be_bytes();
        let n = &n[n.iter().position(|&b| b != 0).unwrap() - 1..];
        head(&mut o, 0x23, n.len());
        o.extend_from_slice(n);
        // A char, a short, a byte, a boolean, a float.
        o.extend_from_slice(&[0x80, 0, 0xF0, 0x9F, 0xA6, 0x80]);
        o.extend_from_slice(&[0x26, 0, 0xFF, 0x00]);
        o.extend_from_slice(&[0x24, 0, 0x80]);
        o.extend_from_slice(&[0x27, 0, 1]);
        o.extend_from_slice(&[0x08, 0]);
        o.extend_from_slice(&1.5f32.to_be_bytes());
        // An order, and a duration.
        o.extend_from_slice(&[0x1A, 0]);
        fs(&mut o, "desc");
        o.extend_from_slice(&[0x81, 0]);
        o.extend_from_slice(&[0; 12]);
        // A traverser.
        o.extend_from_slice(&[0x21, 0]);
        o.extend_from_slice(&1i64.to_be_bytes());
        fs(&mut o, "t");
        o
    }

    /// A reply to request `id`, with `data`.
    pub fn reply(id: &str, code: i32, data: &[u8]) -> Vec<u8> {
        let hex: Vec<u8> = id
            .bytes()
            .filter(|&c| c != b'-')
            .collect::<Vec<_>>()
            .chunks(2)
            .map(|c| u8::from_str_radix(std::str::from_utf8(c).unwrap(), 16).unwrap())
            .collect();
        let mut o = vec![0x81, 0];
        o.extend_from_slice(&hex);
        o.extend_from_slice(&code.to_be_bytes());
        o.push(1);
        o.extend_from_slice(&0i32.to_be_bytes());
        o.extend_from_slice(&0i32.to_be_bytes());
        o.extend_from_slice(data);
        o
    }
}

fn binary(cfg: &mut Config) -> &mut Config {
    cfg.serializer(dbio_gremlin::Serializer::GraphBinary)
}

#[test]
fn graphbinary_values_read() {
    let mut cfg = serve(|id, _, _| frame(2, true, &gb::reply(id, 200, &gb::sample())));
    let mut c = Conn::connect_config(binary(&mut cfg)).unwrap();
    let mut r = c.submit("x", &()).unwrap();
    let v: dbio_gremlin::Vertex = r.next_as().unwrap().unwrap();
    assert_eq!((v.label(), v.id().unwrap().get::<i64>().unwrap()), ("person", 1));
    assert_eq!(v.id_json().as_str(), r#"{"@type":"g:Int64","@value":1}"#);
    let p = v.property("name").unwrap().unwrap();
    assert_eq!(p.value().unwrap().get::<&str>().unwrap(), "marko\n");
    assert_eq!(p.meta::<std::time::SystemTime>("since").unwrap(), std::time::UNIX_EPOCH + Duration::from_millis(1500));
    let e: dbio_gremlin::Edge = r.next_as().unwrap().unwrap();
    assert_eq!(
        (e.label(), e.in_v().unwrap().get::<i64>().unwrap(), e.out_v().unwrap().get::<i64>().unwrap()),
        ("knows", 2, 1)
    );
    assert_eq!(e.value::<f64>("weight").unwrap(), 0.5);
    assert_eq!(e.properties().next().unwrap().unwrap().1.get::<&str>().unwrap(), "0.5");
    let p: dbio_gremlin::Path = r.next_as().unwrap().unwrap();
    let objects: Vec<String> = p.objects().unwrap().iter_as().collect::<Result<_, _>>().unwrap();
    assert_eq!(objects, ["x", "41d2e28a-20a4-4ab0-b379-d810dede3786"]);
    assert_eq!(p.labels().unwrap().len(), 1);
    let m: dbio_gremlin::Map = r.next_as().unwrap().unwrap();
    assert_eq!(m.get::<i32>("id").unwrap(), 5);
    assert_eq!(m.get::<dbio_gremlin::Bytes>("k").unwrap().0, [0, 1, 0xFF]);
    assert_eq!(r.next_as::<Vec<String>>().unwrap().unwrap(), ["x", "x"]);
    assert!(r.next_as::<f64>().unwrap().unwrap().is_nan());
    assert_eq!(r.next_as::<u128>().unwrap().unwrap(), 123456789012345678901234567890);
    assert_eq!(r.next_as::<&str>().unwrap().unwrap(), "🦀");
    assert_eq!(r.next_as::<i16>().unwrap().unwrap(), -256);
    assert_eq!(r.next_as::<i8>().unwrap().unwrap(), -128);
    assert!(r.next_as::<bool>().unwrap().unwrap());
    assert_eq!(r.next_as::<f32>().unwrap().unwrap(), 1.5);
    match r.next().unwrap().unwrap() {
        Value::Typed(t) => assert_eq!((t.type_name(), t.value().unwrap().get::<&str>().unwrap()), ("g:Order", "desc")),
        v => panic!("{v:?}"),
    }
    match r.next().unwrap().unwrap() {
        Value::Typed(t) => assert_eq!(t.type_name(), "gx:Duration"),
        v => panic!("{v:?}"),
    }
    assert_eq!(r.next_as::<&str>().unwrap().unwrap(), "t");
    assert!(r.next().unwrap().is_none());
    c.ping().unwrap();
}

#[test]
fn graphbinary_errors_and_bulk() {
    let mut cfg = serve(|id, _, _| {
        // A server error, with its exceptions.
        let mut attrs = Vec::new();
        attrs.extend_from_slice(&1i32.to_be_bytes());
        gb::fs(&mut attrs, "exceptions");
        gb::head(&mut attrs, 0x09, 1);
        gb::fs(&mut attrs, "java.lang.Oops");
        let hex = id.replace('-', "");
        let mut o = vec![0x81, 0];
        for k in 0..16 {
            o.push(u8::from_str_radix(&hex[2 * k..2 * k + 2], 16).unwrap());
        }
        o.extend_from_slice(&597i32.to_be_bytes());
        o.push(0);
        gb::s(&mut o, " no such thing ");
        o.extend_from_slice(&attrs);
        o.extend_from_slice(&0i32.to_be_bytes());
        gb::null(&mut o);
        frame(2, true, &o)
    });
    let mut c = Conn::connect_config(binary(&mut cfg)).unwrap();
    match c.execute("x", &()) {
        Err(Error::Server(e)) => {
            assert_eq!((e.code, e.message.as_str()), (597, "no such thing"));
            assert_eq!(e.exceptions, ["java.lang.Oops"]);
        }
        r => panic!("{r:?}"),
    }
    assert!(!c.is_closed());

    // Traversers stand for their bulk, in a reply that comes in two parts.
    let mut cfg = serve(move |id, _, _| {
        let mut data = Vec::new();
        gb::head(&mut data, 0x09, 1);
        data.extend_from_slice(&[0x21, 0]);
        data.extend_from_slice(&3i64.to_be_bytes());
        gb::long(&mut data, 9);
        let mut out = frame(2, true, &gb::reply(id, 206, &data));
        out.extend(frame(2, true, &gb::reply(id, 200, &data)));
        out
    });
    let mut c = Conn::connect_config(binary(&mut cfg)).unwrap();
    assert_eq!(c.query_all::<i64, _>("x", &()).unwrap(), [9; 6]);
    // A reply to another request breaks the connection.
    let mut cfg = serve(|_, _, _| frame(2, true, &gb::reply("00000000-0000-0000-0000-000000000000", 200, &[0xFE, 1])));
    let mut c = Conn::connect_config(binary(&mut cfg)).unwrap();
    assert!(c.execute("x", &()).unwrap_err().is_fatal());
}

#[test]
fn graphbinary_requests() {
    use std::sync::{Arc, Mutex};
    let seen = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let s = seen.clone();
    let mut cfg = serve(move |id, _, p| {
        s.lock().unwrap().push(p.to_vec());
        frame(2, true, &gb::reply(id, 204, &[0xFE, 1]))
    });
    let mut c = Conn::connect_config(binary(&mut cfg)).unwrap();
    c.execute("g.V(x)", &(("x", 5i32), ("y", "z"))).unwrap();
    let mut t = dbio_gremlin::Bytecode::new();
    t.step("V", &[]).step("has", &[&"age", &dbio_gremlin::P::between(&1i64, &2.5f64)]);
    c.traverse_execute(&t).unwrap();
    let seen = seen.lock().unwrap();
    // The format's name, the version, the id, the op and the processor,
    // then the arguments.
    let p = &seen[0];
    assert_eq!(&p[..34], b"\x20application/vnd.graphbinary-v1.0\x81");
    let mut want = Vec::new();
    gb::s(&mut want, "eval");
    gb::s(&mut want, "");
    want.extend_from_slice(&3i32.to_be_bytes());
    gb::fs(&mut want, "gremlin");
    gb::fs(&mut want, "g.V(x)");
    gb::fs(&mut want, "language");
    gb::fs(&mut want, "gremlin-groovy");
    gb::fs(&mut want, "bindings");
    gb::head(&mut want, 0x0A, 2);
    gb::fs(&mut want, "x");
    gb::int(&mut want, 5);
    gb::fs(&mut want, "y");
    gb::fs(&mut want, "z");
    assert_eq!(&p[50..], &want[..]);
    let p = &seen[1];
    let mut want = Vec::new();
    gb::s(&mut want, "bytecode");
    gb::s(&mut want, "traversal");
    want.extend_from_slice(&2i32.to_be_bytes());
    gb::fs(&mut want, "gremlin");
    want.extend_from_slice(&[0x15, 0]);
    want.extend_from_slice(&2i32.to_be_bytes());
    gb::s(&mut want, "V");
    want.extend_from_slice(&0i32.to_be_bytes());
    gb::s(&mut want, "has");
    want.extend_from_slice(&2i32.to_be_bytes());
    gb::fs(&mut want, "age");
    want.extend_from_slice(&[0x1E, 0]);
    gb::s(&mut want, "between");
    want.extend_from_slice(&2i32.to_be_bytes());
    gb::long(&mut want, 1);
    want.extend_from_slice(&[0x07, 0]);
    want.extend_from_slice(&2.5f64.to_be_bytes());
    want.extend_from_slice(&0i32.to_be_bytes());
    gb::fs(&mut want, "aliases");
    gb::head(&mut want, 0x0A, 1);
    gb::fs(&mut want, "g");
    gb::fs(&mut want, "g");
    assert_eq!(&p[50..], &want[..]);
}

#[test]
fn broken_graphbinary_never_panics() {
    let sample = gb::sample();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let cases: Vec<Vec<u8>> = (0..3000)
        .map(|i| {
            let mut s = sample.clone();
            match i % 4 {
                0 => {
                    let k = next() as usize % s.len();
                    s[k] = next() as u8;
                }
                1 => s.truncate(next() as usize % s.len()),
                2 => {
                    let k = next() as usize % s.len();
                    s.remove(k);
                }
                _ => {
                    // A length or a count made huge, or negative.
                    let k = next() as usize % (s.len() - 4);
                    s[k..k + 4].copy_from_slice(&[0x7F, 0xFF, 0xFF, 0xF0 | (next() as u8 & 0x0F)]);
                }
            }
            s
        })
        .collect();
    let feed = std::sync::Arc::new(std::sync::Mutex::new(cases.into_iter()));
    let f = feed.clone();
    let mut cfg = serve(move |id, _, _| {
        let data = f.lock().unwrap().next().unwrap_or_else(|| vec![0xFE, 1]);
        frame(2, true, &gb::reply(id, 200, &data))
    });
    binary(&mut cfg);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut fatal = 0;
    for _ in 0..3000 {
        match c.for_each("x", &(), |v| {
            walk(v, 0);
            Ok(())
        }) {
            Err(e) if e.is_fatal() => {
                assert!(c.is_closed());
                fatal += 1;
                c = Conn::connect_config(&cfg).unwrap();
            }
            _ => {}
        }
    }
    assert!(fatal > 500, "{fatal}");
}
