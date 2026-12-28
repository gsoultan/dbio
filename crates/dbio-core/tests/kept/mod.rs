//! A server, HTTP/1.1 or gRPC, that hangs up on its first connection, for
//! the tests of the drivers over HTTP: a request it may have carried out
//! must not reach it twice.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// How the first connection fails.
#[derive(Clone, Copy, PartialEq)]
pub enum Fail {
    /// At the first request that names this, once another was answered: it
    /// is read, and the connection closed with no answer.
    Unanswered(&'static str),
    /// The same, but the connection stays open and silent.
    Silent(&'static str),
    /// Closed once its first request is answered, as a server closes a
    /// connection idle for long.
    Idle,
}

/// The server, and each request it read: an HTTP request's line, a gRPC
/// call's path.
pub struct Server {
    pub port: u16,
    seen: Arc<Mutex<Vec<String>>>,
}

impl Server {
    /// How many requests it read that name `what`.
    pub fn count(&self, what: &str) -> usize {
        self.seen.lock().unwrap().iter().filter(|r| r.contains(what)).count()
    }

    fn start(fail: Fail, serve: impl Fn(TcpStream, &mut dyn FnMut(&str) -> Do) + Send + 'static) -> Server {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s2 = seen.clone();
        std::thread::spawn(move || {
            let mut quiet = Vec::new();
            for (n, c) in l.incoming().enumerate() {
                let Ok(c) = c else { return };
                quiet.push(c.try_clone().unwrap());
                let mut served = 0;
                serve(c, &mut |req| {
                    s2.lock().unwrap().push(req.to_string());
                    served += 1;
                    match fail {
                        Fail::Unanswered(w) if n == 0 && served > 1 && req.contains(w) => Do::Close,
                        Fail::Silent(w) if n == 0 && served > 1 && req.contains(w) => Do::Silence,
                        Fail::Idle if n == 0 => Do::AnswerLast,
                        _ => Do::Answer,
                    }
                });
                if !matches!(fail, Fail::Silent(_)) {
                    // The clone would hold the connection open.
                    quiet.clear();
                }
            }
        });
        Server { port, seen }
    }

    /// An HTTP server answering each request, by its line, with JSON.
    pub fn http(fail: Fail, answer: impl Fn(&str) -> String + Send + 'static) -> Server {
        Self::start(fail, move |mut c, ask| {
            let mut buf = Vec::new();
            loop {
                let Some(head) = read_until(&mut c, &mut buf, |b| b.windows(4).position(|w| w == b"\r\n\r\n")) else {
                    return;
                };
                let text = String::from_utf8_lossy(&buf[..head]).into_owned();
                let len = text
                    .lines()
                    .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:")?.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if read_until(&mut c, &mut buf, |b| (b.len() >= head + 4 + len).then_some(0)).is_none() {
                    return;
                }
                buf.drain(..head + 4 + len);
                let line = text.lines().next().unwrap_or_default();
                let what = ask(line);
                if matches!(what, Do::Answer | Do::AnswerLast) {
                    let body = answer(line);
                    let r = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Elastic-Product: Elasticsearch\r\n\
                         Content-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = c.write_all(r.as_bytes());
                }
                if !matches!(what, Do::Answer) {
                    return;
                }
            }
        })
    }

    /// A gRPC server answering each call with an empty message.
    pub fn grpc(fail: Fail) -> Server {
        Self::start(fail, |mut c, ask| {
            let mut buf = Vec::new();
            if read_until(&mut c, &mut buf, |b| (b.len() >= 24).then_some(0)).is_none() {
                return;
            }
            buf.drain(..24);
            let _ = c.write_all(&frame(4, 0, 0, &[]));
            let mut path = String::new();
            loop {
                if read_until(&mut c, &mut buf, |b| (b.len() >= 9).then_some(0)).is_none() {
                    return;
                }
                let len = (buf[0] as usize) << 16 | (buf[1] as usize) << 8 | buf[2] as usize;
                if read_until(&mut c, &mut buf, |b| (b.len() >= 9 + len).then_some(0)).is_none() {
                    return;
                }
                let f: Vec<u8> = buf.drain(..9 + len).collect();
                let (kind, flags, id) = (f[3], f[4], u32::from_be_bytes([f[5], f[6], f[7], f[8]]));
                match kind {
                    1 => path = String::from_utf8_lossy(&f[9..]).into_owned(),
                    4 if flags & 1 == 0 => {
                        let _ = c.write_all(&frame(4, 1, 0, &[]));
                    }
                    _ => {}
                }
                if kind > 1 || flags & 1 == 0 {
                    continue;
                }
                let what = ask(&path);
                if matches!(what, Do::Answer | Do::AnswerLast) {
                    let mut r = frame(1, 4, id, &[0x88]);
                    r.extend(frame(0, 0, id, &[0; 5]));
                    r.extend(frame(1, 5, id, b"\0\x0bgrpc-status\x010"));
                    let _ = c.write_all(&r);
                }
                if !matches!(what, Do::Answer) {
                    return;
                }
            }
        })
    }
}

enum Do {
    Answer,
    AnswerLast,
    Close,
    Silence,
}

fn frame(kind: u8, flags: u8, id: u32, body: &[u8]) -> Vec<u8> {
    let n = body.len();
    let mut f = vec![(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags];
    f.extend(id.to_be_bytes());
    f.extend(body);
    f
}

/// Reads until `done` finds what it looks for; `None` at the end.
fn read_until(c: &mut TcpStream, buf: &mut Vec<u8>, done: impl Fn(&[u8]) -> Option<usize>) -> Option<usize> {
    loop {
        if let Some(n) = done(buf) {
            return Some(n);
        }
        let mut b = [0; 4096];
        match c.read(&mut b) {
            Ok(n @ 1..) => buf.extend_from_slice(&b[..n]),
            _ => return None,
        }
    }
}

/// Checks a client over the server: `open` a connection to the port, `read`
/// something and `write` something. `reads` and `writes` name the requests
/// they make.
pub fn never_twice<C, E: std::fmt::Debug>(
    start: impl Fn(Fail) -> Server,
    open: impl Fn(u16) -> C,
    (reads, read): (&'static str, impl Fn(&mut C) -> Result<(), E>),
    (writes, write): (&'static str, impl Fn(&mut C) -> Result<(), E>),
) {
    // The write reached the server, and may have been done.
    let s = start(Fail::Unanswered(writes));
    let mut c = open(s.port);
    read(&mut c).unwrap();
    assert!(write(&mut c).is_err(), "no one knows whether it was written");
    assert_eq!(s.count(writes), 1);
    write(&mut c).unwrap();
    assert_eq!(s.count(writes), 2, "the connection opens again");

    // So it may when the server is only slow.
    let s = start(Fail::Silent(writes));
    let mut c = open(s.port);
    read(&mut c).unwrap();
    assert!(write(&mut c).is_err());
    assert_eq!(s.count(writes), 1);

    // To read twice does no harm.
    let s = start(Fail::Unanswered(reads));
    let mut c = open(s.port);
    write(&mut c).unwrap();
    let before = s.count(reads);
    read(&mut c).unwrap();
    assert_eq!(s.count(reads), before + 2);

    // A connection the server closed while it rested costs no write.
    let s = start(Fail::Idle);
    let mut c = open(s.port);
    read(&mut c).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    write(&mut c).unwrap();
    assert_eq!(s.count(writes), 1);
}
