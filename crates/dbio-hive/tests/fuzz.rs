//! A fake HiveServer2 whose replies are broken: truncated, flipped,
//! padded, oversized counts and lengths, deep nesting, columns of the wrong
//! length, at the login and after it, framed by SASL and bare. Whatever it
//! sends, the driver must return (an error or a value) and never panic or
//! hang. Needs no database.

use dbio_hive::{Auth, Config, Conn, Date, Error, Row, Timestamp, Value};
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

/// xorshift64*, seeded, so a failure can be replayed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

fn mutate(rng: &mut Rng, mut v: Vec<u8>) -> Vec<u8> {
    for _ in 0..1 + rng.below(4) {
        if v.is_empty() {
            break;
        }
        let at = rng.below(v.len());
        match rng.below(7) {
            0 => v[at] ^= 1 << rng.below(8),
            1 => v[at] = rng.next() as u8,
            2 => v.truncate(at),
            3 => {
                let junk: Vec<u8> = (0..rng.below(16)).map(|_| rng.next() as u8).collect();
                v.splice(at..at, junk);
            }
            4 => {
                let n = [0u32, 1, 2, 4, 0x7fff_ffff, 0xffff_ffff, 1 << 24, 0x8000_0000][rng.below(8)];
                let at = at.min(v.len().saturating_sub(4));
                if v.len() >= 4 {
                    v[at..at + 4].copy_from_slice(&n.to_be_bytes());
                }
            }
            5 => {
                let end = (at + rng.below(32)).min(v.len());
                v.drain(at..end);
            }
            _ => v[at] = [0, 2, 3, 4, 6, 8, 10, 11, 12, 13, 14, 15, 16, 255][rng.below(14)],
        }
    }
    v
}

// Thrift's binary protocol, written by hand.
const BOOL: u8 = 2;
const BYTE: u8 = 3;
const DOUBLE: u8 = 4;
const I16: u8 = 6;
const I32: u8 = 8;
const I64: u8 = 10;
const STRING: u8 = 11;
const STRUCT: u8 = 12;
const MAP: u8 = 13;
const LIST: u8 = 15;

#[derive(Default, Clone)]
struct T(Vec<u8>);

impl T {
    fn f(&mut self, kind: u8, id: i16) -> &mut Self {
        self.0.push(kind);
        self.0.extend(id.to_be_bytes());
        self
    }
    fn i32(&mut self, v: i32) -> &mut Self {
        self.0.extend(v.to_be_bytes());
        self
    }
    fn i64(&mut self, v: i64) -> &mut Self {
        self.0.extend(v.to_be_bytes());
        self
    }
    fn i16(&mut self, v: i16) -> &mut Self {
        self.0.extend(v.to_be_bytes());
        self
    }
    fn byte(&mut self, v: u8) -> &mut Self {
        self.0.push(v);
        self
    }
    fn double(&mut self, v: f64) -> &mut Self {
        self.0.extend(v.to_bits().to_be_bytes());
        self
    }
    fn s(&mut self, v: &str) -> &mut Self {
        self.b(v.as_bytes())
    }
    fn b(&mut self, v: &[u8]) -> &mut Self {
        self.i32(v.len() as i32);
        self.0.extend(v);
        self
    }
    fn stop(&mut self) -> &mut Self {
        self.0.push(0);
        self
    }
    fn list(&mut self, elem: u8, n: i32) -> &mut Self {
        self.0.push(elem);
        self.i32(n)
    }
    fn map(&mut self, k: u8, v: u8, n: i32) -> &mut Self {
        self.0.push(k);
        self.0.push(v);
        self.i32(n)
    }
    fn take(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.0)
    }
}

/// A TStatus of `code`, as field 1.
fn status(t: &mut T, code: i32) {
    t.f(STRUCT, 1).f(I32, 1).i32(code);
    if code >= 3 {
        t.f(STRING, 3).s("42000").f(I32, 4).i32(10001).f(STRING, 5).s("Table not found");
    }
    t.stop();
}

fn handle(t: &mut T) {
    t.f(STRUCT, 1).f(STRING, 1).b(&[7; 16]).f(STRING, 2).b(&[9; 16]).stop();
}

fn open_session() -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(I32, 2).i32(7).f(STRUCT, 3);
    handle(&mut t);
    t.stop();
    t.f(MAP, 4).map(STRING, STRING, 1).s("k").s("v");
    t.stop().take()
}

fn operation(has_rows: bool) -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(STRUCT, 2);
    handle(&mut t);
    t.f(I32, 2).i32(0).f(BOOL, 3).byte(has_rows as u8).f(DOUBLE, 4).double(0.0).stop();
    t.stop().take()
}

/// The columns: (name, type id, qualifiers).
const COLS: [(&str, i32); 12] = [
    ("b", 0),
    ("t", 1),
    ("s", 2),
    ("i", 3),
    ("l", 4),
    ("d", 6),
    ("str", 7),
    ("bin", 9),
    ("dec", 15),
    ("ts", 8),
    ("dt", 17),
    ("v", 16),
];

fn metadata() -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(STRUCT, 2).f(LIST, 1).list(STRUCT, COLS.len() as i32 + 1);
    for (pos, (name, id)) in COLS.iter().enumerate() {
        t.f(STRING, 1).s(name).f(STRUCT, 2).f(LIST, 1).list(STRUCT, 1);
        t.f(STRUCT, 1).f(I32, 1).i32(*id);
        if *id == 15 {
            t.f(STRUCT, 2).f(MAP, 1).map(STRING, STRUCT, 2);
            t.s("precision").f(I32, 1).i32(10).stop();
            t.s("scale").f(STRING, 2).s("2").stop();
            t.stop();
        }
        t.stop().stop().stop();
        t.f(I32, 3).i32(pos as i32 + 1).f(STRING, 4).s("a comment").stop();
    }
    // A user-defined type, then an array.
    t.f(STRING, 1).s("udt").f(STRUCT, 2).f(LIST, 1).list(STRUCT, 2);
    t.f(STRUCT, 6).f(STRING, 1).s("com.example.Type").stop().stop();
    t.f(STRUCT, 2).f(I32, 1).i32(1).stop().stop();
    t.stop().stop();
    t.stop().stop().take()
}

/// A batch of `n` rows, every third NULL.
fn fetch(n: i32) -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(BOOL, 2).byte(0);
    t.f(STRUCT, 3).f(I64, 1).i64(0).f(LIST, 2).list(STRUCT, 0);
    t.f(LIST, 3).list(STRUCT, COLS.len() as i32 + 1);
    let nulls: Vec<u8> =
        (0..(n + 7) / 8).map(|k| (0..8).filter(|b| (k * 8 + b) % 3 == 2).fold(0, |a, b| a | 1 << b)).collect();
    for (_, id) in COLS.iter().chain([("udt", 14)].iter()) {
        let (kind, elem) = match id {
            0 => (1, BOOL),
            1 => (2, BYTE),
            2 => (3, I16),
            3 => (4, I32),
            4 => (5, I64),
            6 => (6, DOUBLE),
            9 => (8, STRING),
            _ => (7, STRING),
        };
        t.f(STRUCT, kind).f(LIST, 1).list(elem, n);
        for r in 0..n {
            match (kind, id) {
                (1, _) => t.byte(r as u8 & 1),
                (2, _) => t.byte((-r) as u8),
                (3, _) => t.i16(-300 * r as i16),
                (4, _) => t.i32(70_000 * r),
                (5, _) => t.i64(-(1 << 40) * r as i64),
                (6, _) => t.double(r as f64 + 0.5),
                (8, _) => t.b(&[0xff, r as u8]),
                (_, 15) => t.s("12.50"),
                (_, 8) => t.s("2024-01-02 03:04:05.5"),
                (_, 17) => t.s("2024-02-29"),
                _ => t.s("héllo"),
            };
        }
        t.f(STRING, 2).b(&nulls).stop().stop();
    }
    t.stop().stop().take()
}

fn ok() -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.stop().take()
}

fn info() -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(STRUCT, 2).f(STRING, 1).s("Apache Hive").stop();
    t.stop().take()
}

/// A whole reply to `name` and `seq`, with `body` as its success struct's
/// fields.
fn reply(name: &str, seq: i32, body: &[u8]) -> Vec<u8> {
    let mut t = T::default();
    t.i32((0x8001_0000u32 | 2) as i32).s(name).i32(seq).f(STRUCT, 0).raw(body).stop();
    t.take()
}

trait Raw {
    fn raw(&mut self, b: &[u8]) -> &mut Self;
}
impl Raw for T {
    fn raw(&mut self, b: &[u8]) -> &mut Self {
        self.0.extend(b);
        self
    }
}

fn frame(framed: bool, b: Vec<u8>) -> Vec<u8> {
    if !framed {
        return b;
    }
    let mut out = (b.len() as u32).to_be_bytes().to_vec();
    out.extend(b);
    out
}

/// What the server answers a request with: the bytes to write, from the
/// request's method and sequence number.
type Step = Box<dyn FnOnce(&str, i32) -> Vec<u8> + Send>;

fn step(framed: bool, body: Vec<u8>) -> Step {
    Box::new(move |name, seq| frame(framed, reply(name, seq, &body)))
}

fn raw_step(bytes: Vec<u8>) -> Step {
    Box::new(move |_, _| bytes)
}

/// The script of a session: open it, run a query of three rows (its
/// operation, its metadata, a batch and an empty one), then a statement
/// that closes the query, and a ping that closes the statement.
fn script(framed: bool) -> Vec<Step> {
    vec![
        step(framed, open_session()),
        step(framed, operation(true)),
        step(framed, metadata()),
        step(framed, fetch(3)),
        step(framed, fetch(0)),
        step(framed, ok()),
        step(framed, operation(false)),
        step(framed, ok()),
        step(framed, info()),
    ]
}

const SASL_OK: [u8; 5] = [5, 0, 0, 0, 0];

/// Reads one Thrift value of `kind`, returning false at the end of input.
fn skip(r: &mut impl Read, kind: u8, depth: u32) -> Option<()> {
    let mut b = [0u8; 8];
    fn rd(r: &mut impl Read, n: usize, b: &mut [u8; 8]) -> Option<()> {
        r.read_exact(&mut b[..n]).ok()
    }
    if depth > 64 {
        return None;
    }
    match kind {
        BOOL | BYTE => rd(r, 1, &mut b),
        I16 => rd(r, 2, &mut b),
        I32 => rd(r, 4, &mut b),
        DOUBLE | I64 => rd(r, 8, &mut b),
        STRING => {
            rd(r, 4, &mut b)?;
            let n = u32::from_be_bytes(b[..4].try_into().unwrap()) as u64;
            std::io::copy(&mut r.take(n), &mut std::io::sink()).ok().filter(|&k| k == n).map(|_| ())
        }
        STRUCT => loop {
            rd(r, 1, &mut b)?;
            if b[0] == 0 {
                return Some(());
            }
            let k = b[0];
            rd(r, 2, &mut b)?;
            skip(r, k, depth + 1)?;
        },
        MAP => {
            rd(r, 6, &mut b)?;
            let (k, v, n) = (b[0], b[1], u32::from_be_bytes(b[2..6].try_into().unwrap()));
            for _ in 0..n {
                skip(r, k, depth + 1)?;
                skip(r, v, depth + 1)?;
            }
            Some(())
        }
        LIST | 14 => {
            rd(r, 5, &mut b)?;
            let (e, n) = (b[0], u32::from_be_bytes(b[1..5].try_into().unwrap()));
            for _ in 0..n {
                skip(r, e, depth + 1)?;
            }
            Some(())
        }
        _ => None,
    }
}

/// Reads a request's header and skips its arguments: its method and
/// sequence number.
fn request(r: &mut impl Read) -> Option<(String, i32)> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b).ok()?;
    r.read_exact(&mut b).ok()?;
    let mut name = vec![0; u32::from_be_bytes(b) as usize];
    r.read_exact(&mut name).ok()?;
    r.read_exact(&mut b).ok()?;
    skip(r, STRUCT, 0)?;
    Some((String::from_utf8(name).ok()?, i32::from_be_bytes(b)))
}

/// Serves `steps` in turn, one per request, then hangs up. Framed, the
/// login is answered first with `sasl`.
fn serve(framed: bool, sasl: Vec<u8>, steps: Vec<Step>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((sock, _)) = l.accept() else { return };
        // A client waiting on a reply cut short gets the hang-up soon.
        sock.set_read_timeout(Some(Duration::from_millis(1000))).unwrap();
        let mut w = sock.try_clone().unwrap();
        let mut r = BufReader::new(sock);
        if framed {
            for _ in 0..2 {
                let mut h = [0u8; 5];
                if r.read_exact(&mut h).is_err() {
                    return;
                }
                let mut p = vec![0; u32::from_be_bytes(h[1..].try_into().unwrap()) as usize];
                if r.read_exact(&mut p).is_err() {
                    return;
                }
            }
            if w.write_all(&sasl).is_err() {
                return;
            }
        }
        for s in steps {
            if framed {
                let mut h = [0u8; 4];
                if r.read_exact(&mut h).is_err() {
                    return;
                }
            }
            let Some((name, seq)) = request(&mut r) else { return };
            if w.write_all(&s(&name, seq)).is_err() {
                return;
            }
        }
        let _ = w.shutdown(std::net::Shutdown::Write);
        let mut sink = [0u8; 4096];
        while let Ok(1..) = r.read(&mut sink) {}
    });
    port
}

fn config(framed: bool, port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .auth(if framed { Auth::Plain } else { Auth::NoSasl })
        .connect_timeout(Some(Duration::from_secs(2)))
        .io_timeout(Some(Duration::from_secs(2)));
    cfg
}

fn poke(r: &Row<'_>) {
    let _ = format!("{r:?}");
    for i in 0..r.len() + 1 {
        let _ = r.is_null(i);
        let _ = r.get::<Value, _>(i).map(|v| format!("{v:?}"));
        let _ = r.get::<i64, _>(i);
        let _ = r.get::<i8, _>(i);
        let _ = r.get::<u64, _>(i);
        let _ = r.get::<f64, _>(i);
        let _ = r.get::<f32, _>(i);
        let _ = r.get::<bool, _>(i);
        let _ = r.get::<&str, _>(i);
        let _ = r.get::<String, _>(i);
        let _ = r.get::<Vec<u8>, _>(i);
        let _ = r.get::<Option<String>, _>(i);
        let _ = r.get::<Date, _>(i);
        let _ = r.get::<Timestamp, _>(i);
    }
    let _ = r.get::<i64, _>("dec");
}

fn exercise(framed: bool, port: u16) {
    let Ok(mut c) = Conn::connect_config(&config(framed, port)) else { return };
    if let Ok(mut rows) = c.query("SELECT ?", &(1,)) {
        let _: usize = rows.columns().iter().map(|c| c.name().len() + c.type_name().len() + c.comment().len()).sum();
        while let Ok(Some(r)) = rows.next() {
            poke(&r);
        }
    }
    let _ = c.execute("SET x=1", &());
    let _ = c.ping();
    let _ = c.check_conn();
}

#[test]
fn the_unbroken_script_reads() {
    for framed in [true, false] {
        let port = serve(framed, SASL_OK.to_vec(), script(framed));
        let mut c = Conn::connect_config(&config(framed, port)).unwrap();
        assert_eq!(c.protocol_version(), 8);
        let mut rows = c.query("SELECT ?", &(1,)).unwrap();
        let types: Vec<String> = rows.columns().iter().map(|c| c.type_name().to_string()).collect();
        assert_eq!(types[8], "DECIMAL(10,2)");
        assert_eq!(types[12], "com.example.Type");
        let mut n = 0;
        while let Some(r) = rows.next().unwrap() {
            poke(&r);
            if n == 1 {
                assert!(r.get::<bool, _>("b").unwrap());
                assert_eq!(r.get::<i8, _>("t").unwrap(), -1);
                assert_eq!(r.get::<i16, _>("s").unwrap(), -300);
                assert_eq!(r.get::<i32, _>("i").unwrap(), 70_000);
                assert_eq!(r.get::<i64, _>("l").unwrap(), -(1 << 40));
                assert_eq!(r.get::<f64, _>("d").unwrap(), 1.5);
                assert_eq!(r.get::<&str, _>("str").unwrap(), "héllo");
                assert_eq!(r.get::<&[u8], _>("bin").unwrap(), [0xff, 1]);
                assert_eq!(r.get::<f64, _>("dec").unwrap(), 12.5);
                assert_eq!(r.get::<Timestamp, _>("ts").unwrap().nanosecond, 500_000_000);
                assert_eq!(r.get::<Date, _>("dt").unwrap(), Date::new(2024, 2, 29).unwrap());
                assert!(r.get::<Value, _>("v").unwrap().is_null());
            }
            if n == 2 {
                assert!(r.is_null(0) && r.is_null(6));
                assert_eq!(r.get::<Option<i64>, _>("l").unwrap(), None);
            }
            n += 1;
        }
        assert_eq!(n, 3);
        c.execute("SET x=1", &()).unwrap();
        c.ping().unwrap();
    }
}

#[test]
fn broken_replies_are_refused() {
    let mut rng = Rng(0x5eed_1234_abcd_0002);
    let start = Instant::now();
    for i in 0..1000 {
        let framed = i % 2 == 0;
        let mut steps = script(framed);
        let which = rng.below(steps.len());
        let bodies =
            [open_session(), operation(true), metadata(), fetch(3), fetch(0), ok(), operation(false), ok(), info()];
        let seed = rng.next();
        let body = bodies[which].clone();
        steps[which] = Box::new(move |name, seq| {
            let mut rng = Rng(seed | 1);
            let whole = reply(name, seq, &body);
            // The reply broken, or framed with its first length kept.
            if framed && rng.below(4) == 0 {
                let mut f = frame(true, whole.clone());
                f.truncate(4);
                f.extend(mutate(&mut rng, whole));
                f
            } else {
                frame(framed, mutate(&mut rng, whole))
            }
        });
        // The server hangs up after the broken reply, so a client waiting
        // for more of it is not kept waiting.
        steps.truncate(which + 1);
        exercise(framed, serve(framed, SASL_OK.to_vec(), steps));
    }
    assert!(start.elapsed() < Duration::from_secs(60));
}

#[test]
fn every_truncation_is_refused() {
    for framed in [true, false] {
        // The query's replies, cut short at every few bytes.
        let whole = [
            frame(framed, reply("GetResultSetMetadata", 3, &metadata())),
            frame(framed, reply("FetchResults", 4, &fetch(3))),
        ]
        .concat();
        for cut in (0..whole.len()).step_by(5) {
            let part = whole[..cut].to_vec();
            let steps = vec![step(framed, open_session()), step(framed, operation(true)), raw_step(part)];
            let port = serve(framed, SASL_OK.to_vec(), steps);
            let mut c = Conn::connect_config(&config(framed, port)).unwrap();
            let start = Instant::now();
            assert!(c.query("SELECT 1", &()).is_err());
            assert!(c.is_closed());
            assert!(start.elapsed() < Duration::from_secs(3));
        }
    }
}

#[test]
fn broken_logins_are_refused() {
    let mut rng = Rng(0x0bad_cafe_0000_0043);
    for i in 0..200 {
        let framed = i % 2 == 0;
        let sasl = if framed && i % 4 == 0 { mutate(&mut rng, SASL_OK.to_vec()) } else { SASL_OK.to_vec() };
        let mut steps = script(framed);
        let broken = frame(framed, mutate(&mut rng, reply("OpenSession", 1, &open_session())));
        steps[0] = raw_step(broken);
        steps.truncate(1);
        exercise(framed, serve(framed, sasl, steps));
    }
    // A refused login.
    let mut bad = vec![3, 0, 0, 0, 26];
    bad.extend(b"Error validating the login");
    let e = Conn::connect_config(&config(true, serve(true, bad, vec![]))).unwrap_err();
    assert!(matches!(e, Error::Auth(ref m) if &**m == "Error validating the login"), "{e:?}");
    // A SASL reply too long, and a server that is not SASL.
    for sasl in [vec![5, 0x7f, 0xff, 0xff, 0xff], b"HTTP/1.1 400 Bad\r\n\r\n".to_vec()] {
        let e = Conn::connect_config(&config(true, serve(true, sasl, vec![]))).unwrap_err();
        assert!(matches!(e, Error::Protocol(_)), "{e:?}");
    }
    // One that hangs up may only be restarting: an I/O error, for the caller
    // to try again, that says what else may be wrong.
    let e = Conn::connect_config(&config(true, serve(true, vec![], vec![]))).unwrap_err();
    assert!(matches!(&e, Error::Io(e) if e.kind() == std::io::ErrorKind::UnexpectedEof), "{e:?}");
    assert!(e.to_string().contains("NOSASL"), "{e}");
    // A session refused, an exception, a reply to another call, an old protocol.
    let mut t = T::default();
    status(&mut t, 3);
    let refused = t.stop().take();
    let e = Conn::connect_config(&config(true, serve(true, SASL_OK.to_vec(), vec![step(true, refused)]))).unwrap_err();
    assert_eq!(e.code(), Some(10001));
    assert_eq!(e.sql_state(), Some("42000"));
    t.i32((0x8001_0000u32 | 3) as i32).s("OpenSession").i32(1).f(STRING, 1).s("Invalid method name").f(I32, 2).i32(1);
    let exc = frame(true, t.stop().take());
    let e = Conn::connect_config(&config(true, serve(true, SASL_OK.to_vec(), vec![raw_step(exc)]))).unwrap_err();
    assert!(matches!(e, Error::Application(ref m) if &**m == "Invalid method name"), "{e:?}");
    let other = frame(true, reply("OpenSession", 9, &open_session()));
    let e = Conn::connect_config(&config(true, serve(true, SASL_OK.to_vec(), vec![raw_step(other)]))).unwrap_err();
    assert!(matches!(e, Error::Protocol(_)), "{e:?}");
    status(&mut t, 0);
    t.f(I32, 2).i32(4).f(STRUCT, 3);
    handle(&mut t);
    let old = t.stop().stop().take();
    let e = Conn::connect_config(&config(true, serve(true, SASL_OK.to_vec(), vec![step(true, old)]))).unwrap_err();
    assert!(matches!(e, Error::Protocol(_)), "{e:?}");
}

#[test]
fn hostile_sizes_are_refused() {
    for framed in [true, false] {
        // A batch nested past any sense, with huge counts, or huge strings.
        let mut deep = T::default();
        status(&mut deep, 0);
        deep.f(STRUCT, 3);
        for _ in 0..10_000 {
            deep.f(STRUCT, 9);
        }
        let deep = deep.take();
        let mut huge = T::default();
        status(&mut huge, 0);
        huge.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 1).f(STRUCT, 5).f(LIST, 1).list(I64, 0x7fff_ffff);
        let huge = huge.stop().stop().stop().stop().take();
        let mut long = T::default();
        status(&mut long, 0);
        long.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 1).f(STRUCT, 7).f(LIST, 1).list(STRING, 1).i32(0x7fff_fff0);
        let long = long.take();
        let mut neg = T::default();
        status(&mut neg, 0);
        neg.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 1).f(STRUCT, 7).f(LIST, 1).list(STRING, 1).i32(-5);
        let neg = neg.stop().stop().stop().stop().take();
        // Columns of different lengths, and a batch of the wrong width.
        let mut uneven = T::default();
        status(&mut uneven, 0);
        uneven.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 2);
        uneven.f(STRUCT, 5).f(LIST, 1).list(I64, 1).i64(1).stop().stop();
        uneven.f(STRUCT, 5).f(LIST, 1).list(I64, 2).i64(1).i64(2).stop().stop();
        let uneven = uneven.stop().stop().take();
        let mut narrow = T::default();
        status(&mut narrow, 0);
        narrow.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 1).f(STRUCT, 5).f(LIST, 1).list(I64, 1).i64(1).stop().stop();
        let narrow = narrow.stop().stop().take();
        // A column whose values are not its kind.
        let mut wrong = T::default();
        status(&mut wrong, 0);
        wrong.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 1).f(STRUCT, 5).f(LIST, 1).list(STRING, 1).s("x").stop().stop();
        let wrong = wrong.stop().stop().take();
        for body in [deep, huge, long, neg, uneven, narrow, wrong] {
            let steps = vec![
                step(framed, open_session()),
                step(framed, operation(true)),
                step(framed, metadata()),
                step(framed, body),
                step(framed, fetch(0)),
            ];
            let mut c = Conn::connect_config(&config(framed, serve(framed, SASL_OK.to_vec(), steps))).unwrap();
            let start = Instant::now();
            assert!(c.query("SELECT 1", &()).is_err());
            assert!(c.is_closed());
            assert!(start.elapsed() < Duration::from_secs(3));
        }
    }
    // A frame longer than the limit is refused before it is read; so are
    // bytes after a reply in its frame.
    let mut padded = frame(true, [reply("ExecuteStatement", 2, &operation(false)), vec![0]].concat());
    let len = padded.len() as u32 - 4;
    padded[..4].copy_from_slice(&len.to_be_bytes());
    for f in [vec![0x7f, 0xff, 0xff, 0xff], padded] {
        let steps = vec![step(true, open_session()), raw_step(f)];
        let mut c = Conn::connect_config(&config(true, serve(true, SASL_OK.to_vec(), steps))).unwrap();
        assert!(matches!(c.execute("SET x=1", &()), Err(Error::Protocol(_))));
        assert!(c.is_closed());
    }
    // Bare, a reply larger than the limit is refused once that much came.
    let mut cfg = config(false, 0);
    cfg.max_message(4096);
    let mut big = T::default();
    status(&mut big, 0);
    big.f(STRUCT, 3).f(LIST, 3).list(STRUCT, 1).f(STRUCT, 7).f(LIST, 1).list(STRING, 1).b(&[b'x'; 8192]);
    let big = big.stop().stop().stop().stop().take();
    let steps =
        vec![step(false, open_session()), step(false, operation(true)), step(false, metadata()), step(false, big)];
    let port = serve(false, vec![], steps);
    cfg.host("127.0.0.1", port);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(matches!(c.query("SELECT 1", &()), Err(Error::Protocol(_))));
}

#[test]
fn server_errors_leave_the_connection_open() {
    for framed in [true, false] {
        let mut t = T::default();
        status(&mut t, 3);
        let failed = t.stop().take();
        let steps = vec![
            step(framed, open_session()),
            step(framed, failed),
            step(framed, operation(false)),
            step(framed, ok()),
            step(framed, info()),
        ];
        let mut c = Conn::connect_config(&config(framed, serve(framed, SASL_OK.to_vec(), steps))).unwrap();
        let e = c.execute("SELECT * FROM nope", &()).unwrap_err();
        assert_eq!(e.code(), Some(10001));
        assert_eq!(e.to_string(), "hive: Table not found (SQLSTATE 42000, code 10001)");
        assert!(!c.is_closed());
        c.execute("SET x=1", &()).unwrap();
        c.ping().unwrap();
    }
}

#[test]
fn a_silent_server_is_bounded() {
    // Accepts, reads, and says nothing.
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut held: Vec<TcpStream> = Vec::new();
        for s in l.incoming().take(2).flatten() {
            held.push(s);
        }
        std::thread::sleep(Duration::from_secs(10));
    });
    for framed in [true, false] {
        let start = Instant::now();
        let e = Conn::connect_config(&config(framed, port)).unwrap_err();
        assert!(matches!(e, Error::Io(_)), "{e:?}");
        assert!(start.elapsed() < Duration::from_secs(4));
    }
}

/// How a fake HTTP server wraps each reply.
#[derive(Clone, Copy, PartialEq)]
enum Wrap {
    Length,
    /// Chunks of this many bytes.
    Chunked(usize),
}

fn http_response(body: &[u8], wrap: Wrap, first: bool) -> Vec<u8> {
    let mut out = b"HTTP/1.1 200 OK\r\nContent-Type: application/x-thrift\r\n".to_vec();
    if first {
        out.extend_from_slice(b"Set-Cookie: hive.server2.auth=tok123; Path=/; HttpOnly\r\n");
    }
    match wrap {
        Wrap::Length => {
            out.extend_from_slice(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes());
            out.extend_from_slice(body);
        }
        Wrap::Chunked(n) => {
            out.extend_from_slice(b"Transfer-Encoding: chunked\r\n\r\n");
            for c in body.chunks(n.max(1)) {
                out.extend_from_slice(format!("{:x};ext=1\r\n", c.len()).as_bytes());
                out.extend_from_slice(c);
                out.extend_from_slice(b"\r\n");
            }
            out.extend_from_slice(b"0\r\nX-Trailer: 1\r\n\r\n");
        }
    }
    out
}

/// Serves `steps` over HTTP, one per POST; checks each request's head
/// (the login, and from the second on, the cookie). `answer` wraps the
/// replies.
fn serve_http(steps: Vec<Step>, wrap: Wrap, seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((sock, _)) = l.accept() else { return };
        sock.set_read_timeout(Some(Duration::from_millis(1000))).unwrap();
        let mut w = sock.try_clone().unwrap();
        let mut r = BufReader::new(sock);
        for (i, s) in steps.into_iter().enumerate() {
            let mut head = Vec::new();
            let mut b = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                if r.read_exact(&mut b).is_err() {
                    return;
                }
                head.push(b[0]);
            }
            let head = String::from_utf8(head).unwrap();
            let n: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("Content-Length: "))
                .map(|v| v.trim().parse().unwrap())
                .unwrap();
            let mut body = vec![0; n];
            if r.read_exact(&mut body).is_err() {
                return;
            }
            seen.lock().unwrap().push(head);
            let Some((name, seq)) = request(&mut &body[..]) else { return };
            if w.write_all(&http_response(&s(&name, seq), wrap, i == 0)).is_err() {
                return;
            }
        }
        let _ = w.shutdown(std::net::Shutdown::Write);
    });
    port
}

fn http_config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .user("ada", "secret")
        .transport(dbio_hive::Transport::Http)
        .http_path("gateway/cliservice")
        .http_header("X-Gateway", "1")
        .connect_timeout(Some(Duration::from_secs(2)))
        .io_timeout(Some(Duration::from_secs(2)));
    cfg
}

#[test]
fn the_http_transport_reads() {
    for wrap in [Wrap::Length, Wrap::Chunked(1), Wrap::Chunked(7), Wrap::Chunked(4096)] {
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let port = serve_http(script(false), wrap, seen.clone());
        let mut c = Conn::connect_config(&http_config(port)).unwrap();
        let mut rows = c.query("SELECT ?", &(1,)).unwrap();
        let mut n = 0;
        while let Some(r) = rows.next().unwrap() {
            poke(&r);
            n += 1;
        }
        assert_eq!(n, 3);
        c.execute("SET x=1", &()).unwrap();
        c.ping().unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 9);
        for (i, h) in seen.iter().enumerate() {
            assert!(h.starts_with("POST /gateway/cliservice HTTP/1.1\r\n"), "{h}");
            // ada:secret
            assert!(h.contains("Authorization: Basic YWRhOnNlY3JldA==\r\n"), "{h}");
            assert!(h.contains("X-Gateway: 1\r\n"), "{h}");
            assert_eq!(h.contains("Cookie: hive.server2.auth=tok123\r\n"), i > 0, "{h}");
        }
    }
}

#[test]
fn broken_http_replies_are_refused() {
    let mut rng = Rng(0x0e77_9000_1111_0003);
    let start = Instant::now();
    for i in 0..400 {
        let mut steps = script(false);
        let which = rng.below(steps.len());
        let bodies =
            [open_session(), operation(true), metadata(), fetch(3), fetch(0), ok(), operation(false), ok(), info()];
        let body = bodies[which].clone();
        let seed = rng.next();
        let wrap = if i % 2 == 0 { Wrap::Length } else { Wrap::Chunked(1 + rng.below(64)) };
        // The response broken, head and all: the step returns raw bytes,
        // so the server sends them as they are.
        let broken: Step = Box::new(move |name: &str, seq: i32| {
            let mut rng = Rng(seed | 1);
            mutate(&mut rng, http_response(&reply(name, seq, &body), wrap, false))
        });
        steps.truncate(which);
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let port = serve_http_raw(steps, broken, wrap, seen);
        let Ok(mut c) = Conn::connect_config(&http_config(port)) else { continue };
        if let Ok(mut rows) = c.query("SELECT ?", &(1,)) {
            while let Ok(Some(r)) = rows.next() {
                poke(&r);
            }
        }
        let _ = c.execute("SET x=1", &());
        let _ = c.ping();
    }
    assert!(start.elapsed() < Duration::from_secs(60));
}

/// Like `serve_http`, with a last step whose bytes go out unwrapped.
fn serve_http_raw(
    steps: Vec<Step>,
    last: Step,
    wrap: Wrap,
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((sock, _)) = l.accept() else { return };
        sock.set_read_timeout(Some(Duration::from_millis(1000))).unwrap();
        let mut w = sock.try_clone().unwrap();
        let mut r = BufReader::new(sock);
        let n = steps.len();
        let mut steps: Vec<Option<Step>> = steps.into_iter().map(Some).collect();
        let mut last = Some(last);
        for i in 0..=n {
            let mut head = Vec::new();
            let mut b = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                if r.read_exact(&mut b).is_err() {
                    return;
                }
                head.push(b[0]);
            }
            let head = String::from_utf8(head).unwrap();
            let len: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("Content-Length: "))
                .map(|v| v.trim().parse().unwrap())
                .unwrap();
            let mut body = vec![0; len];
            if r.read_exact(&mut body).is_err() {
                return;
            }
            seen.lock().unwrap().push(head);
            let Some((name, seq)) = request(&mut &body[..]) else { return };
            let out = match steps.get_mut(i).and_then(Option::take) {
                Some(s) => http_response(&s(&name, seq), wrap, i == 0),
                None => (last.take().unwrap())(&name, seq),
            };
            if w.write_all(&out).is_err() {
                return;
            }
        }
        let _ = w.shutdown(std::net::Shutdown::Write);
        let mut sink = [0u8; 4096];
        while let Ok(1..) = r.read(&mut sink) {}
    });
    port
}

#[test]
fn http_refusals() {
    // A 401 is a refused login.
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        let mut b = [0u8; 4096];
        let _ = s.read(&mut b);
        let _ = s.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 5\r\n\r\nnope!");
    });
    let e = Conn::connect_config(&http_config(port)).unwrap_err();
    assert!(matches!(e, Error::Auth(_)), "{e:?}");
    // A path or header that cannot go in a request.
    let mut cfg = http_config(1);
    cfg.http_path("a b");
    assert!(matches!(Conn::connect_config(&cfg), Err(Error::Config(_))));
    assert!("hive://h/db?transport=http".parse::<Config>().is_ok());
    assert!("hive://h/db?transport=carrier-pigeon".parse::<Config>().is_err());
}

fn op_status(state: i32, progress: f64, has_rows: bool) -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(I32, 2).i32(state);
    if state == 5 {
        t.f(STRING, 3).s("42S02").f(I32, 4).i32(10001).f(STRING, 5).s("Table not found");
    }
    t.f(BOOL, 9).byte(has_rows as u8);
    t.f(STRUCT, 10).f(LIST, 1).list(STRING, 0).f(DOUBLE, 3).double(progress).stop();
    t.f(I64, 11).i64(-1);
    t.stop().take()
}

/// A log batch: one string column.
fn log_batch(lines: &[&str]) -> Vec<u8> {
    let mut t = T::default();
    status(&mut t, 0);
    t.f(STRUCT, 3).f(I64, 1).i64(0).f(LIST, 2).list(STRUCT, 0);
    t.f(LIST, 3).list(STRUCT, 1).f(STRUCT, 7).f(LIST, 1).list(STRING, lines.len() as i32);
    for l in lines {
        t.s(l);
    }
    t.f(STRING, 2).b(&[]).stop().stop();
    t.stop().stop().take()
}

#[test]
fn submitted_statements_poll_log_and_fail() {
    for framed in [true, false] {
        let steps = vec![
            step(framed, open_session()),
            step(framed, operation(false)),
            step(framed, op_status(1, 0.25, false)),
            step(framed, op_status(1, f64::NAN, false)),
            step(framed, op_status(2, 1.0, true)),
            step(framed, log_batch(&["INFO  : one", "INFO  : two"])),
            step(framed, log_batch(&[])),
            step(framed, metadata()),
            step(framed, fetch(3)),
            step(framed, fetch(0)),
            // The next statement closes the last one, and fails as it runs.
            step(framed, ok()),
            step(framed, operation(false)),
            step(framed, op_status(5, 0.0, false)),
            // One past its timeout.
            step(framed, ok()),
            step(framed, operation(false)),
            step(framed, op_status(8, 0.0, false)),
            step(framed, ok()),
        ];
        let port = serve(framed, SASL_OK.to_vec(), steps);
        let mut c = Conn::connect_config(&config(framed, port)).unwrap();
        assert!(matches!(c.poll(), Err(Error::Usage(_))));
        c.submit("SELECT 1", &()).unwrap();
        let mut seen = Vec::new();
        c.wait(|st| seen.push((st.state, st.progress))).unwrap();
        use dbio_hive::OpState::{Finished, Running};
        assert_eq!(seen, [(Running, Some(0.25)), (Running, None), (Finished, Some(1.0))]);
        let mut lines = Vec::new();
        assert_eq!(c.logs(|l| lines.push(l.to_owned())).unwrap(), 2);
        assert_eq!(lines, ["INFO  : one", "INFO  : two"]);
        // The rows of a statement whose handle said none, but whose status
        // said it has them.
        let mut rows = c.results().unwrap();
        let mut n = 0;
        while rows.next().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 3);
        c.submit("SELECT x", &()).unwrap();
        let e = c.wait(|_| {}).unwrap_err();
        assert!(matches!(&e, Error::Db(d) if d.sql_state == "42S02" && d.message == "Table not found"), "{e:?}");
        c.submit("SELECT y", &()).unwrap();
        let e = c.wait(|_| {}).unwrap_err();
        assert!(matches!(&e, Error::Db(d) if d.sql_state == "HYT00"), "{e:?}");
        c.cancel().unwrap();
        assert!(!c.is_closed());
    }
}

/// `fetch(n)`'s batch with its columns serialized as the server's tasks
/// write them: compact Thrift in the row set's binaryColumns.
fn fetch_compact(n: i32) -> Vec<u8> {
    fn varint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }
    fn zz(out: &mut Vec<u8>, v: i64) {
        varint(out, ((v << 1) ^ (v >> 63)) as u64);
    }
    fn bin(out: &mut Vec<u8>, b: &[u8]) {
        varint(out, b.len() as u64);
        out.extend_from_slice(b);
    }
    let nulls: Vec<u8> =
        (0..(n + 7) / 8).map(|k| (0..8).filter(|b| (k * 8 + b) % 3 == 2).fold(0, |a, b| a | 1 << b)).collect();
    let mut c = Vec::new();
    for (_, id) in COLS.iter().chain([("udt", 14)].iter()) {
        let (kind, elem) = match id {
            0 => (1u8, 1u8),
            1 => (2, 3),
            2 => (3, 4),
            3 => (4, 5),
            4 => (5, 6),
            6 => (6, 7),
            9 => (8, 8),
            _ => (7, 8),
        };
        // The union's field, by its id as a delta from 0.
        c.push(kind << 4 | 12);
        c.push(1 << 4 | 9);
        if n < 15 {
            c.push((n as u8) << 4 | elem);
        } else {
            c.push(0xF0 | elem);
            varint(&mut c, n as u64);
        }
        for r in 0..n {
            match (kind, id) {
                (1, _) => c.push(if r & 1 == 1 { 1 } else { 2 }),
                (2, _) => c.push((-r) as u8),
                (3, _) => zz(&mut c, -300 * r as i64),
                (4, _) => zz(&mut c, 70_000 * r as i64),
                (5, _) => zz(&mut c, -(1 << 40) * r as i64),
                (6, _) => c.extend_from_slice(&(r as f64 + 0.5).to_le_bytes()),
                (8, _) => bin(&mut c, &[0xff, r as u8]),
                (_, 15) => bin(&mut c, b"12.50"),
                (_, 8) => bin(&mut c, b"2024-01-02 03:04:05.5"),
                (_, 17) => bin(&mut c, b"2024-02-29"),
                _ => bin(&mut c, "héllo".as_bytes()),
            }
        }
        c.push(1 << 4 | 8);
        bin(&mut c, &nulls);
        c.push(0);
        c.push(0);
    }
    let mut t = T::default();
    status(&mut t, 0);
    t.f(BOOL, 2).byte(0);
    t.f(STRUCT, 3).f(I64, 1).i64(0).f(LIST, 2).list(STRUCT, 0);
    t.f(STRING, 4).b(&c).f(I32, 5).i32(COLS.len() as i32 + 1);
    t.stop().stop().take()
}

#[test]
fn serialized_columns_read_as_any_others() {
    for framed in [true, false] {
        let mut steps = script(framed);
        steps[3] = step(framed, fetch_compact(3));
        let port = serve(framed, SASL_OK.to_vec(), steps);
        let mut c = Conn::connect_config(&config(framed, port)).unwrap();
        let mut rows = c.query("SELECT ?", &(1,)).unwrap();
        let mut n = 0;
        while let Some(r) = rows.next().unwrap() {
            poke(&r);
            if n == 1 {
                assert!(r.get::<bool, _>("b").unwrap());
                assert_eq!(r.get::<i8, _>("t").unwrap(), -1);
                assert_eq!(r.get::<i16, _>("s").unwrap(), -300);
                assert_eq!(r.get::<i32, _>("i").unwrap(), 70_000);
                assert_eq!(r.get::<i64, _>("l").unwrap(), -(1 << 40));
                assert_eq!(r.get::<f64, _>("d").unwrap(), 1.5);
                assert_eq!(r.get::<&str, _>("str").unwrap(), "héllo");
                assert_eq!(r.get::<&[u8], _>("bin").unwrap(), [0xff, 1]);
                assert_eq!(r.get::<f64, _>("dec").unwrap(), 12.5);
                assert_eq!(r.get::<Date, _>("dt").unwrap(), Date::new(2024, 2, 29).unwrap());
            }
            if n == 2 {
                assert!(r.is_null(0) && r.is_null(6));
            }
            n += 1;
        }
        assert_eq!(n, 3);
        c.execute("SET x=1", &()).unwrap();
        c.ping().unwrap();
    }
    // Broken, they are refused.
    let mut rng = Rng(0xc0ff_ee00_0000_0005);
    for i in 0..300 {
        let framed = i % 2 == 0;
        let mut steps = script(framed);
        let rows = 1 + rng.below(20) as i32;
        let body = mutate(&mut rng, fetch_compact(rows));
        steps[3] = step(framed, body);
        steps.truncate(4);
        exercise(framed, serve(framed, SASL_OK.to_vec(), steps));
    }
}
