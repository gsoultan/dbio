//! A fake graph service whose replies are broken: truncated, flipped,
//! padded, oversized counts and lengths, deep nesting, rows of the wrong
//! width, at the login and after it. Whatever it sends, the driver must
//! return (an error or a value) and never panic or hang. Needs no database.

use dbio_nebula::{
    Config, Conn, DataSet, Date, DateTime, Duration, Edge, Error, Geography, List, Map, Path, Row, Time, Value, Vertex,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::{Duration as StdDuration, Instant};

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
                // A length or count made huge, negative, small or zero.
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
            _ => {
                // A type swapped for another.
                v[at] = [0, 2, 3, 4, 6, 8, 10, 11, 12, 13, 14, 15, 16, 255][rng.below(14)];
            }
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
const SET: u8 = 14;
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
        self.i32(v.len() as i32);
        self.0.extend(v.as_bytes());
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
    fn raw(&mut self, b: &[u8]) -> &mut Self {
        self.0.extend(b);
        self
    }
    fn take(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.0)
    }
}

fn v_int(n: i64) -> Vec<u8> {
    T::default().f(I64, 3).i64(n).stop().take()
}

fn v_str(s: &str) -> Vec<u8> {
    T::default().f(STRING, 5).s(s).stop().take()
}

/// Properties: one int and one string.
fn props(t: &mut T) {
    t.map(STRING, STRUCT, 2).s("k").raw(&v_int(7)).s("name").raw(&v_str("Ada"));
}

/// A Vertex struct's fields, STOP included.
fn vertex(t: &mut T, id: &str) {
    t.f(STRUCT, 1).raw(&v_str(id));
    t.f(LIST, 2).list(STRUCT, 1).f(STRING, 1).s("person").f(MAP, 2);
    props(t);
    t.stop().stop();
}

fn coord(t: &mut T, x: f64, y: f64) {
    t.f(DOUBLE, 1).double(x).f(DOUBLE, 2).double(y).stop();
}

/// One Value of every kind.
fn values() -> Vec<Vec<u8>> {
    let mut t = T::default();
    let mut out = vec![
        t.f(I32, 1).i32(0).stop().take(),
        t.f(I32, 1).i32(1).stop().take(),
        t.f(BOOL, 2).byte(1).stop().take(),
        v_int(-42),
        t.f(DOUBLE, 4).double(1.5).stop().take(),
        v_str("héllo"),
        t.f(STRUCT, 6).f(I16, 1).i16(2024).f(BYTE, 2).byte(2).f(BYTE, 3).byte(29).stop().stop().take(),
        t.f(STRUCT, 7).f(BYTE, 1).byte(3).f(BYTE, 2).byte(4).f(BYTE, 3).byte(5).f(I32, 4).i32(6).stop().stop().take(),
        {
            t.f(STRUCT, 8).f(I16, 1).i16(2024).f(BYTE, 2).byte(2).f(BYTE, 3).byte(29);
            t.f(BYTE, 4).byte(3).f(BYTE, 5).byte(4).f(BYTE, 6).byte(5).f(I32, 7).i32(6).stop().stop().take()
        },
    ];
    t.f(STRUCT, 9);
    vertex(&mut t, "v1");
    out.push(t.stop().take());
    t.f(STRUCT, 10).f(STRUCT, 1).raw(&v_str("a")).f(STRUCT, 2).raw(&v_str("b"));
    t.f(I32, 3).i32(5).f(STRING, 4).s("knows").f(I64, 5).i64(9).f(MAP, 6);
    props(&mut t);
    out.push(t.stop().stop().take());
    t.f(STRUCT, 11).f(STRUCT, 1);
    vertex(&mut t, "a");
    t.f(LIST, 2).list(STRUCT, 2);
    for _ in 0..2 {
        t.f(STRUCT, 1);
        vertex(&mut t, "b");
        t.f(I32, 2).i32(-5).f(STRING, 3).s("knows").f(I64, 4).i64(0).f(MAP, 5);
        props(&mut t);
        t.stop();
    }
    out.push(t.stop().stop().take());
    t.f(STRUCT, 12).f(LIST, 1).list(STRUCT, 3).raw(&v_int(1)).raw(&v_str("x")).raw(&v_int(3));
    out.push(t.stop().stop().take());
    t.f(STRUCT, 13).f(MAP, 1);
    props(&mut t);
    out.push(t.stop().stop().take());
    t.f(STRUCT, 14).f(SET, 1).list(STRUCT, 2).raw(&v_int(1)).raw(&v_int(2));
    out.push(t.stop().stop().take());
    t.f(STRUCT, 15).f(LIST, 1).list(STRING, 2).s("a").s("b");
    t.f(LIST, 2).list(STRUCT, 1).f(LIST, 1).list(STRUCT, 2).raw(&v_int(1)).raw(&v_str("z")).stop();
    out.push(t.stop().stop().take());
    t.f(STRUCT, 16).f(STRUCT, 1).f(STRUCT, 1);
    coord(&mut t, 1.5, 2.5);
    out.push(t.stop().stop().stop().take());
    t.f(STRUCT, 16).f(STRUCT, 2).f(LIST, 1).list(STRUCT, 2);
    coord(&mut t, 0.0, 0.0);
    coord(&mut t, 1.0, 1.0);
    out.push(t.stop().stop().stop().take());
    // A polygon, its rings marked as structs as the server marks them.
    t.f(STRUCT, 16).f(STRUCT, 3).f(LIST, 1).list(STRUCT, 1).list(STRUCT, 3);
    coord(&mut t, 0.0, 0.0);
    coord(&mut t, 1.0, 0.0);
    coord(&mut t, 0.0, 0.0);
    out.push(t.stop().stop().stop().take());
    out.push(t.f(STRUCT, 17).f(I64, 1).i64(3).f(I32, 2).i32(4).f(I32, 3).i32(12).stop().stop().take());
    // A field this driver does not know, then an empty union.
    out.push(t.f(STRING, 99).s("?").stop().take());
    out.push(t.stop().take());
    out
}

/// A reply's header and its result struct's start.
fn reply(t: &mut T, method: &str, seq: i32) {
    t.i32((0x8001_0000u32 | 2) as i32).s(method).i32(seq).f(STRUCT, 0);
}

fn frame(body: &[u8]) -> Vec<u8> {
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend(body);
    out
}

fn auth() -> Vec<u8> {
    let mut t = T::default();
    reply(&mut t, "authenticate", 1);
    t.f(I32, 1).i32(0).f(I64, 3).i64(42).f(I32, 4).i32(3600).f(STRING, 5).s("Europe/Paris").stop().stop();
    t.take()
}

/// The reply to the first execute: three columns, a row per value, each
/// value beside two others.
fn result() -> Vec<u8> {
    let vals = values();
    let mut t = T::default();
    reply(&mut t, "execute", 2);
    t.f(I32, 1).i32(0).f(I64, 2).i64(1234);
    t.f(STRUCT, 3).f(LIST, 1).list(STRING, 3).s("a").s("b").s("c");
    t.f(LIST, 2).list(STRUCT, vals.len() as i32);
    for i in 0..vals.len() {
        t.f(LIST, 1).list(STRUCT, 3);
        t.raw(&vals[i]).raw(&vals[(i + 1) % vals.len()]).raw(&vals[(i + 7) % vals.len()]);
        t.stop();
    }
    t.stop();
    t.f(STRING, 4).s("sp").f(STRING, 7).s("comment").stop().stop();
    t.take()
}

/// Serves `frames` in turn, each after reading a request, then hangs up.
fn serve(frames: Vec<Vec<u8>>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut sock, _)) = l.accept() else { return };
        sock.set_read_timeout(Some(StdDuration::from_secs(5))).unwrap();
        for f in frames {
            let mut h = [0u8; 4];
            if sock.read_exact(&mut h).is_err() {
                return;
            }
            let mut body = vec![0; u32::from_be_bytes(h) as usize];
            if sock.read_exact(&mut body).is_err() || sock.write_all(&f).is_err() {
                return;
            }
        }
        let _ = sock.shutdown(std::net::Shutdown::Write);
        let mut sink = [0u8; 4096];
        while let Ok(1..) = sock.read(&mut sink) {}
    });
    port
}

fn config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .connect_timeout(Some(StdDuration::from_secs(2)))
        .io_timeout(Some(StdDuration::from_secs(2)));
    cfg
}

fn poke(r: &Row<'_>) {
    let _ = format!("{r:?}");
    for i in 0..r.len() + 1 {
        let _ = r.get::<Value, _>(i).map(|v| format!("{v:?}"));
        let _ = r.get::<i64, _>(i);
        let _ = r.get::<i8, _>(i);
        let _ = r.get::<u64, _>(i);
        let _ = r.get::<f64, _>(i);
        let _ = r.get::<f32, _>(i);
        let _ = r.get::<bool, _>(i);
        let _ = r.get::<&str, _>(i);
        let _ = r.get::<String, _>(i);
        let _ = r.get::<Vec<i64>, _>(i);
        let _ = r.get::<Vec<Value>, _>(i);
        let _ = r.get::<HashMap<String, Value>, _>(i);
        let _ = r.get::<Option<String>, _>(i);
        let _ = r.get::<Date, _>(i);
        let _ = r.get::<Time, _>(i);
        let _ = r.get::<DateTime, _>(i).map(|d| d.to_system_time());
        let _ = r.get::<std::time::SystemTime, _>(i);
        let _ = r.get::<Duration, _>(i);
        if let Ok(v) = r.get::<Vertex, _>(i) {
            let _ = v.id();
            for t in v.tags() {
                let _ = t.map(|t| (t.name, t.props.get::<i64>("k"), format!("{:?}", t.props)));
            }
            let _ = v.tag("person");
        }
        if let Ok(e) = r.get::<Edge, _>(i) {
            let _ = (e.src(), e.dst(), e.props.get::<&str>("name"));
        }
        if let Ok(p) = r.get::<Path, _>(i) {
            let _ = p.src.id();
            for s in p.steps() {
                let _ = s.map(|s| (s.dst.id().is_ok(), s.props.value("k").is_ok()));
            }
        }
        if let Ok(m) = r.get::<Map, _>(i) {
            for e in m.iter() {
                let _ = e.map(|(k, v)| format!("{k:?}{v:?}"));
            }
        }
        if let Ok(l) = r.get::<List, _>(i) {
            for e in l.iter() {
                let _ = e.map(|v| format!("{v:?}"));
            }
        }
        if let Ok(d) = r.get::<DataSet, _>(i) {
            let _ = d.columns().count();
            for row in d.rows() {
                let _ = row.map(|l| l.iter().count());
            }
        }
        if let Ok(g) = r.get::<Geography, _>(i) {
            match g {
                Geography::Point(_) => {}
                Geography::LineString(l) => {
                    let _ = l.iter().count();
                }
                Geography::Polygon(rings) => {
                    for ring in rings.iter() {
                        let _ = ring.map(|r| r.iter().count());
                    }
                }
            }
        }
    }
}

fn exercise(port: u16) {
    let Ok(mut c) = Conn::connect_config(&config(port)) else { return };
    if let Ok(rs) = c.execute("YIELD 1", &()) {
        let _ = (rs.columns().iter().count(), rs.latency(), rs.space(), rs.warning(), format!("{rs:?}"));
        for r in rs.rows() {
            poke(&r);
        }
        let _ = rs.row(rs.len());
    }
    let _ = c.execute("YIELD 1", &());
    let _ = c.ping();
    let _ = c.check_conn();
}

#[test]
fn the_unbroken_script_reads() {
    let port = serve(vec![frame(&auth()), frame(&result())]);
    let mut c = Conn::connect_config(&config(port)).unwrap();
    assert_eq!(c.session_id(), 42);
    assert_eq!(c.time_zone(), ("Europe/Paris", 3600));
    let rs = c.execute("YIELD 1", &()).unwrap();
    assert_eq!(rs.len(), values().len());
    assert_eq!(rs.space(), "sp");
    assert_eq!(rs.latency(), StdDuration::from_micros(1234));
    for r in rs.rows() {
        poke(&r);
    }
    let r = |i: usize| rs.row(i).unwrap();
    assert_eq!(r(3).get::<i64, _>("a").unwrap(), -42);
    assert_eq!(r(5).get::<&str, _>(0).unwrap(), "héllo");
    let v: Vertex = r(9).get(0).unwrap();
    assert_eq!(v.tag("person").unwrap().unwrap().props.get::<&str>("name").unwrap(), "Ada");
    let e: Edge = r(10).get(0).unwrap();
    assert_eq!((e.name, e.ranking, e.edge_type), ("knows", 9, 5));
    let p: Path = r(11).get(0).unwrap();
    assert_eq!(p.steps().count(), 2);
    match r(18).get(0).unwrap() {
        Geography::Polygon(rings) => assert_eq!(rings.iter().next().unwrap().unwrap().len(), 3),
        g => panic!("{g:?}"),
    }
    assert!(r(20).value(0).unwrap().is_null());
    assert!(r(21).value(0).unwrap().is_null());
    let d: Duration = r(19).get(0).unwrap();
    assert_eq!((d.seconds, d.microseconds, d.months), (3, 4, 12));
    assert_eq!(c.space(), "sp");
}

#[test]
fn broken_results_are_refused() {
    let mut rng = Rng(0x5eed_1234_abcd_0001);
    let start = Instant::now();
    let good = result();
    for _ in 0..600 {
        let broken = mutate(&mut rng, good.clone());
        // Framed as it is, or with its first length kept.
        let f = if rng.below(4) == 0 {
            let mut f = frame(&good);
            f.truncate(4);
            f.extend(&broken);
            f
        } else {
            frame(&broken)
        };
        exercise(serve(vec![frame(&auth()), f]));
    }
    assert!(start.elapsed() < StdDuration::from_secs(120));
}

#[test]
fn every_truncation_is_refused() {
    let full = [frame(&auth()), frame(&result())].concat();
    let split = frame(&auth()).len();
    for cut in (0..full.len()).step_by(7) {
        let frames = if cut <= split {
            vec![full[..cut].to_vec()]
        } else {
            vec![full[..split].to_vec(), full[split..cut].to_vec()]
        };
        exercise(serve(frames));
    }
}

#[test]
fn broken_logins_are_refused() {
    let mut rng = Rng(0x0bad_cafe_0000_0042);
    for _ in 0..200 {
        exercise(serve(vec![frame(&mutate(&mut rng, auth())), frame(&result())]));
    }
    // A refused login, an exception, a reply to another call.
    let mut t = T::default();
    reply(&mut t, "authenticate", 1);
    t.f(I32, 1).i32(-1001).f(STRING, 2).s("Bad username/password").stop().stop();
    let e = Conn::connect_config(&config(serve(vec![frame(&t.take())]))).unwrap_err();
    assert_eq!(e.code(), Some(dbio_nebula::code::BAD_USERNAME_PASSWORD));
    t.i32((0x8001_0000u32 | 3) as i32).s("authenticate").i32(1).f(STRING, 1).s("unknown method").f(I32, 2).i32(1);
    t.stop();
    let e = Conn::connect_config(&config(serve(vec![frame(&t.take())]))).unwrap_err();
    assert!(matches!(e, Error::Application(ref m) if &**m == "unknown method"), "{e:?}");
    reply(&mut t, "authenticate", 7);
    t.f(I32, 1).i32(0).f(I64, 3).i64(1).stop().stop();
    let e = Conn::connect_config(&config(serve(vec![frame(&t.take())]))).unwrap_err();
    assert!(matches!(e, Error::Protocol(_)), "{e:?}");
    reply(&mut t, "authenticate", 1);
    t.f(I32, 1).i32(0).stop().stop();
    let e = Conn::connect_config(&config(serve(vec![frame(&t.take())]))).unwrap_err();
    assert!(matches!(e, Error::Protocol(_)), "{e:?}");
    // Compact protocol, or HTTP.
    for junk in [&[0x82u8, 0x21, 0x01][..], b"HTTP/1.1 400 Bad Request\r\n\r\n"] {
        let e = Conn::connect_config(&config(serve(vec![frame(junk)]))).unwrap_err();
        assert!(matches!(e, Error::Protocol(_)), "{e:?}");
    }
}

/// A result whose only value is `v`, and its frame.
fn one_value(v: &[u8]) -> Vec<u8> {
    let mut t = T::default();
    reply(&mut t, "execute", 2);
    t.f(I32, 1).i32(0).f(STRUCT, 3).f(LIST, 1).list(STRING, 1).s("a");
    t.f(LIST, 2).list(STRUCT, 1).f(LIST, 1).list(STRUCT, 1).raw(v).stop().stop().stop().stop();
    frame(&t.take())
}

#[test]
fn hostile_sizes_are_refused() {
    // Values nested past any sense: lists in lists, 10 000 deep.
    let mut deep = Vec::new();
    for _ in 0..10_000 {
        deep.extend([STRUCT, 0, 12, LIST, 0, 1, STRUCT, 0, 0, 0, 1]);
    }
    deep.extend(v_int(1));
    let huge_count = [&[STRUCT, 0, 12, LIST, 0, 1, STRUCT, 0x7f, 0xff, 0xff, 0xff][..], &v_int(1)].concat();
    let huge_map = [STRUCT, 0, 13, MAP, 0, 1, STRING, STRUCT, 0xff, 0xff, 0xff, 0xff, 0, 0].to_vec();
    let huge_str = [STRING, 0, 5, 0x7f, 0xff, 0xff, 0xff, b'a', 0].to_vec();
    let neg_str = [STRING, 0, 5, 0x80, 0, 0, 0, b'a', 0].to_vec();
    let unknown = [99, 0, 5, 1, 0].to_vec();
    for v in [deep, huge_count, huge_map, huge_str, neg_str, unknown] {
        let port = serve(vec![frame(&auth()), one_value(&v)]);
        let mut c = Conn::connect_config(&config(port)).unwrap();
        assert!(c.execute("YIELD 1", &()).is_err());
        assert!(c.is_closed());
    }
    // Rows of the wrong width.
    for (cols, width) in [(1, 2), (2, 1), (1, 0)] {
        let mut t = T::default();
        reply(&mut t, "execute", 2);
        t.f(I32, 1).i32(0).f(STRUCT, 3).f(LIST, 1).list(STRING, cols);
        for _ in 0..cols {
            t.s("a");
        }
        t.f(LIST, 2).list(STRUCT, 1).f(LIST, 1).list(STRUCT, width);
        for _ in 0..width {
            t.raw(&v_int(1));
        }
        t.stop().stop().stop().stop();
        let mut c = Conn::connect_config(&config(serve(vec![frame(&auth()), frame(&t.take())]))).unwrap();
        assert!(matches!(c.execute("YIELD 1", &()), Err(Error::Protocol(_))));
    }
    // A frame longer than the limit is refused before it is read.
    let mut c = Conn::connect_config(&config(serve(vec![frame(&auth()), vec![0x7f, 0xff, 0xff, 0xff]]))).unwrap();
    assert!(matches!(c.execute("YIELD 1", &()), Err(Error::Protocol(_))));
    // Bytes after the reply.
    let mut f = frame(&result());
    f.extend([0, 0, 0, 1, 0]);
    let mut c = Conn::connect_config(&config(serve(vec![frame(&auth()), f]))).unwrap();
    assert!(matches!(c.execute("YIELD 1", &()), Err(Error::Protocol(_))));
    // A reply that never ends: the I/O timeout ends the wait.
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut sock, _)) = l.accept() else { return };
        let mut h = [0u8; 4096];
        let _ = sock.read(&mut h);
        let _ = sock.write_all(&[0x00, 0xff, 0xff, 0xff]);
        for _ in 0..5000 {
            if sock.write_all(&[0; 1024]).is_err() {
                return;
            }
            std::thread::sleep(StdDuration::from_millis(1));
        }
    });
    let start = Instant::now();
    let mut cfg = config(port);
    cfg.connect_timeout(Some(StdDuration::from_millis(500)));
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(start.elapsed() < StdDuration::from_secs(5));
}

#[test]
fn a_silent_server_times_out() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let Ok((mut sock, _)) = l.accept() else { return };
        let mut h = [0u8; 4096];
        let _ = sock.read(&mut h);
        std::thread::sleep(StdDuration::from_secs(5));
    });
    let start = Instant::now();
    let mut cfg = config(port);
    cfg.connect_timeout(Some(StdDuration::from_millis(300)));
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(start.elapsed() < StdDuration::from_secs(3));
}

/// An EXPLAIN's reply: a plan of two nodes, one with a profile, a branch
/// and dependencies.
fn plan_result() -> Vec<u8> {
    let mut t = T::default();
    reply(&mut t, "execute", 2);
    t.f(I32, 1).i32(0).f(STRUCT, 6).f(LIST, 1).list(STRUCT, 2);
    t.f(STRING, 1).s("Project").f(I64, 2).i64(1).f(STRING, 3).s("__Project_1");
    t.f(LIST, 4).list(STRUCT, 1).f(STRING, 1).s("columns").f(STRING, 2).s("[\"a\"]").stop();
    t.f(LIST, 5).list(STRUCT, 1).f(I64, 1).i64(3).f(I64, 2).i64(10).f(I64, 3).i64(12);
    t.f(MAP, 4).map(STRING, STRING, 1).s("k").s("v").stop();
    t.f(STRUCT, 6).f(BOOL, 1).byte(1).f(I64, 2).i64(0).stop();
    t.f(LIST, 7).list(I64, 1).i64(0).stop();
    t.f(STRING, 1).s("Start").f(I64, 2).i64(0).f(STRING, 3).s("__Start_0").stop();
    t.f(MAP, 2).map(I64, I64, 0).f(STRING, 3).s("row").f(I32, 4).i32(17).stop();
    t.f(STRING, 7).s("a comment").stop().stop();
    t.take()
}

fn json_result() -> Vec<u8> {
    let mut t = T::default();
    t.i32((0x8001_0000u32 | 2) as i32)
        .s("executeJson")
        .i32(2)
        .f(STRING, 0)
        .s(r#"{"results":[],"errors":[{"code":0}]}"#);
    t.stop();
    t.take()
}

#[test]
fn plans_and_json_read_and_break_safely() {
    let mut c = Conn::connect_config(&config(serve(vec![frame(&auth()), frame(&plan_result())]))).unwrap();
    let rs = c.execute("EXPLAIN YIELD 1", &()).unwrap();
    assert_eq!(rs.comment(), "a comment");
    let p = rs.plan().unwrap().unwrap();
    assert_eq!((p.format.as_str(), p.optimize_time_us, p.nodes.len()), ("row", 17, 2));
    let n = p.node(1).unwrap();
    assert_eq!((n.name.as_str(), n.branch, n.dependencies.as_slice()), ("Project", Some((true, 0)), &[0][..]));
    assert_eq!(n.profiles[0].other, [("k".to_owned(), "v".to_owned())]);
    assert_eq!(n.description[0].0, "columns");
    let mut c = Conn::connect_config(&config(serve(vec![frame(&auth()), frame(&json_result())]))).unwrap();
    assert!(c.execute_json("YIELD 1", &()).unwrap().starts_with("{\"results\""));
    let mut rng = Rng(0x009a_110f_5eed);
    for _ in 0..300 {
        let port = serve(vec![frame(&auth()), frame(&mutate(&mut rng, plan_result()))]);
        if let Ok(mut c) = Conn::connect_config(&config(port))
            && let Ok(rs) = c.execute("EXPLAIN YIELD 1", &())
        {
            let _ = (rs.plan().map(|p| format!("{p:?}")), rs.comment());
        }
        let port = serve(vec![frame(&auth()), frame(&mutate(&mut rng, json_result()))]);
        if let Ok(mut c) = Conn::connect_config(&config(port)) {
            let _ = c.execute_json("YIELD 1", &()).map(str::len);
        }
    }
}

/// A meta reply to `method`, the `seq`th call: code 0, a leader, then
/// field 3 as `body` writes it.
fn meta_reply(method: &str, seq: i32, body: impl FnOnce(&mut T)) -> Vec<u8> {
    let mut t = T::default();
    reply(&mut t, method, seq);
    t.f(I32, 1).i32(0).f(STRUCT, 2).f(STRING, 1).s("m").f(I32, 2).i32(9559).stop();
    body(&mut t);
    t.stop().stop();
    t.take()
}

/// The meta service's replies a scan begins with, its partition held by
/// `storage`.
fn meta_script(storage: u16) -> Vec<Vec<u8>> {
    let space = meta_reply("getSpace", 1, |t| {
        t.f(STRUCT, 3).f(I32, 1).i32(7).f(STRUCT, 2).f(STRING, 1).s("sp").f(I32, 2).i32(1).f(I32, 3).i32(1);
        t.f(STRUCT, 6).f(I32, 1).i32(7).f(I16, 2).i16(32).stop().stop().stop();
    });
    let tags = meta_reply("listTags", 2, |t| {
        t.f(LIST, 3).list(STRUCT, 1).f(I32, 1).i32(3).f(STRING, 2).s("person").f(I64, 3).i64(0);
        t.f(STRUCT, 4).f(LIST, 1).list(STRUCT, 1).f(STRING, 1).s("name").f(STRUCT, 2).f(I32, 1).i32(6).stop();
        t.f(BOOL, 4).byte(1).stop().f(STRUCT, 2).f(I64, 1).i64(0).stop().stop().stop();
    });
    let parts = meta_reply("getPartsAlloc", 3, |t| {
        t.f(MAP, 3).map(I32, LIST, 1).i32(1).list(STRUCT, 1).f(STRING, 1).s("127.0.0.1");
        t.f(I32, 2).i32(i32::from(storage)).stop();
    });
    vec![space, tags, parts]
}

/// A storage reply to a scan: `rows` rows of a vid and a name, and a cursor
/// if `more`.
fn scan_reply(seq: i32, rows: usize, more: bool) -> Vec<u8> {
    let mut t = T::default();
    reply(&mut t, "scanVertex", seq);
    t.f(STRUCT, 1).f(LIST, 1).list(STRUCT, 0).f(I64, 2).i64(5).stop();
    t.f(STRUCT, 2).f(LIST, 1).list(STRING, 2).s("_vid").s("person.name");
    t.f(LIST, 2).list(STRUCT, rows as i32);
    for i in 0..rows {
        t.f(LIST, 1).list(STRUCT, 2).raw(&v_str(&format!("v{i}"))).raw(&v_str("n")).stop();
    }
    t.stop();
    t.f(MAP, 3).map(I32, STRUCT, 1).i32(1);
    if more {
        t.f(STRING, 1).s("cursor");
    }
    t.stop().stop().stop();
    t.take()
}

fn scan_all(meta: u16) -> Option<u64> {
    let mut m = dbio_nebula::Meta::connect_config(&config(meta)).ok()?;
    let mut s = m.scan_vertices("sp", "person", dbio_nebula::ScanOptions::new()).ok()?;
    for _ in 0..10 {
        match s.next() {
            Ok(Some(p)) => {
                for r in p.rows() {
                    poke(&r);
                }
            }
            _ => break,
        }
    }
    Some(s.rows())
}

#[test]
fn meta_and_scans_read_and_break_safely() {
    let storage = serve(vec![frame(&scan_reply(1, 3, true)), frame(&scan_reply(2, 2, false))]);
    let meta = serve(meta_script(storage).iter().map(|f| frame(f)).collect());
    assert_eq!(scan_all(meta), Some(5));
    let mut rng = Rng(0x3e7a_5ca9);
    for round in 0..400 {
        let mut script = meta_script(0);
        let mut scans = [scan_reply(1, 3, true), scan_reply(2, 2, false)];
        // Breaks one reply: a meta one, or a storage one.
        let k = round % 5;
        if k < 3 {
            script[k] = mutate(&mut rng, script[k].clone());
        } else {
            scans[k - 3] = mutate(&mut rng, scans[k - 3].clone());
        }
        let storage = serve(scans.iter().map(|f| frame(f)).collect());
        if k == 2 {
            // The partition's host is the storage server's port, kept.
            script[2] = meta_script(storage).remove(2);
            script[2] = mutate(&mut rng, script[2].clone());
        } else {
            script[2] = meta_script(storage).remove(2);
        }
        let meta = serve(script.iter().map(|f| frame(f)).collect());
        let _ = scan_all(meta);
    }
}

/// A connection that broke cannot sign out: the server would keep its
/// session for hours. The next one of the same config signs it out, before
/// it logs in, and only once.
#[test]
fn a_session_left_open_is_signed_out_by_the_next() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    // Each connection's calls: the method, and for a signout the session.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for (n, sock) in l.incoming().enumerate() {
            let (mut sock, tx) = (sock.unwrap(), tx.clone());
            std::thread::spawn(move || {
                let mut calls = Vec::new();
                let mut h = [0u8; 4];
                while sock.read_exact(&mut h).is_ok() {
                    let mut body = vec![0; u32::from_be_bytes(h) as usize];
                    sock.read_exact(&mut body).unwrap();
                    let at = 8 + body[7] as usize;
                    let name = String::from_utf8_lossy(&body[8..at]).into_owned();
                    let seq = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    if name == "signout" {
                        let id = i64::from_be_bytes(body[at + 7..at + 15].try_into().unwrap());
                        calls.push(format!("signout {id}"));
                        continue;
                    }
                    let mut t = T::default();
                    reply(&mut t, &name, seq);
                    t.f(I32, 1).i32(0);
                    if name == "authenticate" {
                        t.f(I64, 3).i64(100 + n as i64);
                    }
                    t.stop().stop();
                    calls.push(name.clone());
                    // The first two hang up on their first statement.
                    if name == "execute" && n < 2 || sock.write_all(&frame(&t.take())).is_err() {
                        break;
                    }
                }
                tx.send((n, calls)).unwrap();
            });
        }
    });
    let cfg = config(port);
    let mut a = Conn::connect_config(&cfg).unwrap();
    let mut b = Conn::connect_config(&cfg.clone()).unwrap();
    assert!(a.execute("YIELD 1", &()).is_err());
    drop(a);
    assert!(b.execute("YIELD 1", &()).is_err());
    drop(b);
    for _ in 0..2 {
        let mut c = Conn::connect_config(&cfg).unwrap();
        c.execute("YIELD 1", &()).unwrap();
    }
    let mut calls: Vec<(usize, Vec<String>)> = rx.iter().take(4).collect();
    calls.sort();
    let calls: Vec<_> = calls.into_iter().map(|c| c.1).collect();
    assert_eq!(calls[0], ["authenticate", "execute"]);
    assert_eq!(calls[1], ["authenticate", "execute"]);
    assert_eq!(calls[2], ["signout 100", "signout 101", "authenticate", "execute", "signout 102"]);
    assert_eq!(calls[3], ["authenticate", "execute", "signout 103"]);
}
