//! A fake node whose replies are broken: truncated, flipped, padded,
//! oversized, on another stream, an event between them, an error in their
//! place, or silent, at the handshake and after it. Whatever it sends, the
//! driver must return (an error or a value) and never panic or hang. Needs
//! no database.

use dbio_cassandra::{BatchKind, Compressor, Config, Conn, List, Map, Row, Session, Udt, Uuid};
use std::io::{Read, Write};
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
                // A length or count made huge, small or negative.
                let n = [0u32, 1, 2, 4, 0x7fff_ffff, 0xffff_ffff, 1 << 24, 0xffff][rng.below(8)];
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
                let b = v[at];
                v.insert(at, b);
            }
        }
    }
    v
}

// Body notations.
fn short(b: &mut Vec<u8>, v: u16) {
    b.extend_from_slice(&v.to_be_bytes());
}
fn int(b: &mut Vec<u8>, v: i32) {
    b.extend_from_slice(&v.to_be_bytes());
}
fn string(b: &mut Vec<u8>, s: &str) {
    short(b, s.len() as u16);
    b.extend_from_slice(s.as_bytes());
}
fn bytes(b: &mut Vec<u8>, v: &[u8]) {
    int(b, v.len() as i32);
    b.extend_from_slice(v);
}

/// The columns every result has: an int, a text, a list<int>, a
/// map<text, int>, a tuple<int, text>, a UDT and a vector<float, 2>.
fn columns(b: &mut Vec<u8>) {
    string(b, "ks");
    string(b, "t");
    let col = |b: &mut Vec<u8>, name: &str, ty: &[u8]| {
        string(b, name);
        b.extend_from_slice(ty);
    };
    col(b, "id", &[0, 9]);
    col(b, "name", &[0, 0x0d]);
    col(b, "l", &[0, 0x20, 0, 9]);
    col(b, "m", &[0, 0x21, 0, 0x0d, 0, 9]);
    col(b, "tup", &[0, 0x31, 0, 2, 0, 9, 0, 0x0d]);
    let mut udt = vec![0, 0x30];
    string(&mut udt, "ks");
    string(&mut udt, "addr");
    short(&mut udt, 2);
    string(&mut udt, "street");
    udt.extend_from_slice(&[0, 0x0d]);
    string(&mut udt, "zip");
    udt.extend_from_slice(&[0, 9]);
    col(b, "ad", &udt);
    let class = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 2)";
    let mut v = vec![0, 0];
    string(&mut v, class);
    col(b, "v", &v);
}
const NCOLS: i32 = 7;

fn rows(b: &mut Vec<u8>, n: i32) {
    int(b, n);
    for i in 0..n {
        bytes(b, &i.to_be_bytes());
        bytes(b, b"name");
        let mut l = Vec::new();
        int(&mut l, 2);
        bytes(&mut l, &1i32.to_be_bytes());
        bytes(&mut l, &2i32.to_be_bytes());
        bytes(b, &l);
        let mut m = Vec::new();
        int(&mut m, 1);
        bytes(&mut m, b"k");
        bytes(&mut m, &3i32.to_be_bytes());
        bytes(b, &m);
        let mut t = Vec::new();
        bytes(&mut t, &4i32.to_be_bytes());
        bytes(&mut t, b"four");
        bytes(b, &t);
        bytes(b, &t);
        let mut v = Vec::new();
        v.extend_from_slice(&1.5f32.to_be_bytes());
        v.extend_from_slice(&2.5f32.to_be_bytes());
        if i == 1 {
            int(b, -1);
        } else {
            bytes(b, &v);
        }
    }
}

/// A ROWS result; with `prepared`, the result an EXECUTE asked to have
/// without its metadata.
fn rows_result(more: bool, prepared: bool) -> Vec<u8> {
    let mut b = Vec::new();
    int(&mut b, 2);
    let mut flags = 0;
    if more {
        flags |= 2;
    }
    if prepared {
        flags |= 4;
    } else {
        flags |= 1;
    }
    int(&mut b, flags);
    int(&mut b, NCOLS);
    if more {
        bytes(&mut b, b"state");
    }
    if !prepared {
        columns(&mut b);
    }
    rows(&mut b, 3);
    b
}

fn prepared_result() -> Vec<u8> {
    let mut b = Vec::new();
    int(&mut b, 4);
    string(&mut b, "0123456789abcdef");
    // Markers: one int, the partition key.
    int(&mut b, 1);
    int(&mut b, 1);
    int(&mut b, 1);
    short(&mut b, 0);
    string(&mut b, "ks");
    string(&mut b, "t");
    string(&mut b, "id");
    b.extend_from_slice(&[0, 9]);
    // The result's columns.
    int(&mut b, 1);
    int(&mut b, NCOLS);
    columns(&mut b);
    b
}

fn frame(stream: i16, opcode: u8, body: &[u8]) -> Vec<u8> {
    let mut f = vec![0x84, 0];
    f.extend_from_slice(&stream.to_be_bytes());
    f.push(opcode);
    f.extend_from_slice(&(body.len() as u32).to_be_bytes());
    f.extend_from_slice(body);
    f
}

/// Reads one request: its stream, opcode and body.
fn request(s: &mut TcpStream) -> Option<(i16, u8, Vec<u8>)> {
    let mut h = [0u8; 9];
    s.read_exact(&mut h).ok()?;
    let n = u32::from_be_bytes(h[5..9].try_into().ok()?) as usize;
    let mut body = vec![0u8; n];
    s.read_exact(&mut body).ok()?;
    Some((i16::from_be_bytes([h[2], h[3]]), h[4], body))
}

fn answer(opcode: u8, body: &[u8], login: bool, rng: &mut Rng) -> (u8, Vec<u8>) {
    match opcode {
        0x05 => {
            let mut b = Vec::new();
            short(&mut b, 2);
            string(&mut b, "COMPRESSION");
            short(&mut b, 2);
            string(&mut b, "lz4");
            string(&mut b, "snappy");
            string(&mut b, "CQL_VERSION");
            short(&mut b, 1);
            string(&mut b, "3.4.7");
            (0x06, b)
        }
        0x01 if login => {
            let mut b = Vec::new();
            string(&mut b, "org.apache.cassandra.auth.PasswordAuthenticator");
            (0x03, b)
        }
        0x01 => (0x02, Vec::new()),
        0x0f => (0x10, (-1i32).to_be_bytes().to_vec()),
        0x07 if body.windows(3).any(|w| w == b"USE") => {
            let mut b = Vec::new();
            int(&mut b, 3);
            string(&mut b, "ks");
            (0x08, b)
        }
        0x07 => (0x08, rows_result(rng.below(3) == 0, false)),
        0x09 => (0x08, prepared_result()),
        0x0a => (0x08, rows_result(rng.below(3) == 0, true)),
        _ => (0x08, 1i32.to_be_bytes().to_vec()),
    }
}

fn serve(mut s: TcpStream, seed: u64, login: bool, snappy: bool) {
    let mut rng = Rng(seed);
    s.set_read_timeout(Some(Duration::from_secs(5))).ok();
    let mut started = false;
    while let Some((stream, opcode, mut body)) = request(&mut s) {
        if snappy && started {
            // Requests after STARTUP come compressed.
            let mut raw = Vec::new();
            if let Ok(n) = dbio_core::snappy::decompressed_len(&body)
                && dbio_core::snappy::decompress(&body, n, &mut raw).is_ok()
            {
                body = raw;
            }
        }
        started |= opcode == 0x01;
        let (op, reply_body) = answer(opcode, &body, login, &mut rng);
        let mut reply = frame(stream, op, &reply_body);
        if snappy && started && rng.below(4) != 0 {
            let mut z = Vec::new();
            dbio_core::snappy::compress(&reply_body, &mut z, &mut Vec::new());
            reply = frame(stream, op, &z);
            reply[1] |= 1;
        }
        match rng.below(12) {
            0 => reply = mutate(&mut rng, reply),
            1 | 2 => reply = frame(stream, op, &mutate(&mut rng, reply_body)),
            3 => reply = frame(stream + 1, op, &reply_body),
            4 => {
                // An event first, which the driver passes over.
                let mut e = frame(-1, 0x0c, b"\x00\x0dSTATUS_CHANGE");
                e.extend_from_slice(&reply);
                reply = e;
            }
            5 => {
                // An error in the reply's place, of any code.
                let mut b = Vec::new();
                let code = [0x0000, 0x1000, 0x1100, 0x1200, 0x1300, 0x1500, 0x2400, 0x2500, 0x1400, 0x7777];
                int(&mut b, code[rng.below(code.len())]);
                string(&mut b, "broken");
                b.extend((0..rng.below(24)).map(|_| rng.next() as u8));
                reply = frame(stream, 0x00, &b);
            }
            6 => {
                // Flags announcing what is not there, or compression.
                reply[1] = rng.next() as u8 & 0x0f;
            }
            7 if rng.below(4) == 0 => {
                // Silence: the driver's I/O timeout must end the wait.
                std::thread::sleep(Duration::from_millis(400));
                return;
            }
            _ => {}
        }
        if s.write_all(&reply).is_err() {
            return;
        }
    }
}

fn read_all(r: &Row<'_>) {
    let _ = format!("{r:?}");
    for c in r.columns().iter() {
        let _ = (c.name(), c.keyspace(), c.table(), c.ty().to_string(), c.ty().vector());
        for (n, t) in c.ty().fields() {
            let _ = (n, t.to_string());
        }
    }
    let _ = r.get::<i32, _>("id");
    let _ = r.get::<Option<&str>, _>(1);
    if let Ok(l) = r.get::<List<i32>, _>(2) {
        for v in l {
            let _ = v;
        }
    }
    let _ = r.get::<Vec<i64>, _>(2);
    if let Ok(m) = r.get::<Map<&str, i32>, _>(3) {
        for e in m {
            let _ = e;
        }
    }
    let _ = r.get::<(i32, &str), _>(4);
    if let Ok(u) = r.get::<Udt, _>(5) {
        let _ = u.get::<&str>("street");
        let _ = u.get::<i32>("zip");
        for f in u.fields() {
            let _ = f;
        }
    }
    let _ = r.get::<Option<Vec<f32>>, _>(6);
    let _ = r.get::<Uuid, _>(0);
    let _ = r.get::<&[u8], _>(9);
}

fn client(cfg: &Config) {
    let Ok(mut c) = Conn::connect_config(cfg) else { return };
    let _ = c.ping();
    if let Ok(mut rows) = c.query("SELECT * FROM t", &()) {
        let _ = rows.columns().len();
        while let Ok(Some(r)) = rows.next() {
            read_all(&r);
        }
    }
    if let Ok(mut rows) = c.query("SELECT * FROM t WHERE id = ?", &(1,)) {
        while let Ok(Some(r)) = rows.next() {
            read_all(&r);
        }
    }
    let _ = c.execute("UPDATE t SET name = 'x' WHERE id = ?", &(2,));
    let _ = c.query_one::<(i32, String), _>("SELECT id, name FROM t WHERE id = ?", &(3,));
    let _ = c.query_all::<(i32,), _>("SELECT id FROM t", &());
    let mut b = c.batch(BatchKind::Logged);
    b.add("INSERT INTO t (id) VALUES (?)", &(1,)).add("INSERT INTO t (id) VALUES (2)", &());
    let _ = b.send();
    let _ = c.use_keyspace("ks");
    let _ = c.for_each("SELECT * FROM t WHERE id = ?", &(4,), |r| {
        read_all(r);
        Ok(())
    });
}

fn session_client(cfg: &Config) {
    let Ok(s) = Session::connect_config(cfg) else { return };
    let _ = s.nodes();
    let _ = s.execute("UPDATE t SET name = 'x' WHERE id = ?", &(2,));
    let _ = s.query_one::<(i32, String), _>("SELECT id, name FROM t WHERE id = ?", &(3,));
    let _ = s.query_all::<(i32,), _>("SELECT id FROM t", &());
    let _ = s.for_each("SELECT * FROM t WHERE id = ?", &(4,), |r| {
        read_all(r);
        Ok(())
    });
    let _ = s.replicas("SELECT * FROM t WHERE id = ?", &(4,));
    if let Ok(id) = s.execute_traced("SELECT * FROM t", &()) {
        let _ = s.trace(id);
    }
    if let Ok(mut c) = s.conn_for("SELECT * FROM t WHERE id = ?", &(5,)) {
        let _ = c.ping();
    }
}

fn run(login: bool, compress: bool, seeds: std::ops::Range<u64>) {
    run_with(login, compress, false, seeds)
}

fn run_with(login: bool, compress: bool, session: bool, seeds: std::ops::Range<u64>) {
    for seed in seeds {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished = done.clone();
        let server = std::thread::spawn(move || {
            // A session opens a control connection, then one to probe the
            // node and one to lend: each is served, until the client ends.
            l.set_nonblocking(true).ok();
            let until = Instant::now() + Duration::from_secs(20);
            let mut served = Vec::new();
            while Instant::now() < until && served.len() < 6 && !finished.load(std::sync::atomic::Ordering::Relaxed) {
                match l.accept() {
                    Ok((s, _)) => {
                        s.set_nonblocking(false).ok();
                        let k = served.len() as u64;
                        served.push(std::thread::spawn(move || serve(s, seed * 7 + k, login, compress)));
                        if !session {
                            break;
                        }
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(5)),
                }
            }
            for t in served {
                t.join().unwrap();
            }
        });
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port)
            .io_timeout(Some(Duration::from_millis(200)))
            .connect_timeout(Some(Duration::from_secs(2)))
            .keyspace("ks")
            .page_size(3);
        if login {
            cfg.user("u").password("p");
        }
        if compress {
            cfg.compressor(Some(Compressor::Snappy));
        }
        let t = Instant::now();
        if session {
            cfg.discovery(seed % 2 == 0);
            session_client(&cfg);
        } else {
            client(&cfg);
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(t.elapsed() < Duration::from_secs(20), "seed {seed} took {:?}", t.elapsed());
        server.join().unwrap();
    }
}

#[test]
fn broken_nodes_never_panic_or_hang() {
    run(false, false, 0..400);
}

#[test]
fn broken_snappy_frames_never_panic_or_hang() {
    run(false, true, 2000..2300);
}

#[test]
fn broken_sessions_never_panic_or_hang() {
    run_with(false, false, true, 3000..3150);
    run_with(true, true, true, 4000..4060);
}

#[test]
fn broken_logins_never_panic_or_hang() {
    run(true, false, 1000..1150);
}

/// A type nested far deeper than any schema, and counts no body could
/// hold, are refused, not followed.
#[test]
fn hostile_metadata_is_refused() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut s, _) = l.accept().unwrap();
            while let Some((stream, opcode, body)) = request(&mut s) {
                let reply = match opcode {
                    0x07 if !body.windows(3).any(|w| w == b"USE") => {
                        let mut b = Vec::new();
                        int(&mut b, 2);
                        int(&mut b, 1);
                        int(&mut b, 1);
                        string(&mut b, "ks");
                        string(&mut b, "t");
                        string(&mut b, "deep");
                        for _ in 0..1_000_000 {
                            b.extend_from_slice(&[0, 0x20]);
                        }
                        b.extend_from_slice(&[0, 9]);
                        int(&mut b, 0x7fff_ffff);
                        frame(stream, 0x08, &b)
                    }
                    0x09 => {
                        let mut b = Vec::new();
                        int(&mut b, 4);
                        string(&mut b, "id");
                        int(&mut b, 0);
                        int(&mut b, 0x7fff_ffff);
                        int(&mut b, 0x7fff_ffff);
                        frame(stream, 0x08, &b)
                    }
                    op => {
                        let (o, b) = answer(op, &body, false, &mut Rng(1));
                        frame(stream, o, &b)
                    }
                };
                if s.write_all(&reply).is_err() {
                    break;
                }
            }
        }
    });
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).io_timeout(Some(Duration::from_secs(5)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(c.query("SELECT deep FROM t", &()).is_err());
    drop(c);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(c.execute("SELECT * FROM t WHERE id = ?", &(1,)).is_err());
    drop(c);
    server.join().unwrap();
}
