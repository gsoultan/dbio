//! A fake server that answers with broken bytes: truncated, flipped,
//! shuffled and oversized messages, at login and after it. Whatever it
//! sends, the driver must return (an error or a value) and never panic or
//! hang. Needs no database.

use dbio_postgres::{Config, Conn, SslMode};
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

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn login() -> Vec<u8> {
    let mut v = msg(b'R', &0i32.to_be_bytes());
    v.extend(msg(b'S', b"server_version\x0016.0\x00"));
    v.extend(msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    v.extend(msg(b'Z', b"I"));
    v
}

/// The replies to describing and then running `SELECT $1::int4`, one int4
/// column, in binary.
fn query_reply() -> Vec<u8> {
    let mut v = msg(b'1', &[]);
    v.extend(msg(b't', &[0, 1, 0, 0, 0, 23]));
    let mut field = b"x\0".to_vec();
    field.extend_from_slice(&0i32.to_be_bytes()); // table
    field.extend_from_slice(&0i16.to_be_bytes()); // attribute
    field.extend_from_slice(&23i32.to_be_bytes()); // int4
    field.extend_from_slice(&4i16.to_be_bytes());
    field.extend_from_slice(&(-1i32).to_be_bytes());
    field.extend_from_slice(&0i16.to_be_bytes());
    let mut row_desc = 1i16.to_be_bytes().to_vec();
    row_desc.extend(field);
    v.extend(msg(b'T', &row_desc));
    v.extend(msg(b'Z', b"I"));
    v.extend(msg(b'2', &[]));
    for i in 0..3i32 {
        let mut row = 1i16.to_be_bytes().to_vec();
        row.extend_from_slice(&4i32.to_be_bytes());
        row.extend_from_slice(&i.to_be_bytes());
        v.extend(msg(b'D', &row));
    }
    v.extend(msg(b'C', b"SELECT 3\0"));
    v.extend(msg(b'Z', b"I"));
    v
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
                // A length field made huge or negative.
                let n = [i32::MAX, -1, 0, 3, 0x4000_0000][rng.below(5)];
                if at + 5 <= v.len() {
                    v[at + 1..at + 5].copy_from_slice(&n.to_be_bytes());
                }
            }
            5 => {
                let end = (at + rng.below(32)).min(v.len());
                v.drain(at..end);
            }
            _ => {
                let b = rng.below(v.len());
                v.swap(at, b);
            }
        }
    }
    v
}

/// Reads what the client sent, without waiting long for more.
fn drain(s: &mut TcpStream) -> bool {
    let mut buf = [0u8; 4096];
    // macOS refuses the option, with EINVAL, on a socket the client has
    // already closed: nothing more to read then.
    if s.set_read_timeout(Some(Duration::from_millis(50))).is_err() {
        return false;
    }
    matches!(s.read(&mut buf), Ok(n) if n > 0)
}

/// Serves one connection: login, then the query replies, each mutated per
/// the case's plan; silent cases send nothing more and hold the socket.
fn serve(mut s: TcpStream, seed: u64) {
    let mut rng = Rng(seed);
    let plan = rng.below(10);
    if !drain(&mut s) {
        return;
    }
    let silent = plan == 0;
    let login = if plan == 1 { mutate(&mut rng, login()) } else { login() };
    if silent && rng.below(2) == 0 {
        std::thread::sleep(Duration::from_millis(400));
        return;
    }
    let _ = s.write_all(&login);
    for _ in 0..4 {
        if !drain(&mut s) {
            break;
        }
        if silent {
            std::thread::sleep(Duration::from_millis(400));
            return;
        }
        let r = if plan >= 2 { mutate(&mut rng, query_reply()) } else { query_reply() };
        if s.write_all(&r).is_err() {
            return;
        }
    }
}

fn client(port: u16) {
    let dbg = std::env::var("DBIO_FUZZ_DEBUG").is_ok();
    let t = Instant::now();
    let step = |what: &str, r: &dyn std::fmt::Debug| {
        if dbg {
            eprintln!("{:>8.1?} {what}: {r:?}", t.elapsed());
        }
    };
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .user("fuzz")
        .dbname("fuzz")
        .ssl_mode(SslMode::Disable)
        .connect_timeout(Duration::from_millis(300))
        .io_timeout(Some(Duration::from_millis(300)));
    let c = Conn::connect_config(&cfg);
    step("connect", &c.as_ref().err());
    let Ok(mut c) = c else { return };
    let r = c.query_scalar::<i32, _, _>("SELECT $1::int4", &(1i32,));
    step("query_scalar", &r);
    if let Ok(mut rows) = c.query("SELECT $1::int4", &(1i32,)) {
        while let Ok(Some(r)) = rows.next() {
            let _ = r.get::<i32, _>(0);
            let _ = r.get::<&str, _>(0);
            let _ = r.raw(0);
        }
    }
    step("rows", &());
    let r = c.execute("SELECT $1::int4", &(1i32,));
    step("execute", &r);
    let r = c.ping();
    step("ping", &r);
}

#[test]
fn broken_servers_never_panic_or_hang() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(600);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for seed in 1..=cases {
            let Ok((s, _)) = listener.accept() else { return };
            serve(s, seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        }
    });
    let only: Option<u64> = std::env::var("DBIO_FUZZ_ONLY").ok().and_then(|v| v.parse().ok());
    for seed in 1..=cases {
        if only.is_some_and(|o| o != seed) {
            // Let the server pass this case.
            drop(TcpStream::connect(("127.0.0.1", port)));
            continue;
        }
        let t = Instant::now();
        client(port);
        // Each wait is bounded by the 300 ms timeouts, a few of them in a row.
        assert!(t.elapsed() < Duration::from_secs(3), "case {seed} took {:?}", t.elapsed());
    }
    server.join().unwrap();
}
