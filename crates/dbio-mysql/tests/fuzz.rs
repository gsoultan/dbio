//! A fake server that answers with broken bytes: truncated, flipped,
//! shuffled and oversized packets, at login and after it. Whatever it
//! sends, the driver must return (an error or a value) and never panic or
//! hang. Needs no database.

use dbio_mysql::{Config, Conn, SslMode};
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

fn packet(seq: u8, body: &[u8]) -> Vec<u8> {
    let n = body.len();
    let mut p = vec![n as u8, (n >> 8) as u8, (n >> 16) as u8, seq];
    p.extend_from_slice(body);
    p
}

fn lenenc_str(out: &mut Vec<u8>, s: &[u8]) {
    out.push(s.len() as u8);
    out.extend_from_slice(s);
}

const CAPS: u32 = 1 | 8 | 0x200 | 0x2000 | 0x8000 | 0x2_0000 | 0x8_0000 | 0x20_0000;

fn handshake() -> Vec<u8> {
    let mut b = vec![10];
    b.extend_from_slice(b"8.0.36\0");
    b.extend_from_slice(&7u32.to_le_bytes());
    b.extend_from_slice(b"abcdefgh");
    b.push(0);
    b.extend_from_slice(&(CAPS as u16).to_le_bytes());
    b.push(45);
    b.extend_from_slice(&2u16.to_le_bytes());
    b.extend_from_slice(&((CAPS >> 16) as u16).to_le_bytes());
    b.push(21);
    b.extend_from_slice(&[0; 10]);
    b.extend_from_slice(b"ijklmnopqrst\0");
    b.extend_from_slice(b"mysql_native_password\0");
    packet(0, &b)
}

fn ok(seq: u8) -> Vec<u8> {
    packet(seq, &[0, 0, 0, 2, 0, 0, 0])
}

fn eof(seq: u8) -> Vec<u8> {
    packet(seq, &[0xfe, 0, 0, 2, 0])
}

fn column_def(seq: u8) -> Vec<u8> {
    let mut c = Vec::new();
    for s in [&b"def"[..], b"", b"", b"", b"x", b""] {
        lenenc_str(&mut c, s);
    }
    c.push(0x0c);
    c.extend_from_slice(&63u16.to_le_bytes());
    c.extend_from_slice(&20u32.to_le_bytes());
    c.push(0x08); // LONGLONG
    c.extend_from_slice(&0u16.to_le_bytes());
    c.push(0);
    c.extend_from_slice(&[0, 0]);
    packet(seq, &c)
}

/// The reply to COM_STMT_PREPARE of `SELECT ?`: one parameter, one column.
fn prepare_reply() -> Vec<u8> {
    let mut v = packet(1, &[0, 1, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0]);
    v.extend(column_def(2));
    v.extend(eof(3));
    v.extend(column_def(4));
    v.extend(eof(5));
    v
}

/// One column, then rows: binary when `binary`, else text.
fn result_set(binary: bool) -> Vec<u8> {
    let mut v = packet(1, &[1]);
    v.extend(column_def(2));
    v.extend(eof(3));
    let mut seq = 4;
    for i in 0..3i64 {
        let row = if binary {
            let mut r = vec![0, 0];
            r.extend_from_slice(&i.to_le_bytes());
            r
        } else {
            let mut r = Vec::new();
            lenenc_str(&mut r, i.to_string().as_bytes());
            r
        };
        v.extend(packet(seq, &row));
        seq += 1;
    }
    v.extend(eof(seq));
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
                // A length field made huge: the 16 MiB split marker, or near it.
                let n: [u8; 3] = [[0xff, 0xff, 0xff], [0xfe, 0xff, 0xff], [0, 0, 0x40], [0, 0, 0]][rng.below(4)];
                if at + 3 <= v.len() {
                    v[at..at + 3].copy_from_slice(&n);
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

/// The command bytes of the packets the client sent, `None` once it is gone.
fn commands(s: &mut TcpStream) -> Option<Vec<u8>> {
    let mut buf = [0u8; 8192];
    s.set_read_timeout(Some(Duration::from_millis(50))).ok()?;
    let n = match s.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return None,
    };
    let mut cmds = Vec::new();
    let mut at = 0;
    while at + 4 < n {
        let len = buf[at] as usize | (buf[at + 1] as usize) << 8 | (buf[at + 2] as usize) << 16;
        cmds.push(buf[at + 4]);
        at += 4 + len;
    }
    Some(cmds)
}

fn serve(mut s: TcpStream, seed: u64) {
    let mut rng = Rng(seed);
    let plan = if std::env::var("DBIO_FUZZ_CLEAN").is_ok() { 5 } else { rng.below(10) };
    let clean = std::env::var("DBIO_FUZZ_CLEAN").is_ok();
    let silent = plan == 0;
    if silent && rng.below(2) == 0 {
        std::thread::sleep(Duration::from_millis(400));
        return;
    }
    let hs = if plan == 1 { mutate(&mut rng, handshake()) } else { handshake() };
    if s.write_all(&hs).is_err() || commands(&mut s).is_none() {
        return;
    }
    let login_ok = if plan == 1 { mutate(&mut rng, ok(2)) } else { ok(2) };
    if s.write_all(&login_ok).is_err() {
        return;
    }
    for _ in 0..8 {
        let Some(cmds) = commands(&mut s) else { return };
        if silent {
            std::thread::sleep(Duration::from_millis(400));
            return;
        }
        let mut reply = Vec::new();
        for c in cmds {
            match c {
                0x16 => reply.extend(prepare_reply()),
                0x17 => reply.extend(result_set(true)),
                0x03 => reply.extend(result_set(false)),
                0x19 => {} // COM_STMT_CLOSE has no reply
                _ => reply.extend(ok(1)),
            }
        }
        let reply = if plan >= 2 && !clean { mutate(&mut rng, reply) } else { reply };
        if s.write_all(&reply).is_err() {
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
        .password("pw")
        .database("fuzz")
        .ssl_mode(SslMode::Disabled)
        .connect_timeout(Duration::from_millis(300))
        .io_timeout(Some(Duration::from_millis(300)));
    let c = Conn::connect_config(&cfg);
    step("connect", &c.as_ref().err());
    let Ok(mut c) = c else { return };
    let r = c.query_scalar::<i64, _, _>("SELECT ?", &(1i64,));
    step("query_scalar", &r);
    if let Ok(mut rows) = c.query("SELECT ?", &(1i64,)) {
        while let Ok(Some(r)) = rows.next() {
            let _ = r.get::<i64, _>(0);
            let _ = r.get::<&str, _>(0);
            let _ = r.raw(0);
        }
    }
    if let Ok(mut rows) = c.query("SELECT 1", &()) {
        while let Ok(Some(r)) = rows.next() {
            let _ = r.get::<i64, _>(0);
            let _ = r.get::<dbio_mysql::DateTime, _>(0);
        }
    }
    step("rows", &());
    let r = c.execute("SELECT ?", &(1i64,));
    step("execute", &r);
    let r = c.ping();
    step("ping", &r);
}

#[test]
fn broken_servers_never_panic_or_hang() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(600);
    let only: Option<u64> = std::env::var("DBIO_FUZZ_ONLY").ok().and_then(|v| v.parse().ok());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for seed in 1..=cases {
            let Ok((s, _)) = listener.accept() else { return };
            serve(s, seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        }
    });
    for seed in 1..=cases {
        if only.is_some_and(|o| o != seed) {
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
