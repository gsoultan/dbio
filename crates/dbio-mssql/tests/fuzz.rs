//! A fake server that answers with broken bytes: truncated, flipped,
//! shuffled and oversized packets and tokens, at login and after it.
//! Whatever it sends, the driver must return (an error or a value) and never
//! panic or hang. Needs no database.

use dbio_mssql::{Config, Conn, Encrypt};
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

/// A reply message, split into packets of at most 512 bytes.
fn packets(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let chunks: Vec<&[u8]> = if body.is_empty() { vec![&[][..]] } else { body.chunks(504).collect() };
    for (i, c) in chunks.iter().enumerate() {
        let n = c.len() + 8;
        let eom = if i + 1 == chunks.len() { 1 } else { 0 };
        out.extend_from_slice(&[4, eom, (n >> 8) as u8, n as u8, 0, 0, i as u8 + 1, 0]);
        out.extend_from_slice(c);
    }
    out
}

fn utf16(out: &mut Vec<u8>, s: &str) {
    for u in s.encode_utf16() {
        out.extend_from_slice(&u.to_le_bytes());
    }
}

fn b_varchar(out: &mut Vec<u8>, s: &str) {
    out.push(s.encode_utf16().count() as u8);
    utf16(out, s);
}

fn done(out: &mut Vec<u8>, token: u8, status: u16, count: u64) {
    out.push(token);
    out.extend_from_slice(&status.to_le_bytes());
    out.extend_from_slice(&[0xc1, 0]);
    out.extend_from_slice(&count.to_le_bytes());
}

fn prelogin_reply() -> Vec<u8> {
    // VERSION and ENCRYPTION (not supported), then their data.
    let mut b = vec![0, 0, 11, 0, 6, 1, 0, 17, 0, 1, 0xff];
    b.extend_from_slice(&[16, 0, 0x10, 0x27, 0, 0, 2]);
    packets(&b)
}

fn login_reply() -> Vec<u8> {
    let mut b = Vec::new();
    // ENVCHANGE: database, packet size.
    let mut env = vec![1];
    b_varchar(&mut env, "fuzz");
    b_varchar(&mut env, "master");
    b.push(0xe3);
    b.extend_from_slice(&(env.len() as u16).to_le_bytes());
    b.extend_from_slice(&env);
    let mut env = vec![4];
    b_varchar(&mut env, "4096");
    b_varchar(&mut env, "4096");
    b.push(0xe3);
    b.extend_from_slice(&(env.len() as u16).to_le_bytes());
    b.extend_from_slice(&env);
    // LOGINACK.
    let mut ack = vec![1, 0x74, 0, 0, 4];
    b_varchar(&mut ack, "Fuzz Server");
    ack.extend_from_slice(&[16, 0, 0x10, 0x27]);
    b.push(0xad);
    b.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    b.extend_from_slice(&ack);
    done(&mut b, 0xfd, 0, 0);
    packets(&b)
}

/// A result of three columns, an int, an nvarchar and an nvarchar(max),
/// in ROW and NBCROW tokens, a handle for `sp_prepexec`, and the end.
fn result(rpc: bool) -> Vec<u8> {
    let mut b = vec![0x81, 3, 0];
    // int that may be NULL.
    b.extend_from_slice(&[0, 0, 0, 0, 1, 0, 0x26, 8]);
    b_varchar(&mut b, "x");
    // nvarchar(50).
    b.extend_from_slice(&[0, 0, 0, 0, 1, 0, 0xe7, 100, 0, 9, 4, 0xd0, 0, 0x34]);
    b_varchar(&mut b, "s");
    // nvarchar(max).
    b.extend_from_slice(&[0, 0, 0, 0, 1, 0, 0xe7, 0xff, 0xff, 9, 4, 0xd0, 0, 0x34]);
    b_varchar(&mut b, "m");
    for i in 0..3i64 {
        b.push(0xd1);
        b.push(8);
        b.extend_from_slice(&i.to_le_bytes());
        let mut s = Vec::new();
        utf16(&mut s, "héllo");
        b.extend_from_slice(&(s.len() as u16).to_le_bytes());
        b.extend_from_slice(&s);
        b.extend_from_slice(&(s.len() as u64).to_le_bytes());
        b.extend_from_slice(&(s.len() as u32).to_le_bytes());
        b.extend_from_slice(&s);
        b.extend_from_slice(&0u32.to_le_bytes());
    }
    // An NBCROW, its last two values NULL.
    b.extend_from_slice(&[0xd2, 0b110, 8]);
    b.extend_from_slice(&7i64.to_le_bytes());
    done(&mut b, if rpc { 0xff } else { 0xfd }, 0x10, 4);
    if rpc {
        // RETURNVALUE: the handle, ordinal 0.
        b.extend_from_slice(&[0xac, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0x26, 4, 4]);
        b.extend_from_slice(&1i32.to_le_bytes());
        done(&mut b, 0xfe, 0, 0);
    }
    packets(&b)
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
                // A length made huge.
                let n: [u8; 4] =
                    [[0xff, 0xff, 0xff, 0xff], [0xfe, 0xff, 0xff, 0x7f], [0, 0, 0, 0x40], [0, 0, 0, 0]][rng.below(4)];
                if at + 4 <= v.len() {
                    v[at..at + 4].copy_from_slice(&n);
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

/// The packet type of the request the client sent, `None` once it is gone.
fn request(s: &mut TcpStream) -> Option<u8> {
    let mut buf = vec![0u8; 1 << 16];
    s.set_read_timeout(Some(Duration::from_millis(50))).ok()?;
    match s.read(&mut buf) {
        Ok(n) if n > 0 => Some(buf[0]),
        _ => None,
    }
}

fn serve(mut s: TcpStream, seed: u64) {
    let mut rng = Rng(seed);
    let clean = std::env::var("DBIO_FUZZ_CLEAN").is_ok();
    let plan = if clean { 5 } else { rng.below(10) };
    let silent = plan == 0;
    if silent && rng.below(2) == 0 {
        std::thread::sleep(Duration::from_millis(400));
        return;
    }
    if request(&mut s).is_none() {
        return;
    }
    let pre = if plan == 1 { mutate(&mut rng, prelogin_reply()) } else { prelogin_reply() };
    if s.write_all(&pre).is_err() || request(&mut s).is_none() {
        return;
    }
    let login = if plan == 2 { mutate(&mut rng, login_reply()) } else { login_reply() };
    if s.write_all(&login).is_err() {
        return;
    }
    for _ in 0..8 {
        let Some(typ) = request(&mut s) else { return };
        if silent {
            std::thread::sleep(Duration::from_millis(400));
            return;
        }
        let reply = result(typ == 3);
        let reply = if plan >= 3 && !clean { mutate(&mut rng, reply) } else { reply };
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
        .encrypt(Encrypt::Off)
        .connect_timeout(Duration::from_millis(300))
        .io_timeout(Some(Duration::from_millis(300)));
    let c = Conn::connect_config(&cfg);
    step("connect", &c.as_ref().err());
    let Ok(mut c) = c else { return };
    let r = c.query_scalar::<i64, _>("SELECT @p1", &(1i64,));
    step("query_scalar", &r);
    if let Ok(mut rows) = c.query("SELECT @p1", &(1i64,)) {
        while let Ok(Some(r)) = rows.next() {
            let _ = r.get::<i64, _>(0);
            let _ = r.get::<&str, _>(1);
            let _ = r.get::<String, _>(2);
            let _ = r.raw(1);
        }
    }
    if let Ok(mut rows) = c.query("SELECT 1", &()) {
        while let Ok(Some(r)) = rows.next() {
            let _ = r.get::<i64, _>(0);
            let _ = r.get::<dbio_mssql::DateTime, _>(0);
            let _ = r.get::<Option<&str>, _>(2);
        }
    }
    step("rows", &());
    let r = c.execute("SELECT @p1", &(1i64,));
    step("execute", &r);
    let mut b = c.batch();
    b.add("SELECT @p1", &(2i64,)).add("SELECT 2", &());
    if let Ok(mut r) = b.send() {
        let _ = r.for_each(|_| Ok(()));
    }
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
        assert!(t.elapsed() < Duration::from_secs(4), "case {seed} took {:?}", t.elapsed());
    }
    server.join().unwrap();
}
