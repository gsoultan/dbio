//! A fake server that replays a real session's replies with broken bytes:
//! truncated, flipped, shuffled and oversized packets and messages, at
//! logon and after it. Whatever it sends, the driver must return (an error
//! or a value) and never panic or hang. Needs no database.
//!
//! The replies were recorded from Oracle Database 23 Free with
//! `DBIO_FUZZ_RECORD=1 ORACLE_URL=oracle://dbio:pass@host/FREEPDB1 cargo
//! test --test fuzz record`, which runs the same client through a proxy and
//! writes `tests/data/session.bin`: each reply as a 4-byte big-endian
//! length and its bytes.

use dbio_oracle::{Config, Conn, Timestamp};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SESSION: &[u8] = include_bytes!("data/session.bin");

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

fn replies() -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut b = SESSION;
    while b.len() >= 4 {
        let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
        out.push(b[4..4 + n].to_vec());
        b = &b[4 + n..];
    }
    out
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
                    [[0xff, 0xff, 0xff, 0xff], [0xfe, 0xff, 0xff, 0x7f], [0, 0, 0, 0x40], [4, 0xff, 0xff, 0xff]]
                        [rng.below(4)];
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

/// Reads what the client sends until it pauses; `false` once it is gone.
fn request(s: &mut TcpStream) -> bool {
    let mut buf = vec![0u8; 1 << 16];
    let mut got = false;
    let mut wait = Duration::from_millis(300);
    loop {
        if s.set_read_timeout(Some(wait)).is_err() {
            return false;
        }
        match s.read(&mut buf) {
            Ok(0) => return false,
            Ok(_) => {
                got = true;
                wait = Duration::from_millis(5);
            }
            Err(_) => return got,
        }
    }
}

fn serve(mut s: TcpStream, seed: u64, replies: &[Vec<u8>]) {
    let mut rng = Rng(seed);
    let clean = std::env::var("DBIO_FUZZ_CLEAN").is_ok();
    // Which reply is broken, how many after it too, or none at all.
    let target = if clean { usize::MAX } else { rng.below(replies.len() + 1) };
    let spread = rng.below(3);
    let silent = !clean && rng.below(12) == 0;
    for (i, reply) in replies.iter().enumerate() {
        if !request(&mut s) {
            return;
        }
        if silent && i == target {
            std::thread::sleep(Duration::from_millis(400));
            return;
        }
        let reply = if i >= target && i <= target.saturating_add(spread) {
            mutate(&mut rng, reply.clone())
        } else {
            reply.clone()
        };
        if s.write_all(&reply).is_err() {
            return;
        }
    }
    // Whatever else the client asks is answered with nothing but noise.
    while request(&mut s) {
        let junk: Vec<u8> = (0..rng.below(64)).map(|_| rng.next() as u8).collect();
        if s.write_all(&junk).is_err() {
            return;
        }
    }
}

fn config(host: &str, port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host(host, port)
        .service("FREEPDB1")
        .user("dbio")
        .password("pass")
        .prefetch_rows(3)
        .connect_timeout(Duration::from_millis(500))
        .io_timeout(Some(Duration::from_millis(500)));
    cfg
}

/// The session: every kind of reply the driver reads. `ddl` runs what
/// another session does meanwhile, which a replay does not need.
fn client(cfg: &Config, mut ddl: impl FnMut(&str)) {
    let dbg = std::env::var("DBIO_FUZZ_DEBUG").is_ok();
    let t = Instant::now();
    let step = |what: &str, r: &dyn std::fmt::Debug| {
        if dbg {
            eprintln!("{:>8.1?} {what}: {r:?}", t.elapsed());
        }
    };
    let c = Conn::connect_config(cfg);
    step("connect", &c.as_ref().err());
    let Ok(mut c) = c else { return };
    for _ in 0..2 {
        let r = c.query_scalar::<i64, _>("SELECT :1 + 1 FROM dual", &(1i64,));
        step("query_scalar", &r);
    }
    for _ in 0..2 {
        if let Ok(mut rows) = c.query(
            "SELECT level, 'same', 'n' || level, SYSTIMESTAMP, 1.5, ROWID FROM dual CONNECT BY level <= :1",
            &(8i32,),
        ) {
            while let Ok(Some(r)) = rows.next() {
                let _ = r.get::<i64, _>(0);
                let _ = r.get::<&str, _>(1);
                let _ = r.get::<String, _>(2);
                let _ = r.get::<Timestamp, _>(3);
                let _ = r.get::<dbio_oracle::TimestampTz, _>(3);
                let _ = r.get::<f64, _>(4);
                let _ = r.get::<dbio_oracle::Number, _>(4);
                let _ = r.get::<&str, _>(5);
                let _ = r.raw(1);
            }
        }
        step("rows", &());
    }
    for _ in 0..2 {
        let r = c.query_all::<(Option<String>, Option<Vec<u8>>), _>(
            "SELECT TO_CLOB(RPAD('c', 100, 'c')), TO_BLOB(HEXTORAW('ABCD')) FROM dual CONNECT BY level <= 4",
            &(),
        );
        step("lobs", &r.map(|v| v.len()));
    }
    {
        let r = c.query("SELECT level FROM dual CONNECT BY level <= 50", &()).map(|mut rows| rows.next().is_ok());
        step("dropped rows", &r);
    }
    let r = c.execute("BEGIN NULL; END;", &());
    step("plsql", &r);
    let r = c.execute("SELECT x FROM no_such_table_dbio_fuzz", &());
    step("error", &r);
    if let Ok(mut tx) = c.transaction() {
        let r = tx.execute("SELECT 1 FROM dual", &());
        step("tx", &r);
        if let Ok(sp) = tx.savepoint() {
            let _ = sp.rollback();
        }
        let _ = tx.rollback();
    }
    // A cached query the server parses again: its reply is called off.
    for sql in
        ["CREATE TABLE dbio_fuzz AS SELECT 1 id, TO_BLOB('00FF') b FROM dual", "ALTER TABLE dbio_fuzz ADD x NUMBER"]
    {
        ddl(sql);
        let r = c.query_all::<(i64, Vec<u8>), _>("SELECT id, b FROM dbio_fuzz", &());
        step("parsed again", &r);
    }
    ddl("DROP TABLE dbio_fuzz PURGE");
    let r = c.ping();
    step("ping", &r);
    let r = c.close();
    step("close", &r);
}

#[test]
fn broken_servers_never_panic_or_hang() {
    let replies = replies();
    assert!(replies.len() > 10);
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(600);
    let only: Option<u64> = std::env::var("DBIO_FUZZ_ONLY").ok().and_then(|v| v.parse().ok());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for seed in 1..=cases {
            let Ok((s, _)) = listener.accept() else { return };
            serve(s, seed.wrapping_mul(0x9e37_79b9_7f4a_7c15), &replies);
        }
    });
    let cfg = config("127.0.0.1", port);
    for seed in 1..=cases {
        if only.is_some_and(|o| o != seed) {
            drop(TcpStream::connect(("127.0.0.1", port)));
            continue;
        }
        let t = Instant::now();
        client(&cfg, |_| {});
        // Each wait is bounded by the 500 ms timeouts, a few of them in a row.
        assert!(t.elapsed() < Duration::from_secs(8), "case {seed} took {:?}", t.elapsed());
    }
    server.join().unwrap();
}

/// What went each way: true for the server's bytes.
type Log = Arc<Mutex<Vec<(bool, Vec<u8>)>>>;

/// Records the replies of a real server to the session above, through a
/// proxy. Runs only when asked to.
#[test]
fn record() {
    if std::env::var("DBIO_FUZZ_RECORD").is_err() {
        return;
    }
    let url = std::env::var("ORACLE_URL").unwrap();
    let real: Config = url.parse().unwrap();
    let (host, port) = {
        let u = url.split('@').nth(1).unwrap();
        let hp = u.split('/').next().unwrap();
        let (h, p) = hp.rsplit_once(':').unwrap_or((hp, "1521"));
        (h.to_string(), p.parse::<u16>().unwrap())
    };
    let _ = real;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let log: Log = Arc::default();
    let l2 = log.clone();
    let proxy = std::thread::spawn(move || {
        let (client, _) = listener.accept().unwrap();
        let server = TcpStream::connect((host.as_str(), port)).unwrap();
        let pipe = |mut from: TcpStream, mut to: TcpStream, dir: bool, log: Log| {
            std::thread::spawn(move || {
                let mut buf = vec![0u8; 1 << 16];
                loop {
                    let n = match from.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    {
                        let mut l = log.lock().unwrap();
                        match l.last_mut() {
                            Some((d, b)) if *d == dir => b.extend_from_slice(&buf[..n]),
                            _ => l.push((dir, buf[..n].to_vec())),
                        }
                    }
                    if to.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
                let _ = to.shutdown(std::net::Shutdown::Write);
            })
        };
        let a = pipe(client.try_clone().unwrap(), server.try_clone().unwrap(), false, l2.clone());
        let b = pipe(server, client, true, l2);
        a.join().unwrap();
        b.join().unwrap();
    });
    let mut cfg = config("127.0.0.1", proxy_port);
    cfg.connect_timeout(Duration::from_secs(10)).io_timeout(Some(Duration::from_secs(10)));
    // Slow enough that each reply is whole before the next request.
    let mut other = Conn::connect(&url).unwrap();
    client(&cfg, |sql| {
        other.execute(sql, &()).unwrap();
    });
    proxy.join().unwrap();
    let mut out = Vec::new();
    for (dir, b) in log.lock().unwrap().iter() {
        if *dir {
            out.extend_from_slice(&(b.len() as u32).to_be_bytes());
            out.extend_from_slice(b);
        }
    }
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/session.bin");
    std::fs::write(path, out).unwrap();
}
