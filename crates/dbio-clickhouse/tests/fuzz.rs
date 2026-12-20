//! A fake server that replays a real session's replies with broken bytes:
//! truncated, flipped, shuffled and oversized packets, blocks and frames, at
//! the handshake and after it. Whatever it sends, the driver must return (an
//! error or a value) and never panic or hang. Needs no database.
//!
//! The replies were recorded from ClickHouse 25.8 with `DBIO_FUZZ_RECORD=1
//! CLICKHOUSE_URL=clickhouse://dbio:dbio@host:9000/dbio_test cargo test
//! --test fuzz record`, which runs the same client through a proxy, plain
//! and with LZ4, and writes `tests/data/session.bin` and
//! `tests/data/session_lz4.bin`: each reply as a 4-byte big-endian length
//! and its bytes.

use dbio_clickhouse::{Config, Conn, Timestamp};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SESSION: &[u8] = include_bytes!("data/session.bin");
const SESSION_LZ4: &[u8] = include_bytes!("data/session_lz4.bin");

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

fn replies(mut b: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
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
        match rng.below(8) {
            0 => v[at] ^= 1 << rng.below(8),
            1 => v[at] = rng.next() as u8,
            2 => v.truncate(at),
            3 => {
                let junk: Vec<u8> = (0..rng.below(16)).map(|_| rng.next() as u8).collect();
                v.splice(at..at, junk);
            }
            4 => {
                // A count or a length made huge: fixed-width or a varint.
                let n: &[u8] = [
                    &[0xff, 0xff, 0xff, 0xff][..],
                    &[0xfe, 0xff, 0xff, 0x7f],
                    &[0, 0, 0, 0x40],
                    &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
                    &[0x80, 0x80, 0x80, 0x80, 0x04],
                ][rng.below(5)];
                if at + n.len() <= v.len() {
                    v[at..at + n.len()].copy_from_slice(n);
                }
            }
            5 => {
                let end = (at + rng.below(32)).min(v.len());
                v.drain(at..end);
            }
            6 => {
                // A small number, as a packet type or a column count.
                v[at] = rng.below(20) as u8;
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

fn config(host: &str, port: u16, compress: bool) -> Config {
    let mut cfg = Config::new();
    cfg.host(host, port)
        .database("dbio_test")
        .user("dbio")
        .password("dbio")
        .compress(compress)
        .insert_block_rows(16)
        .setting("send_logs_level", "debug")
        .connect_timeout(Duration::from_millis(500))
        .io_timeout(Some(Duration::from_millis(500)));
    cfg
}

/// The session: every kind of reply the driver reads.
fn client(cfg: &Config) {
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
        let r = c.query_scalar::<i64, _>("SELECT ? + 1", &(1i64,));
        step("query_scalar", &r);
    }
    for _ in 0..2 {
        if let Ok(mut rows) = c.query(
            "SELECT number, 'same', toString(number), toDateTime64('2024-01-02 03:04:05.6', 3, 'UTC'), \
             toNullable(1.5), [number, 2], CAST(['a', 'b'] AS Array(LowCardinality(String))), \
             map('k', number), tuple(number, 'x'), toDecimal64(number, 2), toUUID('6ba7b810-9dad-11d1-80b4-00c04fd430c8'), \
             CAST('b' AS Enum8('a' = 1, 'b' = 2)), toFixedString('ab', 3), if(number % 2 = 0, NULL, 'n') \
             FROM numbers(?) SETTINGS max_block_size = 3",
            &(8u64,),
        ) {
            while let Ok(Some(r)) = rows.next() {
                let _ = r.get::<u64, _>(0);
                let _ = r.get::<&str, _>(1);
                let _ = r.get::<String, _>(2);
                let _ = r.get::<Timestamp, _>(3);
                let _ = r.get::<Option<f64>, _>(4);
                let _ = r.get::<Vec<u64>, _>(5);
                let _ = r.get::<Vec<&str>, _>(6);
                let _ = r.get::<std::collections::HashMap<&str, u64>, _>(7);
                let _ = r.get::<(u64, &str), _>(8);
                let _ = r.get::<dbio_clickhouse::Decimal, _>(9);
                let _ = r.get::<dbio_clickhouse::Uuid, _>(10);
                let _ = r.get::<&str, _>(11);
                let _ = r.get::<Vec<u8>, _>(12);
                let _ = r.get::<Option<&str>, _>(13);
            }
        }
        step("rows", &());
    }
    {
        // Variant columns, an external table, a query id, progress and logs.
        let mut ids = dbio_clickhouse::ExternalTable::new("ids", &[("id", "UInt64"), ("s", "String")]).unwrap();
        for i in 0..5u64 {
            ids.append(&(i, "x")).unwrap();
        }
        let _ = c.external_table(&ids);
        c.set_query_id("dbio-fuzz");
        if let Ok(mut rows) = c.query(
            "SELECT multiIf(number % 3 = 0, number::Variant(String, UInt64, Array(UInt8)), \
             number % 3 = 1, 'v'::Variant(String, UInt64, Array(UInt8)), NULL), \
             [toInt64(number)::Variant(String, Int64), 'a'::Variant(String, Int64)], number IN (SELECT id FROM ids) \
             FROM numbers(9) SETTINGS max_block_size = 4",
            &(),
        ) {
            while let Ok(Some(r)) = rows.next() {
                if let Ok(v) = r.value(0) {
                    let _ = v.is_null();
                    let _ = v.get::<Option<u64>>();
                    if let Some((_, x)) = v.variant() {
                        let _ = x.get::<&str>();
                        let _ = x.get::<u64>();
                    }
                }
                let _ = r.get::<Vec<Option<i64>>, _>(1);
                let _ = r.get::<bool, _>(2);
                let _ = rows.progress();
            }
        }
        step("variant", &(c.progress(), c.server_logs().len()));
    }
    {
        let r = c
            .query("SELECT number FROM numbers(100) SETTINGS max_block_size = 10", &())
            .map(|mut rows| rows.next().is_ok());
        step("dropped rows", &r);
    }
    let r = c.execute("SELECT x FROM no_such_table_dbio_fuzz", &());
    step("error", &r);
    let r = c.execute("DROP TABLE IF EXISTS dbio_fuzz", &());
    step("drop", &r);
    let r = c.execute(
        "CREATE TABLE dbio_fuzz (id UInt64, s LowCardinality(String), a Array(Nullable(String))) ENGINE = Memory",
        &(),
    );
    step("create", &r);
    if let Ok(mut ins) = c.insert("INSERT INTO dbio_fuzz") {
        for i in 0..40u64 {
            if ins.append(&(i, "s", [Some("x"), None])).is_err() {
                break;
            }
        }
        step("insert", &ins.end());
    }
    let r = c.execute("INSERT INTO dbio_fuzz (id) VALUES (?)", &(1u64,));
    step("insert values", &r);
    let r = c.ping();
    step("ping", &r);
    let r = c.close();
    step("close", &r);
}

fn run(session: &[u8], compress: bool) {
    let replies = replies(session);
    assert!(replies.len() > 10);
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(400);
    let only: Option<u64> = std::env::var("DBIO_FUZZ_ONLY").ok().and_then(|v| v.parse().ok());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for seed in 1..=cases {
            let Ok((s, _)) = listener.accept() else { return };
            serve(s, seed.wrapping_mul(0x9e37_79b9_7f4a_7c15), &replies);
        }
    });
    let cfg = config("127.0.0.1", port, compress);
    for seed in 1..=cases {
        if only.is_some_and(|o| o != seed) {
            drop(TcpStream::connect(("127.0.0.1", port)));
            continue;
        }
        let t = Instant::now();
        client(&cfg);
        // Each wait is bounded by the 500 ms timeouts, a few of them in a row.
        assert!(t.elapsed() < Duration::from_secs(8), "case {seed} took {:?}", t.elapsed());
    }
    server.join().unwrap();
}

#[test]
fn broken_servers_never_panic_or_hang() {
    run(SESSION, false);
}

#[test]
fn broken_compressed_servers_never_panic_or_hang() {
    run(SESSION_LZ4, true);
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
    let url = std::env::var("CLICKHOUSE_URL").unwrap();
    let (host, port) = {
        let u = url.split('@').nth(1).unwrap();
        let hp = u.split(['/', '?']).next().unwrap();
        let (h, p) = hp.rsplit_once(':').unwrap_or((hp, "9000"));
        (h.to_string(), p.parse::<u16>().unwrap())
    };
    for (compress, file) in [(false, "session.bin"), (true, "session_lz4.bin")] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_port = listener.local_addr().unwrap().port();
        let log: Log = Arc::default();
        let l2 = log.clone();
        let (h, p) = (host.clone(), port);
        let proxy = std::thread::spawn(move || {
            let (client, _) = listener.accept().unwrap();
            let server = TcpStream::connect((h.as_str(), p)).unwrap();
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
        let mut cfg = config("127.0.0.1", proxy_port, compress);
        cfg.connect_timeout(Duration::from_secs(10)).io_timeout(Some(Duration::from_secs(10)));
        client(&cfg);
        proxy.join().unwrap();
        let mut out = Vec::new();
        for (dir, b) in log.lock().unwrap().iter() {
            if *dir {
                out.extend_from_slice(&(b.len() as u32).to_be_bytes());
                out.extend_from_slice(b);
            }
        }
        let path = format!("{}/tests/data/{file}", env!("CARGO_MANIFEST_DIR"));
        std::fs::write(path, out).unwrap();
    }
}
