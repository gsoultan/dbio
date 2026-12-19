//! A fake server that answers with corrupted replies: bit flips,
//! truncation, junk, forged lengths and counts, deep nesting, silence. The
//! client must return an error, never panic, and never wait past its
//! timeouts. Needs no real server.
//!
//!     DBIO_FUZZ_CASES=5000 cargo test -p dbio-redis --release --test fuzz
//!
//! `DBIO_FUZZ_ONLY=n` runs case n alone, `DBIO_FUZZ_DEBUG=1` prints each
//! step, and `DBIO_FUZZ_CLEAN=1` sends the replies uncorrupted.

use dbio_redis::{Config, Conn, Reply};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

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

/// Reads the commands that have arrived: each one's name, upper-cased, and
/// its argument count.
fn commands(s: &mut TcpStream, pending: &mut Vec<u8>) -> Option<Vec<(String, usize)>> {
    let mut buf = [0u8; 65536];
    s.set_read_timeout(Some(Duration::from_millis(50))).ok()?;
    loop {
        match s.read(&mut buf) {
            Ok(0) => return None,
            Ok(n) => pending.extend_from_slice(&buf[..n]),
            Err(_) if !pending.is_empty() => break,
            Err(_) => return None,
        }
        if pending.ends_with(b"\r\n") {
            break;
        }
    }
    let mut cmds = Vec::new();
    let mut at = 0;
    let line = |at: usize, p: &[u8]| -> Option<(usize, usize)> {
        let rest = p.get(at..)?;
        let i = rest.windows(2).position(|w| w == b"\r\n")?;
        let n = std::str::from_utf8(&rest[1..i]).ok()?.parse().ok()?;
        Some((n, at + i + 2))
    };
    'outer: while at < pending.len() {
        let Some((argc, mut p)) = line(at, pending) else { break };
        let mut name = String::new();
        for i in 0..argc {
            let Some((len, start)) = line(p, pending) else { break 'outer };
            if start + len + 2 > pending.len() {
                break 'outer;
            }
            if i == 0 {
                name = String::from_utf8_lossy(&pending[start..start + len]).to_uppercase();
            }
            p = start + len + 2;
        }
        cmds.push((name, argc));
        at = p;
    }
    pending.drain(..at);
    Some(cmds)
}

fn bulk(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(format!("${}\r\n", s.len()).as_bytes());
    out.extend_from_slice(s);
    out.extend_from_slice(b"\r\n");
}

fn hello() -> Vec<u8> {
    let mut v = b"%3\r\n+server\r\n+redis\r\n+version\r\n$5\r\n7.4.0\r\n+proto\r\n:3\r\n".to_vec();
    v.truncate(v.len());
    v
}

/// A reply for a command, of the kind a real server sends, with RESP3's
/// types mixed in.
fn reply(rng: &mut Rng, name: &str, argc: usize, out: &mut Vec<u8>) {
    match name {
        "HELLO" => out.extend(hello()),
        "GET" => match rng.below(4) {
            0 => out.extend_from_slice(b"_\r\n"),
            1 => bulk(out, &vec![b'v'; rng.below(200_000)]),
            _ => bulk(out, b"hello"),
        },
        "MGET" => {
            out.extend_from_slice(format!("*{}\r\n", argc - 1).as_bytes());
            for i in 1..argc {
                if i % 3 == 0 { out.extend_from_slice(b"$-1\r\n") } else { bulk(out, b"value") }
            }
        }
        "HGETALL" => out.extend_from_slice(
            b"|1\r\n+ttl\r\n:30\r\n%2\r\n$1\r\na\r\n,1.5\r\n$1\r\nb\r\n*2\r\n#t\r\n(123456789012345678901234567890\r\n",
        ),
        "INCR" | "INCRBY" | "DEL" | "PUBLISH" => out.extend_from_slice(b":42\r\n"),
        "MULTI" => out.extend_from_slice(b"+OK\r\n"),
        "EXEC" => out.extend_from_slice(b"*2\r\n:1\r\n=15\r\ntxt:Some string\r\n"),
        "SUBSCRIBE" => {
            out.extend_from_slice(b">3\r\n$9\r\nsubscribe\r\n$1\r\nc\r\n:1\r\n");
            out.extend_from_slice(b">3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$2\r\nhi\r\n");
        }
        "UNSUBSCRIBE" => out.extend_from_slice(b">3\r\n$11\r\nunsubscribe\r\n$1\r\nc\r\n:0\r\n"),
        "PING" => out.extend_from_slice(b"+PONG\r\n"),
        "QUIT" => out.extend_from_slice(b"+OK\r\n"),
        _ => out.extend_from_slice(b"+OK\r\n"),
    }
}

fn mutate(rng: &mut Rng, mut v: Vec<u8>) -> Vec<u8> {
    for _ in 0..1 + rng.below(4) {
        if v.is_empty() {
            break;
        }
        let at = rng.below(v.len());
        match rng.below(9) {
            0 => v[at] ^= 1 << rng.below(8),
            1 => v[at] = rng.next() as u8,
            2 => v.truncate(at),
            3 => {
                let junk: Vec<u8> = (0..rng.below(16)).map(|_| rng.next() as u8).collect();
                v.splice(at..at, junk);
            }
            4 => {
                // A forged length or count.
                let forged: &[&[u8]] = &[
                    b"$999999999999\r\n",
                    b"*16777217\r\n",
                    b"%9999999\r\n",
                    b"$536870913\r\n",
                    b"$-7\r\n",
                    b"*-1\r\n",
                    b"$?\r\n",
                    b">0\r\n",
                    b"|2\r\n",
                    b"*99999\r\n",
                ];
                let f = forged[rng.below(forged.len())];
                v.splice(at..at, f.iter().copied());
            }
            5 => {
                let end = (at + rng.below(32)).min(v.len());
                v.drain(at..end);
            }
            6 => {
                // Deep nesting.
                let deep = b"*1\r\n".repeat(1 + rng.below(100));
                v.splice(at..at, deep);
            }
            7 => {
                // A line with no end.
                let long = vec![b'a'; rng.below(80_000)];
                v.splice(at..at, long);
            }
            _ => {
                let b = rng.below(v.len());
                v.swap(at, b);
            }
        }
    }
    v
}

fn serve(mut s: TcpStream, seed: u64) {
    let mut rng = Rng(seed);
    let clean = std::env::var("DBIO_FUZZ_CLEAN").is_ok();
    let plan = if clean { 5 } else { rng.below(10) };
    let mut pending = Vec::new();
    for round in 0..16 {
        let Some(cmds) = commands(&mut s, &mut pending) else { return };
        if plan == 0 && round == rng.below(4) {
            // Silence: the client's timeout must end the wait.
            std::thread::sleep(Duration::from_millis(600));
            return;
        }
        let mut out = Vec::new();
        let mut multi = false;
        for (name, argc) in cmds {
            if multi && name != "EXEC" {
                out.extend_from_slice(b"+QUEUED\r\n");
                continue;
            }
            multi = name == "MULTI";
            reply(&mut rng, &name, argc, &mut out);
        }
        let corrupt = !clean && (plan >= 2 || (plan == 1 && round == 0));
        let out = if corrupt && rng.below(3) != 0 { mutate(&mut rng, out) } else { out };
        // Sometimes in pieces, to exercise replies that arrive part by part.
        if rng.below(3) == 0 && out.len() > 2 {
            let cut = rng.below(out.len());
            if s.write_all(&out[..cut]).is_err() {
                return;
            }
            std::thread::sleep(Duration::from_millis(2));
            if s.write_all(&out[cut..]).is_err() {
                return;
            }
        } else if s.write_all(&out).is_err() {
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
        .password("pw")
        .db(2)
        .connect_timeout(Some(Duration::from_millis(300)))
        .io_timeout(Some(Duration::from_millis(300)));
    let c = Conn::connect_config(&cfg);
    step("connect", &c.as_ref().err());
    let Ok(mut c) = c else { return };
    let r = c.get::<&[u8], _>("k").map(|v| v.map(<[u8]>::len));
    step("get", &r);
    let r = c.cmd::<Vec<Option<String>>, _>(&("MGET", "a", "b", "c", "d"));
    step("mget", &r);
    if let Ok(r) = c.cmd::<Reply, _>(&("HGETALL", "h")) {
        for (k, v) in r.pairs() {
            let _ = (k.as_str(), v.as_f64(), v.as_i64(), v.kind(), v.len(), format!("{v:?}"));
            for e in v.iter() {
                let _ = (e.as_bool(), e.as_bytes(), e.to::<i64>());
            }
        }
        step("hgetall", &r);
    }
    let r = c.incr("n", 1);
    step("incr", &r);
    if let Ok(mut p) = c.pipeline() {
        p.cmd(&("GET", "a")).cmd(&("INCR", "n")).cmd(&("MGET", "a", "b", "c"));
        if let Ok(mut r) = p.send() {
            let a = r.next::<Option<&str>>().map(|v| v.map(str::len));
            step("pipe 1", &a);
            let b = r.next::<i64>();
            step("pipe 2", &b);
        }
    }
    if let Ok(mut t) = c.transaction() {
        t.cmd(&("INCR", "n")).cmd(&("GET", "a"));
        match t.send() {
            Ok(mut r) => {
                let a = r.next::<i64>();
                let b = r.next::<String>();
                step("transaction", &(a, b));
            }
            Err(e) => step("transaction", &e),
        }
    }
    if let Ok(mut s) = c.subscriber() {
        let r = s.subscribe(&("c",));
        step("subscribe", &r);
        for _ in 0..3 {
            match s.recv_timeout(Duration::from_millis(100)) {
                Ok(m) => step("message", &m.map(|m| (m.kind, m.channel.len(), m.payload.len()))),
                Err(e) => {
                    step("message", &e);
                    break;
                }
            }
        }
    }
    let r = c.ping();
    step("ping", &r);
}

#[test]
fn broken_servers_never_panic_or_hang() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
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

/// A one-node cluster that serves every slot itself, redirecting to
/// itself at times, its replies corrupted as above.
fn serve_cluster(mut s: TcpStream, seed: u64, port: u16) {
    let mut rng = Rng(seed);
    let clean = std::env::var("DBIO_FUZZ_CLEAN").is_ok();
    let plan = if clean { 5 } else { rng.below(10) };
    let mut pending = Vec::new();
    for round in 0..16 {
        let Some(cmds) = commands(&mut s, &mut pending) else { return };
        let mut out = Vec::new();
        for (name, argc) in cmds {
            match name.as_str() {
                "CLUSTER" => out.extend_from_slice(
                    format!("*2\r\n*3\r\n:0\r\n:8191\r\n*3\r\n$0\r\n\r\n:{port}\r\n$2\r\nid\r\n*3\r\n:8192\r\n:16383\r\n*2\r\n$9\r\n127.0.0.1\r\n:{port}\r\n")
                        .as_bytes(),
                ),
                "ASKING" => out.extend_from_slice(b"+OK\r\n"),
                "GET" | "SET" if rng.below(4) == 0 => {
                    let r = match rng.below(4) {
                        0 => format!("-MOVED {} 127.0.0.1:{port}\r\n", rng.below(16384)),
                        1 => format!("-ASK {} 127.0.0.1:{port}\r\n", rng.below(16384)),
                        2 => "-TRYAGAIN Multiple keys request during rehashing of slot\r\n".to_string(),
                        _ => "-CLUSTERDOWN The cluster is down\r\n".to_string(),
                    };
                    out.extend_from_slice(r.as_bytes());
                }
                _ => reply(&mut rng, &name, argc, &mut out),
            }
        }
        let corrupt = !clean && (plan >= 2 || (plan == 1 && round == 0));
        let out = if corrupt && rng.below(3) != 0 { mutate(&mut rng, out) } else { out };
        if s.write_all(&out).is_err() {
            return;
        }
    }
}

#[test]
fn broken_cluster_nodes_never_panic_or_hang() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    // The cluster opens connections of its own (to "other" nodes, after a
    // broken one), so the server takes every connection until the client
    // is done rather than one per case: a listener gone early would turn
    // the last cases into refused connects, retried with backoff.
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = done.clone();
    let server = std::thread::spawn(move || {
        for seed in 1u64.. {
            let Ok((s, _)) = listener.accept() else { return };
            if stop.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            serve_cluster(s, seed.wrapping_mul(0x9e37_79b9_7f4a_7c15), port);
        }
    });
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .connect_timeout(Some(Duration::from_millis(300)))
        .io_timeout(Some(Duration::from_millis(300)));
    let dbg = std::env::var("DBIO_FUZZ_DEBUG").is_ok();
    for seed in 1..=cases {
        let t = Instant::now();
        match dbio_redis::Cluster::connect_config(&cfg) {
            Ok(mut c) => {
                let a = c.get::<String, _>("k").map(|v| v.map(|s| s.len()));
                let b = c.set("{k}x", 1);
                let m = c.cmd::<Vec<Option<String>>, _>(&("MGET", "{k}a", "{k}b"));
                let p = c.cmd::<String, _>(&("PING",));
                let r = c.refresh();
                if dbg {
                    eprintln!("{seed}: {a:?} {b:?} {m:?} {p:?} {r:?} {:?}", c.masters());
                }
                c.close();
            }
            Err(e) => {
                if dbg {
                    eprintln!("{seed}: connect {e}");
                }
            }
        }
        // A connection the cluster opened to "another" node waits in the
        // backlog until its case is over: each server case ends it.
        assert!(t.elapsed() < Duration::from_secs(10), "case {seed} took {:?}", t.elapsed());
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    drop(std::net::TcpStream::connect(("127.0.0.1", port)));
    let _ = server.join();
}
