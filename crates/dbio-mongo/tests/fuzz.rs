//! A fake server whose replies are broken: truncated, flipped, padded,
//! oversized, answering another request, or silent, at the handshake and
//! after it. Whatever it sends, the driver must return (an error or a
//! value) and never panic or hang. And BSON documents, broken the same way,
//! must read as errors. Needs no database.
//!
//! The fake server answers each command as MongoDB 8 does, with documents
//! the driver's own writer builds.

use dbio_mongo::bson::{Bson, Doc, DocBuf};
use dbio_mongo::{Config, Conn, FindOptions, arr, doc};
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
                let n = [0u32, 1, 4, 5, 0x7fff_ffff, 0xffff_ffff, 1 << 24][rng.below(7)];
                let at = at.min(v.len().saturating_sub(4));
                if v.len() >= 4 {
                    v[at..at + 4].copy_from_slice(&n.to_le_bytes());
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

fn docs(n: i32) -> Vec<DocBuf> {
    (0..n)
        .map(|i| DocBuf::from_doc(&doc! { "_id": i, "name": "x", "tags": ["a", "b"], "sub": { "k": 1.5 } }).unwrap())
        .collect()
}

/// The reply a MongoDB 8 server sends to `cmd`.
fn answer(cmd: &str) -> DocBuf {
    let ok = 1.0;
    match cmd {
        "hello" | "isMaster" => DocBuf::from_doc(&doc! {
            "isWritablePrimary": true, "maxBsonObjectSize": 16 << 20, "maxMessageSizeBytes": 48_000_000,
            "maxWriteBatchSize": 100_000, "maxWireVersion": 25, "minWireVersion": 0,
            "saslSupportedMechs": ["SCRAM-SHA-256"], "ok": ok,
        }),
        "find" | "aggregate" => DocBuf::from_doc(&doc! {
            "cursor": { "firstBatch": docs(3), "id": 77i64, "ns": "db.c" }, "ok": ok,
        }),
        "getMore" => DocBuf::from_doc(&doc! { "cursor": { "nextBatch": docs(2), "id": 0i64, "ns": "db.c" }, "ok": ok }),
        "insert" | "update" | "delete" => DocBuf::from_doc(&doc! {
            "n": 1, "nModified": 1, "writeErrors": [{ "index": 0, "code": 11000, "errmsg": "dup" }], "ok": ok,
        }),
        "count" => DocBuf::from_doc(&doc! { "n": 5, "ok": ok }),
        "distinct" => DocBuf::from_doc(&doc! { "values": [1, "a", { "b": 2 }], "ok": ok }),
        "findAndModify" => DocBuf::from_doc(&doc! { "value": { "_id": 1 }, "ok": ok }),
        "saslStart" => DocBuf::from_doc(&doc! {
            "conversationId": 1, "done": false, "payload": dbio_mongo::bson::Binary::new(b"r=abc,s=QSXCR+Q6sek8bf92,i=4096"), "ok": ok,
        }),
        _ => DocBuf::from_doc(&doc! { "ok": ok }),
    }
    .unwrap()
}

fn message(response_to: i32, body: &[u8]) -> Vec<u8> {
    let mut m = Vec::with_capacity(21 + body.len());
    m.extend_from_slice(&((21 + body.len()) as i32).to_le_bytes());
    m.extend_from_slice(&1i32.to_le_bytes());
    m.extend_from_slice(&response_to.to_le_bytes());
    m.extend_from_slice(&2013i32.to_le_bytes());
    m.extend_from_slice(&0u32.to_le_bytes());
    m.push(0);
    m.extend_from_slice(body);
    m
}

/// Reads one request: its id and its command's name.
fn request(s: &mut TcpStream) -> Option<(i32, String)> {
    let mut h = [0u8; 4];
    s.read_exact(&mut h).ok()?;
    let n = i32::from_le_bytes(h) as usize;
    let mut m = vec![0u8; n.checked_sub(4)?];
    s.read_exact(&mut m).ok()?;
    let id = i32::from_le_bytes(m.get(0..4)?.try_into().ok()?);
    let body = Doc::from_bytes(m.get(17..17 + i32::from_le_bytes(m.get(17..21)?.try_into().ok()?) as usize)?).ok()?;
    Some((id, body.first_key().ok()??.to_string()))
}

/// Serves `s` until the client leaves; an error says a write found the
/// client not reading for 5 s.
fn serve(mut s: TcpStream, seed: u64) -> Result<(), String> {
    let mut rng = Rng(seed);
    s.set_read_timeout(Some(Duration::from_secs(5))).ok();
    while let Some((id, cmd)) = request(&mut s) {
        let body = answer(&cmd);
        let mut reply = message(id, body.as_bytes());
        match rng.below(10) {
            0 => reply = mutate(&mut rng, reply),
            1 => {
                // The body, broken where the header says it is whole.
                let b = mutate(&mut rng, body.into_bytes());
                reply = message(id, &b);
            }
            2 => reply = message(id + 1, body.as_bytes()),
            3 if rng.below(4) == 0 => {
                // Silence: the driver's I/O timeout must end the wait.
                std::thread::sleep(Duration::from_millis(400));
                return Ok(());
            }
            _ => {}
        }
        match s.write_all(&reply) {
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                return Err(format!("a write to the client blocked for 5 s, answering {cmd}"));
            }
            Err(_) => return Ok(()),
            Ok(()) => {}
        }
    }
    Ok(())
}

/// Runs every command against the fake server; says how connecting went,
/// for a failure's message.
fn client(cfg: &Config) -> String {
    let t = Instant::now();
    let mut c = match Conn::connect_config(cfg) {
        Ok(c) => c,
        Err(e) => return format!("connecting failed after {:?}: {e:?}", t.elapsed()),
    };
    let connected = format!("connected in {:?}", t.elapsed());
    let _ = c.ping();
    let mut t = c.collection("db", "c");
    if let Ok(Some(d)) = t.find_one(&doc! { "_id": 1 }) {
        let _ = d.to_string();
        let _ = d.get::<i32>("_id");
    }
    if let Ok(mut cur) = t.find_with(&doc! {}, &FindOptions { batch_size: 3, ..Default::default() }) {
        while let Ok(Some(d)) = cur.next() {
            for e in d.iter() {
                let _ = e.map(|(k, v)| (k.len(), v.to_string()));
            }
        }
    }
    if let Ok(mut cur) = t.find(&doc! {}) {
        let _ = cur.next();
    }
    let _ = t.insert_many((0..3).map(|i| doc! { "_id": i }));
    let _ = t.update_one(&doc! {}, &doc! { "$set": { "a": 1 } });
    let _ = t.delete_many(&doc! {});
    let _ = t.count(&doc! {});
    if let Ok(v) = t.distinct("a", &doc! {}) {
        let _ = v.to_string();
    }
    let _ = t.find_one_and_delete(&doc! {}).map(|d| d.map(|d| d.to_string()));
    if let Ok(mut cur) = t.aggregate(&arr![{ "$match": {} }]) {
        while let Ok(Some(_)) = cur.next() {}
    }
    let _ = c.run_command("admin", &doc! { "ping": 1 }).map(|d| d.to_string());
    connected
}

fn run(login: bool, seeds: std::ops::Range<u64>) {
    for seed in seeds {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        // The fake server waits for the client until the client has left:
        // a client whose connect fails never comes (Windows refuses a
        // connect now and then with WSAEADDRINUSE, when the port it picks
        // makes a pair still in TIME_WAIT from an earlier seed), and a
        // blocking accept then hung the test. And at most 30 s, so a client
        // that never connects fails the test instead of hanging it.
        l.set_nonblocking(true).unwrap();
        let left = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gone = left.clone();
        let born = Instant::now();
        let server = std::thread::spawn(move || {
            let late = born.elapsed();
            let until = Instant::now() + Duration::from_secs(30);
            while Instant::now() < until {
                // Read before the accept, so a connection made before the
                // client left is still served.
                let client_left = gone.load(std::sync::atomic::Ordering::SeqCst);
                match l.accept() {
                    Ok((s, _)) => {
                        s.set_nonblocking(false).ok();
                        s.set_write_timeout(Some(Duration::from_secs(5))).ok();
                        return serve(s, seed);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && client_left => return Ok(()),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => return Err(format!("accept failed: {e}")),
                }
            }
            Err(format!("the client never connected in 30 s (the server started {late:?} late)"))
        });
        let mut cfg = Config::new();
        cfg.host("127.0.0.1", port)
            .io_timeout(Some(Duration::from_millis(200)))
            .connect_timeout(Duration::from_secs(2));
        if login {
            cfg.user("u").password("p");
        }
        // The client runs on its own thread, so one that hangs fails the
        // test, naming its seed, instead of hanging it.
        let t = Instant::now();
        let (done, wait) = std::sync::mpsc::channel();
        let c = std::thread::spawn(move || {
            done.send(client(&cfg)).ok();
        });
        let how = wait.recv_timeout(Duration::from_secs(60));
        assert!(how.is_ok(), "seed {seed}: the client still runs after 60 s");
        c.join().unwrap();
        left.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(t.elapsed() < Duration::from_secs(20), "seed {seed} took {:?}", t.elapsed());
        let until = Instant::now() + Duration::from_secs(40);
        while !server.is_finished() {
            assert!(Instant::now() < until, "seed {seed}: the fake server still serves after the client left");
            std::thread::sleep(Duration::from_millis(2));
        }
        if let Err(e) = server.join().unwrap() {
            panic!("seed {seed}: {e}; the client: {}", how.unwrap_or_default());
        }
    }
}

#[test]
fn broken_servers_never_panic_or_hang() {
    run(false, 0..300);
}

#[test]
fn broken_logins_never_panic_or_hang() {
    run(true, 1000..1100);
}

/// Every way of reading a broken document returns, with an error or a
/// value.
#[test]
fn broken_documents_never_panic() {
    let seed_docs = [
        DocBuf::from_doc(&doc! {
            "i": 1, "l": 2i64, "f": 1.5, "s": "str", "b": true, "n": dbio_mongo::bson::Null,
            "oid": dbio_mongo::bson::ObjectId::new(), "d": { "x": [1, { "y": "z" }] },
            "bin": dbio_mongo::bson::Binary::new(b"abc"), "re": dbio_mongo::bson::Regex { pattern: "a", options: "i" },
            "ts": dbio_mongo::bson::Timestamp { time: 1, increment: 2 }, "dec": dbio_mongo::bson::Decimal128::default(),
        })
        .unwrap(),
        DocBuf::from_doc(&doc! { "a": [[[[[[1]]]]]] }).unwrap(),
    ];
    let mut rng = Rng(42);
    for _ in 0..20_000 {
        let base = &seed_docs[rng.below(seed_docs.len())];
        let b = mutate(&mut rng, base.as_bytes().to_vec());
        let Ok(d) = Doc::from_bytes(&b) else { continue };
        let _ = d.to_string();
        for k in ["i", "s", "d", "bin", "re", "zz", "a"] {
            let _ = d.value(k);
            let _ = d.get::<Option<i64>>(k);
            let _ = d.get::<Option<&str>>(k);
            let _ = d.get::<Option<Vec<Bson>>>(k);
        }
        walk(d, 0);
    }
    // A document nested deeper than any stack holds prints and reads.
    let n = 1_000_000;
    let mut deep = Vec::with_capacity(8 * n + 5);
    for k in (1..=n).rev() {
        deep.extend_from_slice(&((8 * k + 5) as i32).to_le_bytes());
        deep.extend_from_slice(&[3, b'a', 0]);
    }
    deep.extend_from_slice(&[5, 0, 0, 0, 0]);
    deep.resize(deep.len() + n, 0);
    let deep = Doc::from_bytes(&deep).unwrap();
    walk(deep, 0);
    let text = deep.to_string();
    assert!(text.len() < 10_000);
}

fn walk(d: Doc<'_>, depth: u32) {
    if depth > 16 {
        return;
    }
    for e in d.iter() {
        match e {
            Ok((_, Bson::Document(sub))) => walk(sub, depth + 1),
            Ok((_, Bson::Array(a))) => {
                let _ = a.len();
                for v in a.iter() {
                    let _ = v.map(|v| v.to_string());
                }
                walk(a.as_doc(), depth + 1);
            }
            _ => {}
        }
    }
}
