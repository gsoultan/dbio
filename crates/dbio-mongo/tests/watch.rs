//! Change streams. Live tests need MONGO_URL to name a replica set (or a
//! mongos): a standalone server has no change streams, and they skip.
//! Fake-server tests (resuming, silence, broken replies) need no database.

use dbio_mongo::bson::{Doc, DocBuf, Timestamp};
use dbio_mongo::watch::{ChangeStreamOptions, FullDocument, Op, ResumeToken};
use dbio_mongo::{Config, Conn, Error, arr, doc};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

/// A connection to a server with change streams, or `None` to skip.
fn conn() -> Option<Conn> {
    let c = Conn::connect(&url()?).unwrap();
    if c.server_info().set_name.is_empty() && !c.server_info().is_mongos {
        eprintln!("MONGO_URL is a standalone server: no change streams; skipping");
        return None;
    }
    Some(c)
}

fn coll_name() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("w_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

const DB: &str = "dbio_test";

fn opts() -> ChangeStreamOptions {
    let mut o = ChangeStreamOptions::new();
    o.max_await_time(Duration::from_millis(200)).server_timeout(Duration::from_secs(10));
    o
}

#[test]
fn streams_a_collections_changes() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    c.collection(DB, &name).insert_one(&doc! { "_id": 0 }).unwrap();
    let mut o = opts();
    o.full_document(FullDocument::UpdateLookup);
    let mut s = Conn::connect(&url().unwrap()).unwrap().watch(DB, &name, &o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(50)).unwrap().is_none());
    let mut t = c.collection(DB, &name);
    t.insert_one(&doc! { "_id": 1, "name": "a", "n": 1 }).unwrap();
    t.update_one(&doc! { "_id": 1 }, &doc! { "$set": { "name": "b" }, "$unset": { "n": "" } }).unwrap();
    t.replace_one(&doc! { "_id": 1 }, &doc! { "_id": 1, "name": "c" }).unwrap();
    t.delete_one(&doc! { "_id": 1 }).unwrap();

    let ev = s.next().unwrap().unwrap();
    assert_eq!(ev.op(), Some(Op::Insert));
    assert_eq!((ev.table().database, ev.table().table), (DB, name.as_str()));
    assert_eq!(ev.document_key().unwrap().get::<i32>("_id").unwrap(), 1);
    assert_eq!(ev.full_document().unwrap().get::<&str>("name").unwrap(), "a");
    assert!(ev.cluster_time().is_some());
    let first = ev.resume_token().unwrap();

    let ev = s.next().unwrap().unwrap();
    assert_eq!(ev.op(), Some(Op::Update));
    let u = ev.update_description().unwrap();
    assert_eq!(u.updated_fields.get::<&str>("name").unwrap(), "b");
    assert_eq!(u.removed_fields.iter_as::<&str>().next().unwrap().unwrap(), "n");
    // `updateLookup` reads the document as it is when the event is read:
    // here it may already be replaced or deleted, so it is `c` or absent.
    if let Some(d) = ev.full_document() {
        assert_eq!(d.get::<&str>("name").unwrap(), "c");
    }

    let ev = s.next().unwrap().unwrap();
    assert_eq!(ev.op(), Some(Op::Replace));
    assert_eq!(ev.full_document().unwrap().get::<&str>("name").unwrap(), "c");

    let ev = s.next().unwrap().unwrap();
    assert_eq!(ev.op(), Some(Op::Delete));
    assert!(ev.full_document().is_none());
    // The stream's token is the event's, or its batch's, which is as far.
    assert!(ev.resume_token().is_ok());
    assert!(s.resume_token().is_some());
    s.close().unwrap();

    // A new stream after the first event sees the other three.
    let mut o = opts();
    o.resume_after(first.to_string().parse::<ResumeToken>().unwrap());
    let mut s = Conn::connect(&url().unwrap()).unwrap().watch(DB, &name, &o).unwrap();
    let ops: Vec<_> = (0..3).map(|_| s.next().unwrap().unwrap().op().unwrap()).collect();
    assert_eq!(ops, [Op::Update, Op::Replace, Op::Delete]);

    // Dropping the collection ends the stream with an invalidate.
    c.collection(DB, &name).drop().unwrap();
    let mut saw_drop = false;
    let token = loop {
        let ev = s.next().unwrap().expect("an invalidate");
        match ev.operation_type() {
            "drop" => saw_drop = true,
            "invalidate" => break ev.resume_token().unwrap(),
            other => panic!("{other}"),
        }
    };
    assert!(saw_drop);
    assert!(s.is_ended());
    assert!(s.next().unwrap().is_none());

    // And a stream can start after the invalidate.
    let mut o = opts();
    o.start_after(token);
    let mut s = Conn::connect(&url().unwrap()).unwrap().watch(DB, &name, &o).unwrap();
    c.collection(DB, &name).insert_one(&doc! { "_id": 9 }).unwrap();
    let ev = s.next().unwrap().unwrap();
    assert_eq!(ev.op(), Some(Op::Insert));
    assert_eq!(ev.document_key().unwrap().get::<i32>("_id").unwrap(), 9);
    c.collection(DB, &name).drop().unwrap();
}

#[test]
fn database_and_cluster_streams_with_a_pipeline() {
    let Some(mut c) = conn() else { return };
    let (a, b) = (coll_name(), coll_name());
    let mut o = opts();
    o.pipeline(&arr![{ "$match": { "operationType": "insert" } }]).unwrap();
    let mut db = Conn::connect(&url().unwrap()).unwrap().watch_database(DB, &o).unwrap();
    let mut all = Conn::connect(&url().unwrap()).unwrap().watch_cluster(&o).unwrap();
    c.collection(DB, &a).insert_one(&doc! { "_id": 1 }).unwrap();
    c.collection(DB, &a).delete_one(&doc! { "_id": 1 }).unwrap();
    c.collection(DB, &b).insert_one(&doc! { "_id": 2 }).unwrap();
    for s in [&mut db, &mut all] {
        let mut seen = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while seen.len() < 2 {
            assert!(Instant::now() < deadline, "{seen:?}");
            let Some(ev) = s.next_timeout(Duration::from_secs(1)).unwrap() else { continue };
            assert_eq!(ev.op(), Some(Op::Insert));
            let t = ev.table();
            if t.database == DB && (t.table == a || t.table == b) {
                seen.push(t.table.to_string());
            }
        }
        assert_eq!(seen, [a.clone(), b.clone()]);
    }
    c.collection(DB, &a).drop().unwrap();
    c.collection(DB, &b).drop().unwrap();
}

#[test]
fn transactions_and_start_at_operation_time() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    c.collection(DB, &name).insert_one(&doc! { "_id": 0 }).unwrap();
    let mut s = Conn::connect(&url().unwrap()).unwrap().watch(DB, &name, &opts()).unwrap();
    c.collection(DB, &name).insert_many((1..=50).map(|i| doc! { "_id": i, "v": i })).unwrap();
    let mut ids = Vec::new();
    let mut at = None;
    while ids.len() < 50 {
        let ev = s.next().unwrap().unwrap();
        at.get_or_insert(ev.cluster_time().unwrap());
        ids.push(ev.document_key().unwrap().get::<i32>("_id").unwrap());
    }
    assert_eq!(ids, (1..=50).collect::<Vec<_>>());
    s.close().unwrap();

    let mut o = opts();
    o.start_at_operation_time(at.unwrap()).batch_size(7);
    let mut s = Conn::connect(&url().unwrap()).unwrap().watch(DB, &name, &o).unwrap();
    let first = s.next().unwrap().unwrap();
    assert_eq!(first.document_key().unwrap().get::<i32>("_id").unwrap(), 1);
    c.collection(DB, &name).drop().unwrap();
}

#[test]
fn bad_options_are_refused() {
    let Some(_) = conn() else { return };
    let mut o = ChangeStreamOptions::new();
    assert!(o.pipeline(&doc! { "$match": {} }).is_err());
    assert!("not hex".parse::<ResumeToken>().is_err());
    // A token the server cannot read.
    o.resume_after("00".parse().unwrap());
    let r = Conn::connect(&url().unwrap()).unwrap().watch(DB, "x", &o);
    assert!(matches!(r, Err(Error::Db(_))), "{:?}", r.err());
    // A stage that drops the resume token.
    let mut o = opts();
    o.pipeline(&arr![{ "$project": { "_id": 0 } }]).unwrap();
    let name = coll_name();
    let mut s = Conn::connect(&url().unwrap()).unwrap().watch(DB, &name, &o).unwrap();
    let mut c = conn().unwrap();
    c.collection(DB, &name).insert_one(&doc! { "_id": 1 }).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let r = loop {
        assert!(Instant::now() < deadline);
        match s.next_timeout(Duration::from_millis(500)) {
            Ok(None) => continue,
            other => break other.map(|e| e.map(|e| e.doc().to_string())),
        }
    };
    assert!(r.is_err(), "{r:?}");
    c.collection(DB, &name).drop().unwrap();
}

// ---- a fake server ------------------------------------------------------------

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

/// Reads one request: its id and its body.
fn request(s: &mut TcpStream) -> Option<(i32, DocBuf)> {
    let mut h = [0u8; 4];
    s.read_exact(&mut h).ok()?;
    let n = i32::from_le_bytes(h) as usize;
    let mut m = vec![0u8; n.checked_sub(4)?];
    s.read_exact(&mut m).ok()?;
    let id = i32::from_le_bytes(m.get(0..4)?.try_into().ok()?);
    let len = i32::from_le_bytes(m.get(17..21)?.try_into().ok()?) as usize;
    let body = DocBuf::from_bytes(m.get(17..17 + len)?.to_vec()).ok()?;
    Some((id, body))
}

fn hello() -> DocBuf {
    DocBuf::from_doc(&doc! {
        "isWritablePrimary": true, "maxBsonObjectSize": 16 << 20, "maxMessageSizeBytes": 48_000_000,
        "maxWriteBatchSize": 100_000, "maxWireVersion": 25, "minWireVersion": 0, "setName": "rs0", "ok": 1.0,
    })
    .unwrap()
}

fn token(i: i32) -> String {
    format!("82{i:08X}")
}

fn event(i: i32) -> DocBuf {
    DocBuf::from_doc(&doc! {
        "_id": { "_data": token(i).as_str() },
        "operationType": "insert",
        "clusterTime": Timestamp { time: 1_700_000_000, increment: i as u32 },
        "ns": { "db": "db", "coll": "c" },
        "documentKey": { "_id": i },
        "fullDocument": { "_id": i, "name": "row" },
    })
    .unwrap()
}

fn batch(first: bool, id: i64, from: i32, n: i32) -> DocBuf {
    let evs: Vec<DocBuf> = (from..from + n).map(event).collect();
    let pbrt_token = token(from + n + 1000);
    let pbrt = doc! { "_data": pbrt_token.as_str() };
    let key = if first { "firstBatch" } else { "nextBatch" };
    DocBuf::from_doc(&doc! {
        "cursor": { key: evs, "id": id, "ns": "db.c", "postBatchResumeToken": pbrt },
        "operationTime": Timestamp { time: 1_700_000_000, increment: 0 },
        "ok": 1.0,
    })
    .unwrap()
}

fn cfg(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).io_timeout(Some(Duration::from_millis(500))).connect_timeout(Duration::from_secs(2));
    cfg
}

#[test]
fn resumes_after_a_resumable_error() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let log = seen.clone();
    let server = std::thread::spawn(move || {
        let (mut aggregates, mut get_mores) = (0, 0);
        // The first getMore fails as a stepped-down primary's would; at the
        // second the connection goes away; the third ends the stream.
        for _ in 0..2 {
            let Ok((mut s, _)) = l.accept() else { return };
            while let Some((id, body)) = request(&mut s) {
                let d = body.as_doc();
                let cmd = d.first_key().unwrap().unwrap().to_string();
                let reply = match cmd.as_str() {
                    "hello" | "isMaster" => hello(),
                    "aggregate" => {
                        aggregates += 1;
                        let stage: Doc =
                            d.get::<dbio_mongo::bson::Array>("pipeline").unwrap().docs().next().unwrap().unwrap();
                        let cs: Doc = stage.get("$changeStream").unwrap();
                        log.lock().unwrap().push(cs.to_string());
                        match aggregates {
                            1 => batch(true, 5, 1, 2),
                            2 => batch(true, 6, 3, 1),
                            _ => batch(true, 7, 4, 1),
                        }
                    }
                    "getMore" => {
                        get_mores += 1;
                        match get_mores {
                            1 => DocBuf::from_doc(&doc! { "ok": 0.0, "code": 189, "errmsg": "stepped down" }).unwrap(),
                            2 => break, // the connection drops
                            _ => batch(false, 0, 5, 1),
                        }
                    }
                    _ => DocBuf::from_doc(&doc! { "ok": 1.0 }).unwrap(),
                };
                s.write_all(&message(id, reply.as_bytes())).unwrap();
            }
        }
    });
    let mut o = ChangeStreamOptions::new();
    o.max_await_time(Duration::from_millis(50)).server_timeout(Duration::from_millis(500));
    let mut s = Conn::connect_config(&cfg(port)).unwrap().watch("db", "c", &o).unwrap();
    let mut got = Vec::new();
    while let Some(ev) = s.next().unwrap() {
        got.push(ev.document_key().unwrap().get::<i32>("_id").unwrap());
        assert_eq!(ev.full_document().unwrap().get::<&str>("name").unwrap(), "row");
    }
    assert_eq!(got, [1, 2, 3, 4, 5]);
    assert!(s.is_ended());
    drop(s);
    server.join().unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert!(!seen[0].contains("resumeAfter"), "{}", seen[0]);
    // Resumed after each batch's postBatchResumeToken: its last event was
    // delivered.
    assert!(seen[1].contains(&token(1003)), "{}", seen[1]);
    assert!(seen[2].contains(&token(1004)), "{}", seen[2]);
}

#[test]
fn silent_server_is_bounded() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let Ok((mut s, _)) = l.accept() else { return };
            while let Some((id, body)) = request(&mut s) {
                let cmd = body.as_doc().first_key().unwrap().unwrap().to_string();
                let reply = match cmd.as_str() {
                    "hello" | "isMaster" => hello(),
                    "aggregate" => batch(true, 5, 1, 0),
                    "getMore" => {
                        std::thread::sleep(Duration::from_millis(1500));
                        break;
                    }
                    _ => DocBuf::from_doc(&doc! { "ok": 1.0 }).unwrap(),
                };
                s.write_all(&message(id, reply.as_bytes())).unwrap();
            }
        }
    });
    let mut o = ChangeStreamOptions::new();
    o.max_await_time(Duration::from_millis(50)).server_timeout(Duration::from_millis(200));
    let mut s = Conn::connect_config(&cfg(port)).unwrap().watch("db", "c", &o).unwrap();
    let t = Instant::now();
    // Silence, a resume on a new connection, silence again: an error, in
    // about two server timeouts.
    let r = s.next();
    assert!(r.is_err(), "{:?}", r.map(|e| e.map(|e| e.doc().to_string())));
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    assert!(s.is_ended());
    drop(s);
    server.join().unwrap();
}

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
        match rng.below(5) {
            0 => v[at] ^= 1 << rng.below(8),
            1 => v[at] = rng.next() as u8,
            2 => v.truncate(at),
            3 => {
                let n = [0u32, 1, 4, 5, 0x7fff_ffff, 0xffff_ffff][rng.below(6)];
                let at = at.min(v.len().saturating_sub(4));
                if v.len() >= 4 {
                    v[at..at + 4].copy_from_slice(&n.to_le_bytes());
                }
            }
            _ => {
                let end = (at + rng.below(32)).min(v.len());
                v.drain(at..end);
            }
        }
    }
    v
}

#[test]
fn broken_replies_never_panic() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(200);
    for seed in 1..=cases {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            // Up to the first connection and one resume.
            for _ in 0..2 {
                let Ok((mut s, _)) = l.accept() else { return };
                s.set_read_timeout(Some(Duration::from_millis(300))).ok();
                let mut n = 0;
                while let Some((id, body)) = request(&mut s) {
                    let cmd = body.as_doc().first_key().unwrap().unwrap().to_string();
                    let body = match cmd.as_str() {
                        "hello" | "isMaster" => hello(),
                        "aggregate" => batch(true, 5, 1, 1 + rng.below(4) as i32),
                        "getMore" => batch(false, if n > 3 { 0 } else { 5 }, 10 + n, rng.below(4) as i32),
                        _ => DocBuf::from_doc(&doc! { "ok": 1.0 }).unwrap(),
                    };
                    n += 1;
                    let mut reply = message(id, body.as_bytes());
                    if cmd != "hello" && cmd != "isMaster" && rng.below(3) == 0 {
                        reply = if rng.below(2) == 0 {
                            mutate(&mut rng, reply)
                        } else {
                            message(id, &mutate(&mut rng, body.into_bytes()))
                        };
                    }
                    if s.write_all(&reply).is_err() {
                        break;
                    }
                }
            }
        });
        let mut o = ChangeStreamOptions::new();
        o.max_await_time(Duration::from_millis(20)).server_timeout(Duration::from_millis(200));
        let t = Instant::now();
        if let Ok(mut s) = Conn::connect_config(&cfg(port)).unwrap().watch("db", "c", &o) {
            for _ in 0..30 {
                match s.next() {
                    Ok(Some(ev)) => {
                        let _ = ev.doc().to_string();
                        let _ = (ev.op(), ev.table().table.len(), ev.document_key(), ev.full_document());
                        let _ = (ev.update_description(), ev.cluster_time(), ev.resume_token());
                    }
                    Ok(None) | Err(_) => break,
                }
            }
            let _ = s.resume_token();
        }
        assert!(t.elapsed() < Duration::from_secs(10), "seed {seed}: {:?}", t.elapsed());
        // Lets a server waiting for a resume's connection go.
        drop(TcpStream::connect(("127.0.0.1", port)));
        server.join().unwrap();
    }
}
