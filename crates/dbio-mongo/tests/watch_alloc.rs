//! Once warm, reading a change stream allocates nothing. Counted with a
//! global allocator, against a fake server that answers from replies built
//! beforehand (so it allocates nothing itself), and against MONGO_URL when
//! it names a replica set.

use dbio_mongo::bson::{DocBuf, Timestamp};
use dbio_mongo::watch::ChangeStreamOptions;
use dbio_mongo::{Config, Conn, doc};
use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if ON.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

fn message(body: &[u8]) -> Vec<u8> {
    let mut m = Vec::with_capacity(21 + body.len());
    m.extend_from_slice(&((21 + body.len()) as i32).to_le_bytes());
    m.extend_from_slice(&1i32.to_le_bytes());
    m.extend_from_slice(&0i32.to_le_bytes());
    m.extend_from_slice(&2013i32.to_le_bytes());
    m.extend_from_slice(&0u32.to_le_bytes());
    m.push(0);
    m.extend_from_slice(body);
    m
}

fn batch(first: bool, n: i32) -> Vec<u8> {
    let evs: Vec<DocBuf> = (0..n)
        .map(|i| {
            DocBuf::from_doc(&doc! {
                "_id": { "_data": "8265A1B2C3000000012B022C0100296E5A1004" },
                "operationType": "update",
                "clusterTime": Timestamp { time: 1_700_000_000, increment: i as u32 },
                "ns": { "db": "db", "coll": "c" },
                "documentKey": { "_id": i },
                "updateDescription": { "updatedFields": { "name": "x" }, "removedFields": [] },
            })
            .unwrap()
        })
        .collect();
    let key = if first { "firstBatch" } else { "nextBatch" };
    let body = DocBuf::from_doc(&doc! {
        "cursor": { key: evs, "id": 9i64, "ns": "db.c", "postBatchResumeToken": { "_data": "8265A1B2C3000000022B0429296E1404" } },
        "operationTime": Timestamp { time: 1_700_000_000, increment: 0 },
        "ok": 1.0,
    })
    .unwrap();
    message(body.as_bytes())
}

#[test]
fn reading_events_allocates_nothing() {
    fake();
    live();
}

fn fake() {
    let hello = message(
        DocBuf::from_doc(&doc! {
            "isWritablePrimary": true, "maxBsonObjectSize": 16 << 20, "maxMessageSizeBytes": 48_000_000,
            "maxWriteBatchSize": 100_000, "maxWireVersion": 25, "minWireVersion": 0, "setName": "rs0", "ok": 1.0,
        })
        .unwrap()
        .as_bytes(),
    );
    let mut first = batch(true, 3);
    let mut more = batch(false, 5);
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut s, _) = l.accept().unwrap();
        let mut hello = hello;
        let mut buf = [0u8; 4096];
        loop {
            if s.read_exact(&mut buf[..4]).is_err() {
                return;
            }
            let n = i32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
            if s.read_exact(&mut buf[4..n]).is_err() {
                return;
            }
            let id = &buf[4..8];
            // The command's name: the body's first key, after its length
            // and type byte.
            let key = &buf[26..];
            let reply = if key.starts_with(b"hello\0") || key.starts_with(b"isMaster\0") {
                &mut hello
            } else if key.starts_with(b"aggregate\0") {
                &mut first
            } else {
                &mut more
            };
            reply[8..12].copy_from_slice(id);
            if s.write_all(reply).is_err() {
                return;
            }
        }
    });
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).io_timeout(Some(Duration::from_secs(5)));
    let mut o = ChangeStreamOptions::new();
    o.max_await_time(Duration::from_millis(10));
    let mut s = Conn::connect_config(&cfg).unwrap().watch("db", "c", &o).unwrap();
    let mut read = |n: usize| {
        let mut sum = 0i64;
        for _ in 0..n {
            let ev = s.next().unwrap().unwrap();
            sum += i64::from(ev.document_key().unwrap().get::<i32>("_id").unwrap());
            sum += ev.update_description().unwrap().updated_fields.get::<&str>("name").unwrap().len() as i64;
            sum += i64::from(ev.cluster_time().unwrap().increment);
            assert_eq!(ev.table().table, "c");
        }
        assert!(s.resume_token_doc().is_some());
        sum
    };
    read(50);
    ON.store(true, Ordering::SeqCst);
    let sum = read(1000);
    ON.store(false, Ordering::SeqCst);
    assert!(sum > 0);
    let n = ALLOCS.swap(0, Ordering::SeqCst);
    assert_eq!(n, 0, "{n} allocations for 1000 events and 200 getMores");
    drop(s);
    server.join().unwrap();
}

fn live() {
    let Some(url) = std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&url).unwrap();
    if c.server_info().set_name.is_empty() && !c.server_info().is_mongos {
        return;
    }
    let name = format!("watch_alloc_{}", std::process::id());
    let mut o = ChangeStreamOptions::new();
    o.max_await_time(Duration::from_millis(100));
    let mut s = Conn::connect(&url).unwrap().watch("dbio_test", &name, &o).unwrap();
    let mut t = c.collection("dbio_test", &name);
    let mut round = |i: i32| {
        t.insert_one(&doc! { "_id": i, "name": "x" }).unwrap();
        t.update_one(&doc! { "_id": i }, &doc! { "$set": { "name": "y" } }).unwrap();
        t.delete_one(&doc! { "_id": i }).unwrap();
        let mut sum = 0;
        for _ in 0..3 {
            let ev = s.next().unwrap().unwrap();
            sum += ev.document_key().unwrap().get::<i32>("_id").unwrap();
            sum += ev.operation_type().len() as i32;
        }
        assert!(sum > 0);
    };
    for i in 0..20 {
        round(i);
    }
    ON.store(true, Ordering::SeqCst);
    for i in 20..120 {
        round(i);
    }
    ON.store(false, Ordering::SeqCst);
    let n = ALLOCS.swap(0, Ordering::SeqCst);
    assert_eq!(n, 0, "{n} allocations for 300 changes, with their writes");
    c.collection("dbio_test", &name).drop().unwrap();
}
