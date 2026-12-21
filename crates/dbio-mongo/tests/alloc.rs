//! Once warm, the common operations allocate nothing. Counted with a global
//! allocator; skipped unless MONGO_URL is set.

use dbio_mongo::bson::{Doc, Document, ObjectId, Writer};
use dbio_mongo::{Config, Conn, FindOptions, arr, doc};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counting;
// Counted on the thread that asks, so that tests running side by side,
// and the monitor's thread, do not count in each other's.
thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static ON: Cell<bool> = const { Cell::new(false) };
}

fn on(x: bool) {
    ON.with(|o| o.set(x));
}

fn counted() -> u64 {
    ALLOCS.with(|a| a.get())
}

fn reset() {
    ALLOCS.with(|a| a.set(0));
}

fn count() {
    // `try_with`: a thread's locals may be gone while it ends.
    if ON.try_with(|o| o.get()).unwrap_or(false) {
        let _ = ALLOCS.try_with(|a| a.set(a.get() + 1));
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        count();
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

/// Runs `f` a few times to warm up, then counts what 100 more runs allocate.
fn allocs(mut f: impl FnMut(i32)) -> u64 {
    for i in 0..10 {
        f(i);
    }
    reset();
    on(true);
    for i in 0..100 {
        f(i);
    }
    on(false);
    counted()
}

/// The benchmark's document.
struct Item<'a> {
    id: i32,
    name: &'a str,
    amount: f64,
    tags: [&'a str; 2],
}

impl Document for Item<'_> {
    fn write_fields(&self, w: &mut Writer<'_>) {
        w.int32("_id", self.id);
        w.string("name", self.name);
        w.double("amount", self.amount);
        w.array("tags", self.tags);
    }
}

fn read(d: Doc<'_>) -> (i32, usize, f64, usize) {
    let tags: dbio_mongo::bson::Array = d.get("tags").unwrap();
    (d.get("_id").unwrap(), d.get::<&str>("name").unwrap().len(), d.get("amount").unwrap(), tags.len())
}

const DB: &str = "dbio_test";

// One test, so the counter sees one thread only.
#[test]
fn steady_state_allocates_nothing() {
    let Some(url) = std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty()) else { return };
    let cfg: Config = url.parse().unwrap();
    steady_state(&cfg);
    #[cfg(feature = "kinetio")]
    kinetio_steady_state(&cfg);
}

fn steady_state(cfg: &Config) {
    let mut c = Conn::connect_config(cfg).unwrap();
    let name = format!("alloc_{}", std::process::id());
    let sink = format!("alloc_sink_{}", std::process::id());
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    let docs: Vec<Item> =
        (0..1000).map(|i| Item { id: i, name: "customer", amount: i as f64 * 1.5, tags: ["a", "b"] }).collect();
    assert_eq!(t.insert_many(&docs).unwrap(), 1000);

    let n = allocs(|i| {
        let d = t.find_one(&doc! { "_id": i }).unwrap().unwrap();
        assert_eq!(read(d).0, i);
    });
    assert_eq!(n, 0, "find_one");

    let n = allocs(|_| {
        let mut cur = t.find(&doc! {}).unwrap();
        let mut k = 0;
        while let Some(d) = cur.next().unwrap() {
            read(d);
            k += 1;
        }
        assert_eq!(k, 1000);
    });
    assert_eq!(n, 0, "find 1000, with getMore");

    let opts = FindOptions { batch_size: 10, ..Default::default() };
    let n = allocs(|_| {
        let mut cur = t.find_with(&doc! {}, &opts).unwrap();
        for _ in 0..15 {
            cur.next().unwrap().unwrap();
        }
    });
    assert_eq!(n, 0, "a cursor dropped part-way, killed with the next request");

    let n = allocs(|i| {
        let r = t.update_one(&doc! { "_id": i }, &doc! { "$set": { "name": "updated" } }).unwrap();
        assert_eq!(r.matched, 1);
    });
    assert_eq!(n, 0, "update_one");

    let n = allocs(|i| {
        assert_eq!(t.count(&doc! { "_id": { "$lt": i } }).unwrap(), i as u64);
    });
    assert_eq!(n, 0, "count");

    let n = allocs(|_| {
        let mut cur = t.aggregate(&arr![{ "$group": { "_id": "$name", "n": { "$sum": 1 } } }]).unwrap();
        while cur.next().unwrap().is_some() {}
    });
    assert_eq!(n, 0, "aggregate");

    let mut s = c.collection(DB, &sink);
    s.drop().unwrap();
    let n = allocs(|i| {
        s.insert_many(docs.iter().map(|d| Item { id: d.id + 1000 * (i + 1), ..*d })).unwrap();
        s.delete_many(&doc! {}).unwrap();
    });
    assert_eq!(n, 0, "insert_many 1000 and delete_many");

    let n = allocs(|i| {
        s.insert_one(&doc! { "_id": ObjectId::new(), "n": i, "tags": ["x", "y"] }).unwrap();
    });
    assert_eq!(n, 0, "insert_one");

    let n = allocs(|_| c.ping().unwrap());
    assert_eq!(n, 0, "ping");

    if !c.server_info().set_name.is_empty() {
        let n = allocs(|i| {
            let mut tx = c.transaction().unwrap();
            tx.collection(DB, &sink).insert_one(&doc! { "_id": ObjectId::new(), "n": i }).unwrap();
            tx.collection(DB, &name).update_one(&doc! { "_id": i }, &doc! { "$set": { "tx": i } }).unwrap();
            tx.commit().unwrap();
            let mut tx = c.transaction().unwrap();
            tx.collection(DB, &sink).insert_one(&doc! { "_id": ObjectId::new(), "n": i }).unwrap();
            tx.abort().unwrap();
        });
        assert_eq!(n, 0, "transactions");
    }

    let bucket = format!("alloc_fs_{}", std::process::id());
    let data: Vec<u8> = (0..50_000u32).map(|i| i as u8).collect();
    let mut out = Vec::with_capacity(64 * 1024);
    let n = allocs(|_| {
        let mut fs = c.gridfs(DB, &bucket).chunk_size(4096);
        let id = fs.upload("f", &data).unwrap();
        out.clear();
        assert_eq!(fs.download(id, &mut out).unwrap(), Some(data.len() as u64));
        assert!(fs.delete(id).unwrap());
    });
    assert_eq!(n, 0, "GridFS upload, download, delete");
    c.gridfs(DB, &bucket).drop().unwrap();

    for comp in [dbio_mongo::Compressor::Snappy, dbio_mongo::Compressor::Zlib, dbio_mongo::Compressor::Zstd] {
        let mut zc = cfg.clone();
        zc.compressors(&[comp]);
        let mut z = Conn::connect_config(&zc).unwrap();
        assert_eq!(z.server_info().compressor, Some(comp));
        let mut t = z.collection(DB, &name);
        let n = allocs(|i| {
            let d = t.find_one(&doc! { "_id": i }).unwrap().unwrap();
            assert_eq!(read(d).0, i);
            let mut cur = t.find(&doc! {}).unwrap();
            while cur.next().unwrap().is_some() {}
            drop(cur);
            t.update_one(&doc! { "_id": i }, &doc! { "$set": { "z": i } }).unwrap();
        });
        assert_eq!(n, 0, "compressed {comp:?}");
    }

    let n = allocs(|_| {
        let d = c.run_command("admin", &doc! { "ping": 1 }).unwrap();
        assert!(d.contains("ok").unwrap());
    });
    assert_eq!(n, 0, "run_command");

    let n = allocs(|_| {
        let e = c.run_command(DB, &doc! { "noSuchCommand": 1 }).unwrap_err();
        assert!(e.as_db().is_some());
    });
    // An error and its name and message, the server's, kept in it.
    assert!(n <= 300, "error: {n}");

    c.collection(DB, &name).drop().unwrap();
    c.collection(DB, &sink).drop().unwrap();
}

/// The same paths on the kinetio API, which share the protocol code, and
/// kinetio's own I/O, which allocates nothing per operation either.
#[cfg(feature = "kinetio")]
fn kinetio_steady_state(cfg: &Config) {
    use dbio_mongo::kinetio::Conn;
    kinetio::block_on(async {
        let mut c = Conn::connect_config(cfg).await.unwrap();
        let name = format!("kalloc_{}", std::process::id());
        let mut t = c.collection(DB, &name);
        t.drop().await.unwrap();
        let docs: Vec<Item> =
            (0..1000).map(|i| Item { id: i, name: "customer", amount: i as f64 * 1.5, tags: ["a", "b"] }).collect();
        t.insert_many(&docs).await.unwrap();
        let rs = !c.server_info().set_name.is_empty();
        let bucket = format!("kalloc_fs_{}", std::process::id());
        let data: Vec<u8> = (0..50_000u32).map(|i| i as u8).collect();
        let mut out = Vec::with_capacity(64 * 1024);
        let mut t = c.collection(DB, &name);

        // Warm, then count, by hand: the closures of `allocs` cannot await.
        for round in 0..2 {
            if round == 1 {
                reset();
                on(true);
            }
            for i in 0..50 {
                let d = t.find_one(&doc! { "_id": i }).await.unwrap().unwrap();
                assert_eq!(read(d).0, i);
                t.update_one(&doc! { "_id": i }, &doc! { "$set": { "name": "k" } }).await.unwrap();
            }
            for _ in 0..5 {
                let mut cur = t.find(&doc! {}).await.unwrap();
                let mut k = 0;
                while let Some(d) = cur.next().await.unwrap() {
                    read(d);
                    k += 1;
                }
                assert_eq!(k, 1000);
                drop(cur);
                let mut cur =
                    t.find_with(&doc! {}, &FindOptions { batch_size: 10, ..Default::default() }).await.unwrap();
                cur.next().await.unwrap().unwrap();
            }
            t.insert_many(docs.iter().map(|d| Item { id: d.id + 1000, ..*d })).await.unwrap();
            t.delete_many(&doc! { "_id": { "$gte": 1000 } }).await.unwrap();
            if rs {
                for i in 0..10 {
                    let mut tx = c.transaction().unwrap();
                    tx.collection(DB, &name)
                        .update_one(&doc! { "_id": i }, &doc! { "$set": { "tx": i } })
                        .await
                        .unwrap();
                    tx.commit().await.unwrap();
                }
            }
            let mut fs = c.gridfs(DB, &bucket).chunk_size(4096);
            for _ in 0..5 {
                let id = fs.upload("f", &data).await.unwrap();
                out.clear();
                fs.download(id, &mut out).await.unwrap();
                fs.delete(id).await.unwrap();
            }
            t = c.collection(DB, &name);
        }
        on(false);
        assert_eq!(counted(), 0, "kinetio");
        t.drop().await.unwrap();
        c.gridfs(DB, &bucket).drop().await.unwrap();
    });
}

/// Encrypting, storing, reading back and decrypting a field, once the data
/// key is cached: nothing allocated.
#[cfg(feature = "csfle")]
#[test]
fn csfle_allocates_nothing() {
    use dbio_mongo::bson::Binary;
    use dbio_mongo::csfle::{Algorithm, ClientEncryption, Decrypted, Encrypted};
    let Ok(url) = std::env::var("MONGO_URL") else { return };
    let mut c = Conn::connect(&url).unwrap();
    let vault = format!("dbio_test.alloc_vault_{}", std::process::id());
    let coll = format!("alloc_csfle_{}", std::process::id());
    let mut ce = ClientEncryption::new(&vault, [3; 96]).unwrap();
    let key = c.create_data_key(&mut ce, &[]).unwrap();
    let (mut enc, mut dec) = (Encrypted::new(), Decrypted::new());
    let mut out = [0u8; 256];
    c.collection("dbio_test", &coll).insert_one(&doc! { "_id": 1 }).unwrap();
    let n = allocs(|i| {
        c.encrypt_into(&mut ce, &i, Algorithm::Random, key, &mut enc).unwrap();
        let mut t = c.collection("dbio_test", &coll);
        t.replace_one(&doc! { "_id": 1 }, &doc! { "_id": 1, "v": &enc }).unwrap();
        let d = t.find_one(&doc! { "_id": 1 }).unwrap().unwrap();
        let b: Binary<'_> = d.get("v").unwrap();
        let len = b.bytes.len();
        out[..len].copy_from_slice(b.bytes);
        c.decrypt_into(&mut ce, Binary { subtype: 6, bytes: &out[..len] }, &mut dec).unwrap();
        assert_eq!(dec.get::<i32>().unwrap(), i);
    });
    assert_eq!(n, 0, "csfle allocated {n} times in 100 runs");

    #[cfg(feature = "kinetio")]
    kinetio::block_on(async {
        let mut c = dbio_mongo::kinetio::Conn::connect(&url).await.unwrap();
        let mut ce = ClientEncryption::new(&vault, [3; 96]).unwrap();
        let mut n = 0;
        for round in 0..2 {
            reset();
            on(round == 1);
            for i in 0..50 {
                c.encrypt_into(&mut ce, &i, Algorithm::Deterministic, key, &mut enc).await.unwrap();
                c.decrypt_into(&mut ce, enc.binary(), &mut dec).await.unwrap();
                assert_eq!(dec.get::<i32>().unwrap(), i);
            }
            on(false);
            n = counted();
        }
        assert_eq!(n, 0, "kinetio csfle allocated {n} times in 50 runs");
    });

    // Automatic encryption, once the schema and the key are known: the
    // command marked by mongocryptd, encrypted, sent, and its reply
    // decrypted, with nothing allocated.
    if let Ok(cu) = std::env::var("MONGOCRYPTD_URL") {
        use dbio_mongo::auto::AutoEncryption;
        let mut cryptd = Conn::connect(&cu).unwrap();
        let mut ae = AutoEncryption::new(ClientEncryption::new(&vault, [3; 96]).unwrap());
        let k = Binary { subtype: 4, bytes: &key };
        ae.schema(
            &format!("dbio_test.{coll}"),
            &doc! { "bsonType": "object", "properties": { "v": { "encrypt": {
            "keyId": [k], "bsonType": "int", "algorithm": "AEAD_AES_256_CBC_HMAC_SHA_512-Deterministic" } } } },
        )
        .unwrap();
        let n = allocs(|i| {
            c.run_encrypted(
                &mut ae,
                &mut cryptd,
                "dbio_test",
                &doc! {
                "update": coll.as_str(), "updates": [ { "q": { "_id": 1 }, "u": { "_id": 1, "v": i } } ] },
            )
            .unwrap();
            let r = c
                .run_encrypted(&mut ae, &mut cryptd, "dbio_test", &doc! { "find": coll.as_str(), "filter": { "v": i } })
                .unwrap();
            let cur: dbio_mongo::bson::Doc<'_> = r.get("cursor").unwrap();
            let b: dbio_mongo::bson::Array<'_> = cur.get("firstBatch").unwrap();
            assert_eq!(b.docs().next().unwrap().unwrap().get::<i32>("v").unwrap(), i);
        });
        assert_eq!(n, 0, "automatic encryption allocated {n} times in 100 runs");
    }
    c.run_command("dbio_test", &doc! { "drop": coll.as_str() }).ok();
}

/// A pool behind a monitor lends and takes back with no allocation: the
/// monitor's check takes a lock and compares an address.
#[test]
fn monitored_pool_allocates_nothing() {
    let Ok(url) = std::env::var("MONGO_URL") else { return };
    let m = std::sync::Arc::new(dbio_mongo::Monitor::start_url(&url).unwrap());
    assert!(m.wait_ready(std::time::Duration::from_secs(10)));
    let pool = dbio_mongo::pool_monitored(m, dbio_mongo::PoolConfig::default());
    let n = allocs(|_| {
        let mut c = pool.get().unwrap();
        c.ping().unwrap();
    });
    assert_eq!(n, 0, "a monitored pool allocated {n} times in 100 runs");
}
