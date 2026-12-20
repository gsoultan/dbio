//! Tests against a running server. They are skipped unless MONGO_URL is
//! set, e.g. `mongodb://dbio:dbio@127.0.0.1:27017/dbio_test?authSource=admin`.

use std::time::Duration;

use dbio_mongo::bson::{
    Array, Binary, Bson, DateTime, Decimal128, Doc, DocBuf, Document, FromDoc, MaxKey, MinKey, Null, ObjectId, Regex,
    Timestamp, Writer,
};
use dbio_mongo::{Config, Conn, Error, FindOptions, Mechanism, PoolConfig, UpdateOptions, arr, code, doc};

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Option<Conn> {
    match url() {
        Some(u) => Some(Conn::connect(&u).unwrap()),
        None => {
            eprintln!("MONGO_URL not set; skipping");
            None
        }
    }
}

/// A collection name of its own for each test.
fn coll_name() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

const DB: &str = "dbio_test";

#[derive(Debug, PartialEq)]
struct Item {
    id: i32,
    name: String,
    amount: f64,
    tags: Vec<String>,
}

impl Document for Item {
    fn write_fields(&self, w: &mut Writer<'_>) {
        w.int32("_id", self.id);
        w.string("name", &self.name);
        w.double("amount", self.amount);
        w.array("tags", &self.tags);
    }
}

impl FromDoc for Item {
    fn from_doc(d: Doc<'_>) -> dbio_mongo::Result<Self> {
        Ok(Item { id: d.get("_id")?, name: d.get("name")?, amount: d.get("amount")?, tags: d.get("tags")? })
    }
}

#[test]
fn connects_and_pings() {
    let Some(mut c) = conn() else { return };
    c.ping().unwrap();
    let s = c.server_info();
    assert!(s.max_wire_version >= 8);
    assert!(s.writable);
    assert_eq!(s.max_bson_object_size, 16 << 20);
    assert_eq!(c.default_db(), DB);
    let r = c.run_command("admin", &doc! { "buildInfo": 1 }).unwrap();
    let v: &str = r.get("version").unwrap();
    assert!(v.starts_with(char::is_numeric), "{v}");
    c.close().unwrap();
}

#[test]
fn crud() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    let id = ObjectId::new();
    t.insert_one(&doc! { "_id": id, "name": "widget", "n": 1, "tags": ["a", "b"], "dims": { "w": 2.5 } }).unwrap();
    let d = t.find_one(&doc! { "_id": id }).unwrap().unwrap();
    assert_eq!(d.get::<ObjectId>("_id").unwrap(), id);
    assert_eq!(d.get::<&str>("name").unwrap(), "widget");
    assert_eq!(d.get::<Vec<String>>("tags").unwrap(), ["a", "b"]);
    assert_eq!(d.get::<Doc>("dims").unwrap().get::<f64>("w").unwrap(), 2.5);
    assert!(t.find_one(&doc! { "_id": 0 }).unwrap().is_none());

    let r = t.update_one(&doc! { "_id": id }, &doc! { "$inc": { "n": 41 } }).unwrap();
    assert_eq!((r.matched, r.modified, r.upserted), (1, 1, 0));
    let r = t.update_one(&doc! { "_id": 0 }, &doc! { "$set": { "x": 1 } }).unwrap();
    assert_eq!((r.matched, r.modified), (0, 0));
    let r = t
        .update_one_with(
            &doc! { "_id": 7 },
            &doc! { "$set": { "x": 1 } },
            &UpdateOptions { upsert: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(r.upserted, 1);
    // A pipeline update.
    let r = t.update_many(&doc! {}, &arr![{ "$set": { "seen": true } }]).unwrap();
    assert_eq!(r.modified, 2);

    let d = t.find_one_and_update(&doc! { "_id": id }, &doc! { "$inc": { "n": 1 } }, true).unwrap().unwrap();
    assert_eq!(d.get::<i32>("n").unwrap(), 43);
    let d = t.find_one_and_update(&doc! { "_id": id }, &doc! { "$inc": { "n": 1 } }, false).unwrap().unwrap();
    assert_eq!(d.get::<i32>("n").unwrap(), 43);
    let d = t.find_one_and_replace(&doc! { "_id": 7 }, &doc! { "name": "seven" }, true).unwrap().unwrap();
    assert_eq!(d.get::<&str>("name").unwrap(), "seven");
    let r = t.replace_one(&doc! { "_id": 7 }, &doc! { "name": "SEVEN" }).unwrap();
    assert_eq!(r.modified, 1);
    assert_eq!(t.count(&doc! {}).unwrap(), 2);
    assert_eq!(t.estimated_count().unwrap(), 2);
    let d = t.find_one_and_delete(&doc! { "_id": 7 }).unwrap().unwrap();
    assert_eq!(d.get::<&str>("name").unwrap(), "SEVEN");
    assert!(t.find_one_and_delete(&doc! { "_id": 7 }).unwrap().is_none());
    assert_eq!(t.delete_one(&doc! { "_id": id }).unwrap(), 1);
    assert_eq!(t.delete_many(&doc! {}).unwrap(), 0);
    t.drop().unwrap();
    t.drop().unwrap();
}

#[test]
fn many_documents_and_cursors() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    let items: Vec<Item> = (0..1000)
        .map(|i| Item { id: i, name: format!("item{i}"), amount: i as f64 * 1.5, tags: vec!["x".into(), "y".into()] })
        .collect();
    assert_eq!(t.insert_many(&items).unwrap(), 1000);
    assert_eq!(t.count(&doc! { "amount": { "$gte": 750.0 } }).unwrap(), 500);

    // Small batches: the cursor fetches the rest with getMore.
    let sort = doc! { "_id": 1 };
    let opts = FindOptions { sort: Some(&sort), batch_size: 64, ..Default::default() };
    let mut cur = t.find_with(&doc! {}, &opts).unwrap();
    assert_ne!(cur.id(), 0);
    let mut n = 0;
    while let Some(d) = cur.next().unwrap() {
        let item = Item::from_doc(d).unwrap();
        assert_eq!(item, items[n]);
        n += 1;
    }
    assert_eq!(n, 1000);
    assert_eq!(cur.id(), 0);
    drop(cur);

    let all: Vec<Item> = t.find(&doc! { "_id": { "$lt": 10 } }).unwrap().all().unwrap();
    assert_eq!(all.len(), 10);
    let proj = doc! { "name": 1, "_id": 0 };
    let opts = FindOptions { projection: Some(&proj), skip: 5, limit: 3, sort: Some(&sort), ..Default::default() };
    let mut cur = t.find_with(&doc! {}, &opts).unwrap();
    let d = cur.next().unwrap().unwrap();
    assert_eq!(d.get::<&str>("name").unwrap(), "item5");
    assert!(!d.contains("_id").unwrap());
    assert!(cur.next().unwrap().is_some());
    assert!(cur.next().unwrap().is_some());
    assert!(cur.next().unwrap().is_none());
    drop(cur);
    let one: Item = t.find_one_as(&doc! { "_id": 3 }).unwrap().unwrap();
    assert_eq!(one, items[3]);

    let mut cur = t
        .aggregate(&arr![
            { "$match": { "_id": { "$lt": 100 } } },
            { "$group": { "_id": Null, "sum": { "$sum": "$amount" }, "n": { "$sum": 1 } } },
        ])
        .unwrap();
    let d = cur.next().unwrap().unwrap();
    assert_eq!(d.get::<f64>("sum").unwrap(), (0..100).map(|i| i as f64 * 1.5).sum::<f64>());
    assert_eq!(d.get::<i32>("n").unwrap(), 100);
    drop(cur);
    let v = t.distinct("tags", &doc! {}).unwrap();
    assert_eq!(v.iter_as::<&str>().collect::<Result<Vec<_>, _>>().unwrap(), ["x", "y"]);
    t.drop().unwrap();
}

#[test]
fn a_dropped_cursor_is_killed_with_the_next_request() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    t.insert_many((0..500).map(|i| doc! { "_id": i })).unwrap();
    let opts = FindOptions { batch_size: 10, ..Default::default() };
    let mut cur = t.find_with(&doc! {}, &opts).unwrap();
    let id = cur.id();
    assert_ne!(id, 0);
    assert!(cur.next().unwrap().is_some());
    drop(cur);
    // The kill goes ahead of this request, and is gone by its reply.
    assert_eq!(t.count(&doc! {}).unwrap(), 500);
    let e = c.run_command(DB, &doc! { "getMore": id, "collection": name.as_str() }).unwrap_err();
    assert_eq!(e.code(), Some(code::CURSOR_NOT_FOUND), "{e}");
    c.collection(DB, &name).drop().unwrap();
}

#[test]
fn server_errors_leave_the_connection_good() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    t.insert_one(&doc! { "_id": 1 }).unwrap();
    let e = t.insert_one(&doc! { "_id": 1 }).unwrap_err();
    assert!(e.is_duplicate_key(), "{e}");
    assert!(!e.is_fatal());
    match &e {
        Error::Write(w) => assert_eq!((w.index, w.n), (0, 0)),
        e => panic!("{e}"),
    }
    // Ordered: stops at the duplicate, the two before it written.
    let e = t.insert_many([doc! { "_id": 2 }, doc! { "_id": 3 }, doc! { "_id": 1 }, doc! { "_id": 4 }]).unwrap_err();
    match &e {
        Error::Write(w) => assert_eq!((w.index, w.n, w.code), (2, 2, code::DUPLICATE_KEY)),
        e => panic!("{e}"),
    }
    assert_eq!(t.count(&doc! {}).unwrap(), 3);
    // Unordered: goes on past it.
    let e = t.insert_many_unordered([doc! { "_id": 1 }, doc! { "_id": 5 }, doc! { "_id": 6 }]).unwrap_err();
    match &e {
        Error::Write(w) => assert_eq!((w.index, w.n), (0, 2)),
        e => panic!("{e}"),
    }
    assert_eq!(t.count(&doc! {}).unwrap(), 5);
    let e = c.run_command(DB, &doc! { "noSuchCommand": 1 }).unwrap_err();
    assert_eq!(e.code(), Some(code::COMMAND_NOT_FOUND));
    assert!(e.as_db().unwrap().code_name == "CommandNotFound");
    let e = c.collection(DB, &name).find(&doc! { "$bad": 1 }).err().unwrap();
    assert!(e.as_db().is_some(), "{e}");
    // Refused before anything is sent.
    let e = c.collection(DB, &name).insert_one(&doc! { "a\0b": 1 }).unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    let e = c.collection(DB, &name).insert_one(&doc! { "a": u64::MAX }).unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    c.ping().unwrap();
    assert_eq!(c.collection(DB, &name).count(&doc! {}).unwrap(), 5);
    c.collection(DB, &name).drop().unwrap();
}

#[test]
fn types_round_trip_through_the_server() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    let oid = ObjectId::new();
    let now = DateTime::now();
    let dec = Decimal128([0x39, 0x30, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x3C, 0x30]);
    t.insert_one(&doc! {
        "_id": 1, "i32": -5i32, "i64": 1i64 << 40, "f": 0.25, "s": "żółw 🐢", "b": false, "null": Null,
        "oid": oid, "date": now, "bin": Binary { subtype: 0x80, bytes: b"\x00\xff" }, "re": Regex { pattern: "^x", options: "im" },
        "ts": Timestamp { time: 1, increment: 2 }, "dec": dec, "min": MinKey, "max": MaxKey,
        "arr": [1, "a", [true], { "k": Null }], "empty_doc": {}, "empty_arr": [],
        "long_str": "x".repeat(100_000),
    })
    .unwrap();
    let d = t.find_one(&doc! { "_id": 1 }).unwrap().unwrap();
    assert_eq!(d.get::<i32>("i32").unwrap(), -5);
    assert_eq!(d.get::<i64>("i64").unwrap(), 1 << 40);
    assert_eq!(d.get::<f64>("f").unwrap(), 0.25);
    assert_eq!(d.get::<&str>("s").unwrap(), "żółw 🐢");
    assert!(!d.get::<bool>("b").unwrap());
    assert_eq!(d.value("null").unwrap(), Some(Bson::Null));
    assert_eq!(d.get::<ObjectId>("oid").unwrap(), oid);
    assert_eq!(d.get::<DateTime>("date").unwrap(), now);
    assert_eq!(d.get::<Binary>("bin").unwrap(), Binary { subtype: 0x80, bytes: b"\x00\xff" });
    assert_eq!(d.get::<Regex>("re").unwrap(), Regex { pattern: "^x", options: "im" });
    assert_eq!(d.get::<Timestamp>("ts").unwrap(), Timestamp { time: 1, increment: 2 });
    assert_eq!(d.get::<Decimal128>("dec").unwrap().to_string(), "123.45");
    assert_eq!(d.value("min").unwrap(), Some(Bson::MinKey));
    assert_eq!(d.value("max").unwrap(), Some(Bson::MaxKey));
    let a: Array = d.get("arr").unwrap();
    assert_eq!(a.len(), 4);
    assert!(d.get::<Doc>("empty_doc").unwrap().is_empty());
    assert!(d.get::<Array>("empty_arr").unwrap().is_empty());
    assert_eq!(d.get::<&str>("long_str").unwrap().len(), 100_000);
    // A document read back is written back as it is.
    let copy = d.to_doc_buf();
    t.delete_one(&doc! { "_id": 1 }).unwrap();
    t.insert_one(&copy).unwrap();
    let again = t.find_one(&doc! { "_id": 1 }).unwrap().unwrap().to_doc_buf();
    assert_eq!(again, copy);
    let text = again.to_string();
    assert!(text.contains("\"$numberDecimal\": \"123.45\""), "{text}");
    t.drop().unwrap();
}

#[test]
fn large_inserts_split_across_messages() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.drop().unwrap();
    // 60 documents of 1 MB: more than one 48 MB message holds.
    let big = "y".repeat(1 << 20);
    assert_eq!(t.insert_many((0..60).map(|i| doc! { "_id": i, "s": big.as_str() })).unwrap(), 60);
    // More documents than one write command takes.
    let max = c.server_info().max_write_batch_size;
    let mut t = c.collection(DB, &name);
    assert_eq!(t.insert_many((0..max as i64 + 10).map(|i| doc! { "n": i })).unwrap(), max as u64 + 10);
    assert_eq!(t.count(&doc! {}).unwrap(), max as u64 + 70);
    // Larger than the server stores: refused unsent.
    let huge = "z".repeat(17 << 20);
    let e = t.insert_one(&doc! { "s": huge.as_str() }).unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    // The big replies come back whole.
    let mut cur = t.find(&doc! { "s": { "$exists": true } }).unwrap();
    let mut n = 0;
    while let Some(d) = cur.next().unwrap() {
        assert_eq!(d.get::<&str>("s").unwrap().len(), 1 << 20);
        n += 1;
    }
    assert_eq!(n, 60);
    drop(cur);
    t.drop().unwrap();
}

#[test]
fn logins() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let cfg: Config = u.parse().unwrap();
    // Users of each mechanism, one with a password SASLprep changes.
    for (user, pwd, mechs) in
        [("dbio_sha1", "pencil", arr!["SCRAM-SHA-1"]), ("dbio_sha256", "pass\u{ad}wörd", arr!["SCRAM-SHA-256"])]
    {
        let _ = c.run_command(DB, &doc! { "dropUser": user });
        c.run_command(
            DB,
            &doc! { "createUser": user, "pwd": pwd, "roles": [{ "role": "read", "db": DB }], "mechanisms": mechs },
        )
        .unwrap();
    }
    let at = |user: &str, pwd: &str| {
        let mut cfg = cfg.clone();
        cfg.user(user).password(pwd).auth_source(DB);
        cfg
    };
    let mut ok = Conn::connect_config(&at("dbio_sha1", "pencil")).unwrap();
    ok.ping().unwrap();
    let mut ok = Conn::connect_config(at("dbio_sha256", "pass\u{ad}wörd").mechanism(Mechanism::ScramSha256)).unwrap();
    ok.ping().unwrap();
    // SASLprep removes the soft hyphen: the bare password is the same.
    Conn::connect_config(&at("dbio_sha256", "passwörd")).unwrap();
    let e = Conn::connect_config(&at("dbio_sha256", "wrong")).unwrap_err();
    assert_eq!(e.code(), Some(code::AUTHENTICATION_FAILED), "{e}");
    let e = Conn::connect_config(at("dbio_sha1", "pencil").mechanism(Mechanism::ScramSha256)).unwrap_err();
    assert!(e.as_db().is_some(), "{e}");
    for user in ["dbio_sha1", "dbio_sha256"] {
        c.run_command(DB, &doc! { "dropUser": user }).unwrap();
    }
}

#[test]
fn hosts_and_settings() {
    let Some(u) = url() else { return };
    let cfg: Config = u.parse().unwrap();
    let rest = u.split_once("://").map_or(u.as_str(), |x| x.1);
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let addr = rest.split(['/', '?']).next().unwrap().to_string();
    // A dead host first: the next one is used.
    let mut cfg2 = cfg.clone();
    cfg2.host("127.0.0.1", 1);
    let (h, p) = addr.rsplit_once(':').unwrap_or((&addr, "27017"));
    cfg2.add_host(h, p.parse().unwrap()).connect_timeout(Duration::from_secs(2));
    Conn::connect_config(&cfg2).unwrap().ping().unwrap();
    // A replica set it is not in.
    let mut cfg3 = cfg.clone();
    cfg3.replica_set("no_such_set");
    assert!(Conn::connect_config(&cfg3).is_err());
    // Write and read concerns ride along.
    let sep = if u.contains('?') { '&' } else { '?' };
    let mut c =
        Conn::connect(&format!("{u}{sep}w=1&journal=true&wtimeoutMS=5000&readConcernLevel=local&appName=dbio-test"))
            .unwrap();
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    t.insert_one(&doc! { "_id": 1 }).unwrap();
    assert_eq!(t.count(&doc! {}).unwrap(), 1);
    t.drop().unwrap();
    // Nothing listens: the connect fails within its bound.
    let mut dead = Config::new();
    dead.host("127.0.0.1", 1).connect_timeout(Duration::from_secs(1));
    assert!(matches!(Conn::connect_config(&dead), Err(Error::Io(_))));
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_mongo::pool(&u, PoolConfig { max_size: 4, ..Default::default() }).unwrap();
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for _ in 0..20 {
                    let mut c = pool.get().unwrap();
                    c.ping().unwrap();
                }
            });
        }
    });
    assert!(pool.stat().open <= 4);
}

/// A proxy that can stop passing the server's bytes on.
fn silent_proxy(target: &str) -> (u16, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let mute = std::sync::Arc::new(AtomicBool::new(false));
    let (target, m) = (target.to_string(), mute.clone());
    std::thread::spawn(move || {
        let Ok((client, _)) = l.accept() else { return };
        let server = TcpStream::connect(target).unwrap();
        let (mut c2, mut s2) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        std::thread::spawn(move || {
            let mut b = [0u8; 65536];
            while let Ok(n @ 1..) = c2.read(&mut b) {
                if s2.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });
        let (mut client, mut server) = (client, server);
        let mut b = [0u8; 65536];
        while let Ok(n @ 1..) = server.read(&mut b) {
            if !m.load(Ordering::SeqCst) && client.write_all(&b[..n]).is_err() {
                break;
            }
        }
    });
    (port, mute)
}

#[test]
fn io_timeout_bounds_a_silent_server() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    let rest = u.split_once("://").map_or(u.as_str(), |x| x.1);
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let addr = rest.split(['/', '?']).next().unwrap();
    let addr = if addr.contains(':') { addr.to_string() } else { format!("{addr}:27017") };
    let (port, mute) = silent_proxy(&addr);
    cfg.host("127.0.0.1", port).io_timeout(Some(Duration::from_millis(300)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    c.ping().unwrap();
    mute.store(true, std::sync::atomic::Ordering::SeqCst);
    let t = std::time::Instant::now();
    let e = c.ping().unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e}");
    assert!(t.elapsed() < Duration::from_secs(5));
    assert!(c.is_closed());
    assert!(matches!(c.ping(), Err(Error::Closed)));
}

#[test]
fn documents_built_from_data() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut t = c.collection(DB, &name);
    let ids: Vec<i32> = (0..5).collect();
    let fields = [("a", 1), ("b", 2)];
    t.insert_one(&fields).unwrap();
    let in_ = doc! { "$in": dbio_mongo::bson::ArrayOf::new(ids.iter()) };
    assert_eq!(t.count(&doc! { "a": in_ }).unwrap(), 1);
    let mut m = std::collections::BTreeMap::new();
    m.insert("k".to_string(), "v");
    t.insert_one(&m).unwrap();
    assert_eq!(t.count(&m).unwrap(), 1);
    let filter = DocBuf::from_doc(&doc! { "b": 2 }).unwrap();
    assert_eq!(t.count(&filter).unwrap(), 1);
    t.drop().unwrap();
}

#[test]
fn gridfs_files() {
    let Some(mut c) = conn() else { return };
    let bucket = coll_name();
    let mut fs = c.gridfs(DB, &bucket).chunk_size(1000);
    // Empty, smaller than a chunk, an exact number of chunks, and more than
    // one message of chunks.
    let sizes = [0usize, 10, 3000, 70_500];
    let mut ids = Vec::new();
    for (i, &n) in sizes.iter().enumerate() {
        let data: Vec<u8> = (0..n).map(|k| (k * 7 + i) as u8).collect();
        ids.push((fs.upload(&format!("f{i}"), &data).unwrap(), data));
    }
    let mut out = Vec::new();
    for (id, data) in &ids {
        out.clear();
        assert_eq!(fs.download(*id, &mut out).unwrap(), Some(data.len() as u64));
        assert!(out == *data);
    }
    // Piece by piece, uneven writes, with metadata.
    let meta = doc! { "kind": "log" };
    let mut up = fs.open_upload_with("pieces", Some(&meta)).unwrap();
    let mut whole = Vec::new();
    for k in 0..200u32 {
        let piece: Vec<u8> = (0..(k * 13 % 777)).map(|x| (x ^ k) as u8).collect();
        up.write(&piece).unwrap();
        whole.extend_from_slice(&piece);
    }
    let id = up.finish().unwrap();
    let mut d = fs.open_download(id).unwrap().unwrap();
    assert_eq!(d.remaining(), whole.len() as u64);
    let mut got = Vec::new();
    let mut chunks = 0;
    while let Some(c) = d.next_chunk().unwrap() {
        assert!(c.len() <= 1000);
        got.extend_from_slice(c);
        chunks += 1;
    }
    drop(d);
    assert!(got == whole);
    assert_eq!(chunks, whole.len().div_ceil(1000));
    // Its document.
    {
        let mut cur = fs.find(&doc! { "filename": "pieces" }).unwrap();
        let f = cur.next().unwrap().unwrap();
        assert_eq!(f.get::<i64>("length").unwrap(), whole.len() as i64);
        assert_eq!(f.get::<i32>("chunkSize").unwrap(), 1000);
        assert_eq!(f.get::<Doc>("metadata").unwrap().get::<&str>("kind").unwrap(), "log");
    }
    // A download dropped part-way leaves the connection good.
    {
        let mut d = fs.open_download(ids[3].0).unwrap().unwrap();
        d.next_chunk().unwrap().unwrap();
    }
    // Revisions by name.
    let r1 = fs.upload("same", b"one").unwrap();
    let r2 = fs.upload("same", b"two").unwrap();
    assert_eq!(fs.find_by_name("same", -1).unwrap(), Some(r2));
    assert_eq!(fs.find_by_name("same", 0).unwrap(), Some(r1));
    assert_eq!(fs.find_by_name("same", -2).unwrap(), Some(r1));
    assert_eq!(fs.find_by_name("same", 2).unwrap(), None);
    assert_eq!(fs.find_by_name("none", -1).unwrap(), None);
    // Renamed, deleted, missing.
    assert!(fs.rename(r1, "other").unwrap());
    assert_eq!(fs.find_by_name("other", -1).unwrap(), Some(r1));
    assert!(fs.delete(r1).unwrap());
    assert!(!fs.delete(r1).unwrap());
    assert!(fs.open_download(r1).unwrap().is_none());
    assert_eq!(fs.download(r1, &mut out).unwrap(), None);
    // Given up: its chunks are gone.
    let mut up = fs.open_upload("gone").unwrap();
    up.write(&[1u8; 5000]).unwrap();
    up.write(&[1u8; 20_000]).unwrap();
    let gone = up.id();
    up.abort().unwrap();
    let chunks_coll = format!("{bucket}.chunks");
    assert_eq!(c.collection(DB, &chunks_coll).count(&doc! { "files_id": gone }).unwrap(), 0);
    // A chunk missing is an error, not a short file.
    let (id, _) = &ids[2];
    c.collection(DB, &chunks_coll).delete_one(&doc! { "files_id": *id, "n": 1 }).unwrap();
    let mut fs = c.gridfs(DB, &bucket);
    let e = fs.download(*id, &mut out).unwrap_err();
    assert!(matches!(e, Error::Bson(_)), "{e}");
    // A chunk size no document can hold is refused.
    assert!(fs.upload("x", b"x").is_ok());
    let mut big = c.gridfs(DB, &bucket).chunk_size(0);
    assert!(matches!(big.upload("x", b"x"), Err(Error::Usage(_))));
    c.gridfs(DB, &bucket).drop().unwrap();
}
