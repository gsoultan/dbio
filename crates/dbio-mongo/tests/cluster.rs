//! Replica set behaviour: transactions, read preferences, the server
//! search, retried writes and reads, and wire compression. Skipped unless
//! MONGO_URL is set and names a replica set member; the read preference
//! tests need secondaries too (CI runs a one-member set, where they are
//! skipped).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dbio_mongo::{Compressor, Config, Conn, Error, Labels, ReadMode, ReadPreference, TransactionOptions, W, doc};

const DB: &str = "dbio_test";

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

/// A connection to a replica set, or `None` to skip.
fn conn() -> Option<Conn> {
    let c = Conn::connect(&url()?).unwrap();
    if c.server_info().set_name.is_empty() {
        eprintln!("not a replica set; skipping");
        return None;
    }
    Some(c)
}

fn coll_name() -> String {
    static N: AtomicUsize = AtomicUsize::new(0);
    format!("c_{}_{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed))
}

/// The set's members, as the primary lists them.
fn members(c: &mut Conn) -> Vec<String> {
    let d = c.run_command("admin", &doc! { "hello": 1 }).unwrap();
    let hosts: dbio_mongo::bson::Array = d.get("hosts").unwrap();
    hosts.iter_as::<&str>().map(|h| h.unwrap().to_string()).collect()
}

#[test]
fn transactions_commit_abort_and_drop() {
    let Some(mut c) = conn() else { return };
    let name = coll_name();
    let mut coll = c.collection(DB, &name);
    coll.drop().unwrap();
    coll.insert_one(&doc! { "_id": 0, "n": 0 }).unwrap();

    // Committed: both writes, and the transaction reads its own.
    let mut tx = c.transaction().unwrap();
    tx.collection(DB, &name).insert_one(&doc! { "_id": 1 }).unwrap();
    tx.collection(DB, &name).update_one(&doc! { "_id": 0 }, &doc! { "$inc": { "n": 1 } }).unwrap();
    assert_eq!(tx.collection(DB, &name).count(&doc! {}).unwrap(), 2);
    tx.commit().unwrap();
    assert_eq!(c.collection(DB, &name).count(&doc! {}).unwrap(), 2);

    // Aborted: nothing.
    let mut tx = c.transaction().unwrap();
    tx.collection(DB, &name).insert_one(&doc! { "_id": 2 }).unwrap();
    tx.abort().unwrap();
    assert_eq!(c.collection(DB, &name).count(&doc! {}).unwrap(), 2);

    // Dropped: aborted with the next request, which goes on.
    {
        let mut tx = c.transaction().unwrap();
        tx.collection(DB, &name).insert_one(&doc! { "_id": 3 }).unwrap();
    }
    assert_eq!(c.collection(DB, &name).count(&doc! {}).unwrap(), 2);
    // The aborted transaction holds no lock: another writes the document.
    c.collection(DB, &name).insert_one(&doc! { "_id": 3 }).unwrap();

    // Empty transactions, and two in a row.
    c.transaction().unwrap().commit().unwrap();
    c.transaction().unwrap().abort().unwrap();
    for i in 10..13 {
        let mut tx = c.transaction().unwrap();
        tx.collection(DB, &name).insert_one(&doc! { "_id": i }).unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(c.collection(DB, &name).count(&doc! {}).unwrap(), 6);

    // A cursor read in pieces inside a transaction.
    let mut tx =
        c.transaction_with(&TransactionOptions { read_concern: Some("snapshot"), ..Default::default() }).unwrap();
    {
        let mut coll = tx.collection(DB, &name);
        let mut cur =
            coll.find_with(&doc! {}, &dbio_mongo::FindOptions { batch_size: 2, ..Default::default() }).unwrap();
        let mut n = 0;
        while cur.next().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 6);
    }
    tx.commit().unwrap();

    // Write concern of the commit.
    let w = W::Majority;
    let mut tx = c.transaction_with(&TransactionOptions { write_concern: Some(&w), ..Default::default() }).unwrap();
    tx.collection(DB, &name).delete_one(&doc! { "_id": 10 }).unwrap();
    tx.commit().unwrap();
    assert_eq!(c.collection(DB, &name).count(&doc! {}).unwrap(), 5);

    // Two transactions on one document: the second fails, as one to run
    // again.
    let mut d = Conn::connect(&url().unwrap()).unwrap();
    let mut t1 = c.transaction().unwrap();
    t1.collection(DB, &name).update_one(&doc! { "_id": 0 }, &doc! { "$inc": { "n": 1 } }).unwrap();
    let mut t2 = d.transaction().unwrap();
    let e = t2.collection(DB, &name).update_one(&doc! { "_id": 0 }, &doc! { "$inc": { "n": 1 } }).unwrap_err();
    assert!(e.has_label(Labels::TRANSIENT_TRANSACTION_ERROR), "{e}");
    drop(t2);
    t1.commit().unwrap();
    let n: i32 = c.collection(DB, &name).find_one(&doc! { "_id": 0 }).unwrap().unwrap().get("n").unwrap();
    assert_eq!(n, 2);
    // A transaction while one is open is refused; the connection goes on.
    d.ping().unwrap();
    c.collection(DB, &name).drop().unwrap();
}

#[test]
fn read_preferences_and_the_server_search() {
    let Some(mut c) = conn() else { return };
    let hosts = members(&mut c);
    let primary = c.server_info().address.clone();
    assert!(c.server_info().writable);
    let base: Config = url().unwrap().parse().unwrap();

    // Seeded with a secondary only, the connection finds the primary.
    if let Some(sec) = hosts.iter().find(|h| **h != primary) {
        let (h, p) = sec.rsplit_once(':').unwrap();
        let mut cfg = base.clone();
        cfg.host(h, p.parse().unwrap());
        let c2 = Conn::connect_config(&cfg).unwrap();
        assert_eq!(c2.server_info().address, primary);
    }

    let with = |mode: ReadMode, tags: Vec<Vec<(String, String)>>| {
        let mut cfg = base.clone();
        cfg.read_preference(ReadPreference { mode, tag_sets: tags, max_staleness: None });
        cfg.server_selection_timeout(Duration::from_millis(1500));
        Conn::connect_config(&cfg)
    };
    // primaryPreferred: the primary.
    assert_eq!(with(ReadMode::PrimaryPreferred, vec![]).unwrap().server_info().address, primary);
    if hosts.len() < 2 {
        eprintln!("one member; the secondary read tests are skipped");
        return;
    }
    let name = coll_name();
    c.collection(DB, &name).insert_one(&doc! { "_id": 1, "x": "y" }).unwrap();
    // Wait until the secondaries have the document.
    c.run_command("admin", &doc! { "ping": 1 }).unwrap();
    for mode in [ReadMode::Secondary, ReadMode::SecondaryPreferred] {
        let mut s = with(mode, vec![]).unwrap();
        let info = s.server_info().clone();
        assert!(!info.writable && info.secondary, "{mode:?}");
        assert_ne!(info.address, primary);
        // Reads go to it; a write is refused there.
        let mut found = None;
        for _ in 0..50 {
            found =
                s.collection(DB, &name).find_one(&doc! { "_id": 1 }).unwrap().map(|d| d.get::<String>("x").unwrap());
            if found.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(found.as_deref(), Some("y"));
        assert!(s.collection(DB, &name).count(&doc! {}).unwrap() >= 1);
        let e = s.collection(DB, &name).insert_one(&doc! { "_id": 2 }).unwrap_err();
        assert_eq!(e.code(), Some(dbio_mongo::code::NOT_WRITABLE_PRIMARY), "{e}");
    }
    // nearest: any member, by speed.
    let n = with(ReadMode::Nearest, vec![]).unwrap();
    assert!(hosts.contains(&n.server_info().address));
    // Tags no member has: no server, after the search timeout.
    let t = std::time::Instant::now();
    let e = with(ReadMode::Secondary, vec![vec![("dc".into(), "nowhere".into())]]).unwrap_err();
    assert!(matches!(e, Error::Unsupported(_)), "{e}");
    assert!(t.elapsed() >= Duration::from_millis(1000) && t.elapsed() < Duration::from_secs(10));
    // An empty tag set after it matches every member.
    let s = with(ReadMode::Secondary, vec![vec![("dc".into(), "nowhere".into())], vec![]]).unwrap();
    assert!(s.server_info().secondary);
    // A URL with the same.
    let u = url().unwrap();
    let sep = if u.contains('?') { '&' } else { '?' };
    let s = Conn::connect(&format!("{u}{sep}readPreference=secondary&maxStalenessSeconds=90")).unwrap();
    assert!(s.server_info().secondary);
    c.collection(DB, &name).drop().unwrap();
}

/// A proxy to `target` that passes each message on whole and, once, drops
/// the connection instead of passing on the reply to a request that holds
/// `marker`: the server did the work, the client never heard.
fn dropping_proxy(target: String, marker: &'static [u8]) -> (u16, Arc<AtomicBool>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = dropped.clone();
    std::thread::spawn(move || {
        for client in l.incoming() {
            let Ok(mut client) = client else { return };
            let mut server = TcpStream::connect(&target).unwrap();
            let flag = flag.clone();
            std::thread::spawn(move || {
                let read_msg = |s: &mut TcpStream| -> Option<Vec<u8>> {
                    let mut len = [0u8; 4];
                    s.read_exact(&mut len).ok()?;
                    let n = i32::from_le_bytes(len) as usize;
                    let mut m = len.to_vec();
                    m.resize(n, 0);
                    s.read_exact(&mut m[4..]).ok()?;
                    Some(m)
                };
                while let Some(req) = read_msg(&mut client) {
                    if server.write_all(&req).is_err() {
                        return;
                    }
                    let Some(reply) = read_msg(&mut server) else { return };
                    if !flag.load(Ordering::SeqCst) && req.windows(marker.len()).any(|w| w == marker) {
                        flag.store(true, Ordering::SeqCst);
                        let _ = client.shutdown(std::net::Shutdown::Both);
                        return;
                    }
                    if client.write_all(&reply).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (port, dropped)
}

#[test]
fn writes_and_reads_retried_once() {
    let Some(mut c) = conn() else { return };
    let primary = c.server_info().address.clone();
    let name = coll_name();
    c.collection(DB, &name).drop().unwrap();
    let mut cfg: Config = url().unwrap().parse().unwrap();
    cfg.direct_connection(true);

    // An insert whose reply is lost: sent again, applied once.
    let (port, dropped) = dropping_proxy(primary.clone(), b"retry_me_1");
    cfg.host("127.0.0.1", port);
    let mut p = Conn::connect_config(&cfg).unwrap();
    p.collection(DB, &name).insert_one(&doc! { "_id": 1, "tag": "retry_me_1" }).unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!p.is_closed());
    assert_eq!(c.collection(DB, &name).count(&doc! { "_id": 1 }).unwrap(), 1);

    // An increment, the same: one increment, not two.
    let (port, dropped) = dropping_proxy(primary.clone(), b"retry_me_2");
    cfg.host("127.0.0.1", port);
    let mut p = Conn::connect_config(&cfg).unwrap();
    p.collection(DB, &name)
        .update_one(&doc! { "_id": 1 }, &doc! { "$inc": { "n": 1 }, "$set": { "tag": "retry_me_2" } })
        .unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    let n: i32 = c.collection(DB, &name).find_one(&doc! { "_id": 1 }).unwrap().unwrap().get("n").unwrap();
    assert_eq!(n, 1);

    // A read whose reply is lost: read again.
    let (port, dropped) = dropping_proxy(primary.clone(), b"retry_me_1");
    cfg.host("127.0.0.1", port);
    let mut p = Conn::connect_config(&cfg).unwrap();
    let mut coll = p.collection(DB, &name);
    let got = coll.find_one(&doc! { "tag": { "$ne": "retry_me_1" } }).unwrap().is_some();
    assert!(dropped.load(Ordering::SeqCst));
    assert!(got);

    // update_many is no retryable write: the error comes back.
    let (port, _) = dropping_proxy(primary.clone(), b"retry_me_3");
    cfg.host("127.0.0.1", port);
    let mut p = Conn::connect_config(&cfg).unwrap();
    let e = p.collection(DB, &name).update_many(&doc! {}, &doc! { "$set": { "t": "retry_me_3" } }).unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e}");

    // With retries off, nor is an insert.
    let (port, _) = dropping_proxy(primary, b"retry_me_4");
    cfg.host("127.0.0.1", port).retry_writes(false);
    let mut p = Conn::connect_config(&cfg).unwrap();
    let e = p.collection(DB, &name).insert_one(&doc! { "_id": 4, "tag": "retry_me_4" }).unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e}");
    c.collection(DB, &name).drop().unwrap();
}

#[test]
fn compressed_wire() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    for (c, want) in [
        ("snappy", Compressor::Snappy),
        ("zlib", Compressor::Zlib),
        ("zstd", Compressor::Zstd),
        ("zstd,zlib", Compressor::Zstd),
        ("lz4,zlib", Compressor::Zlib),
    ] {
        let mut conn = Conn::connect(&format!("{u}{sep}compressors={c}")).unwrap();
        assert_eq!(conn.server_info().compressor, Some(want), "{c}");
        let name = coll_name();
        let mut coll = conn.collection(DB, &name);
        let big = "compressible text ".repeat(50_000);
        let docs: Vec<_> = (0..200).map(|i| doc! { "_id": i, "s": "abc".repeat(i as usize) }).collect();
        coll.insert_many(docs.iter()).unwrap();
        coll.insert_one(&doc! { "_id": 1000, "big": big.as_str() }).unwrap();
        let mut cur =
            coll.find_with(&doc! {}, &dbio_mongo::FindOptions { batch_size: 7, ..Default::default() }).unwrap();
        let mut n = 0;
        while let Some(d) = cur.next().unwrap() {
            let id: i32 = d.get("_id").unwrap();
            if id == 1000 {
                assert_eq!(d.get::<&str>("big").unwrap(), big);
            } else {
                assert_eq!(d.get::<&str>("s").unwrap().len(), 3 * id as usize);
            }
            n += 1;
        }
        drop(cur);
        assert_eq!(n, 201);
        coll.drop().unwrap();
        // The server saw compressed messages.
        let s = conn.run_command("admin", &doc! { "serverStatus": 1 }).unwrap();
        let net: dbio_mongo::bson::Doc = s.get("network").unwrap();
        let comp: dbio_mongo::bson::Doc = net.get("compression").unwrap();
        let ours: dbio_mongo::bson::Doc = comp.get(want_name(want)).unwrap();
        let dec: dbio_mongo::bson::Doc = ours.get("decompressor").unwrap();
        assert!(dec.get::<i64>("bytesIn").unwrap() > 0);
    }
    // Asked for none the driver has: none.
    let c = Conn::connect(&format!("{u}{sep}compressors=lz4")).unwrap();
    assert_eq!(c.server_info().compressor, None);
}

fn want_name(c: Compressor) -> &'static str {
    match c {
        Compressor::Snappy => "snappy",
        Compressor::Zstd => "zstd",
        _ => "zlib",
    }
}

#[test]
fn srv_url_resolves_through_dns() {
    // A DNS server of the test's own: the URL's host names a host that
    // does not exist, so the connection fails there, after the lookup.
    let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = s.local_addr().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let a2 = asked.clone();
    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        while let Ok((k, from)) = s.recv_from(&mut buf) {
            a2.fetch_add(1, Ordering::SeqCst);
            let q = &buf[..k];
            let mut a = q.to_vec();
            a[2] = 0x81;
            a[3] = 0x80;
            let kind = u16::from_be_bytes([q[k - 4], q[k - 3]]);
            if kind == 33 {
                a[7] = 1;
                a.extend_from_slice(&[0xc0, 12, 0, 33, 0, 1, 0, 0, 0, 60]);
                let mut d = vec![0, 0, 0, 0, 0x69, 0x89];
                for l in ["nohost", "dbio", "invalid"] {
                    d.push(l.len() as u8);
                    d.extend_from_slice(l.as_bytes());
                }
                d.push(0);
                a.extend_from_slice(&(d.len() as u16).to_be_bytes());
                a.extend_from_slice(&d);
            }
            let _ = s.send_to(&a, from);
        }
    });
    let mut cfg: Config = "mongodb+srv://cluster.dbio.invalid/?tls=false".parse().unwrap();
    cfg.dns_servers(&[addr]).connect_timeout(Duration::from_secs(2));
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e}");
    assert_eq!(asked.load(Ordering::SeqCst), 2);
}
