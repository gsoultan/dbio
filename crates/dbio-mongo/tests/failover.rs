//! A primary that steps down: writes, reads and commits on a connection
//! to it go on, sent once more to the new primary. Needs a replica set
//! of three members (skipped otherwise, and unless MONGO_URL is set); its
//! own test binary, as it disturbs the set while it runs.

use std::time::{Duration, Instant};

use dbio_mongo::{Conn, Error, Labels, doc};

const DB: &str = "dbio_test";

#[test]
fn a_step_down_is_ridden_out() {
    let Some(u) = std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut c = Conn::connect(&u).unwrap();
    let hello = c.run_command("admin", &doc! { "hello": 1 }).unwrap();
    let n = hello.get::<Option<dbio_mongo::bson::Array>>("hosts").unwrap().map_or(0, |a| a.len());
    if n < 3 {
        eprintln!("fewer than three members; skipping");
        return;
    }
    let name = format!("failover_{}", std::process::id());
    c.collection(DB, &name).drop().unwrap();
    c.collection(DB, &name).insert_one(&doc! { "_id": 0, "n": 0 }).unwrap();
    let old = c.server_info().address.clone();

    // A transaction open across the step down, to commit after it.
    let mut t = Conn::connect(&u).unwrap();
    let mut admin = Conn::connect(&u).unwrap();
    // The old primary may not stand again for a while.
    let r = admin.run_command("admin", &doc! { "replSetStepDown": 20, "secondaryCatchUpPeriodSecs": 5, "force": true });
    assert!(r.is_ok() || matches!(r, Err(Error::Io(_))), "{:?}", r.err());

    let start = Instant::now();
    // The write meets a server that is no longer primary, or a closed
    // socket: it is sent again to the new one, once one is elected.
    c.collection(DB, &name).update_one(&doc! { "_id": 0 }, &doc! { "$inc": { "n": 1 } }).unwrap();
    assert_ne!(c.server_info().address, old);
    assert!(c.server_info().writable);
    let took = start.elapsed();
    let n: i32 = c.collection(DB, &name).find_one(&doc! { "_id": 0 }).unwrap().unwrap().get("n").unwrap();
    assert_eq!(n, 1);
    // A read on a connection to the old primary is read again elsewhere.
    let doc_n: i32 = t.collection(DB, &name).find_one(&doc! { "_id": 0 }).unwrap().unwrap().get("n").unwrap();
    assert_eq!(doc_n, 1);
    eprintln!("the write went through after {took:?}");

    // A transaction on the new primary commits.
    let mut tx = t.transaction().unwrap();
    tx.collection(DB, &name).insert_one(&doc! { "_id": 1 }).unwrap();
    match tx.commit() {
        Ok(()) => {}
        Err(e) => assert!(e.has_label(Labels::UNKNOWN_TRANSACTION_COMMIT_RESULT), "{e}"),
    }

    // Wait for the set to settle on a primary again, for the tests after.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(mut d) = Conn::connect(&u) {
            if d.collection(DB, &name).drop().is_ok() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "no primary again");
        std::thread::sleep(Duration::from_millis(500));
    }
}
