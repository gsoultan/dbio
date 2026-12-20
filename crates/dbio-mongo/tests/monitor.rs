//! The background monitor. Live tests need MONGO_URL; a step down needs a
//! replica set of three members (skipped otherwise). Its own binary, as
//! the step down disturbs the set.

use dbio_mongo::{Config, Conn, Monitor, PoolConfig, ServerKind, doc};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The live tests one at a time: the step down would interrupt the others.
static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn url() -> Option<String> {
    std::env::var("MONGO_URL").ok().filter(|u| !u.is_empty())
}

#[test]
fn watches_the_servers_and_connects_to_the_one_picked() {
    let Some(u) = url() else { return };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let m = Monitor::start_url(&u).unwrap();
    assert!(m.wait_ready(Duration::from_secs(10)));
    let servers = m.servers();
    assert!(!servers.is_empty());
    assert!(
        servers.iter().any(|s| matches!(s.kind, ServerKind::Primary | ServerKind::Standalone | ServerKind::Mongos)),
        "{servers:?}"
    );
    assert!(servers.iter().all(|s| s.kind == ServerKind::Unknown || s.round_trip.is_some()));
    let mut c = Conn::connect_monitored(&m).unwrap();
    c.ping().unwrap();
    assert!(m.is_selectable(&c.server_info().address));
    assert!(!m.is_selectable("nowhere:1"));
    // A look on request, no sooner than 500 ms after the last.
    let n = m.scans();
    let t = Instant::now();
    m.request_check();
    while m.scans() == n {
        assert!(t.elapsed() < Duration::from_secs(5), "no look on request");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Dropped, it stops at once rather than at the next heartbeat.
    let t = Instant::now();
    drop(m);
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
}

#[test]
fn a_monitored_pool_across_threads() {
    let Some(u) = url() else { return };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let m = Arc::new(Monitor::start_url(&u).unwrap());
    let pool = Arc::new(dbio_mongo::pool_monitored(m.clone(), PoolConfig::default()));
    let name = format!("mon_{}", std::process::id());
    std::thread::scope(|s| {
        for t in 0..8 {
            let (pool, name) = (pool.clone(), name.clone());
            s.spawn(move || {
                for i in 0..20 {
                    let mut c = pool.get().unwrap();
                    c.collection("dbio_test", &name).insert_one(&doc! { "_id": t * 100 + i }).unwrap();
                }
            });
        }
    });
    let mut c = pool.get().unwrap();
    assert_eq!(c.collection("dbio_test", &name).count(&doc! {}).unwrap(), 160);
    c.collection("dbio_test", &name).drop().unwrap();
}

#[test]
fn a_server_that_is_down_is_unknown_and_selection_ends() {
    // Nothing listens on port 9 of the loopback.
    let mut cfg: Config = "mongodb://127.0.0.1:9/".parse().unwrap();
    cfg.server_selection_timeout(Duration::from_millis(300)).connect_timeout(Duration::from_millis(300));
    let m = Monitor::start(&cfg).unwrap();
    assert!(m.wait_ready(Duration::from_secs(5)));
    let s = m.servers();
    assert_eq!(s.len(), 1);
    assert_eq!(s[0].kind, ServerKind::Unknown);
    assert!(s[0].error.is_some());
    assert!(s[0].round_trip.is_none());
    let t = Instant::now();
    assert!(Conn::connect_monitored(&m).is_err());
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_connects_through_a_monitor() {
    let Some(u) = url() else { return };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let m = Arc::new(Monitor::start_url(&u).unwrap());
    kinetio::block_on(async move {
        let mut c = dbio_mongo::kinetio::Conn::connect_monitored(&m).await.unwrap();
        c.ping().await.unwrap();
        let pool = dbio_mongo::kinetio::pool_monitored(m.clone(), PoolConfig::default());
        let mut p = pool.get().await.unwrap();
        p.ping().await.unwrap();
    });
}

/// A step down: the monitor sees the new primary, a pool stops lending
/// connections to the old one, and new connections go to the new one.
#[test]
fn a_step_down_moves_the_primary() {
    let Some(u) = url() else { return };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let mut admin = Conn::connect(&u).unwrap();
    let hello = admin.run_command("admin", &doc! { "hello": 1 }).unwrap();
    let n = hello.get::<Option<dbio_mongo::bson::Array>>("hosts").unwrap().map_or(0, |a| a.len());
    if n < 3 {
        eprintln!("fewer than three members; skipping");
        return;
    }
    let mut cfg: Config = u.parse().unwrap();
    cfg.heartbeat_frequency(Duration::from_millis(500));
    let m = Arc::new(Monitor::start(&cfg).unwrap());
    assert!(m.wait_ready(Duration::from_secs(10)));
    let pool = dbio_mongo::pool_monitored(m.clone(), PoolConfig::default());
    let old = {
        let mut c = pool.get().unwrap();
        c.ping().unwrap();
        c.server_info().address.clone()
    };
    let r = admin.run_command("admin", &doc! { "replSetStepDown": 20, "secondaryCatchUpPeriodSecs": 5, "force": true });
    drop(r);
    let t = Instant::now();
    while m.is_selectable(&old) {
        assert!(t.elapsed() < Duration::from_secs(10), "the old primary still looks selectable");
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut c = pool.get().unwrap();
    assert_ne!(c.server_info().address, old);
    assert!(c.server_info().writable);
    c.ping().unwrap();
    let kinds: Vec<_> = m.servers().into_iter().map(|s| (s.address, s.kind)).collect();
    assert!(kinds.iter().any(|(a, k)| *a == old && *k == ServerKind::Secondary), "{kinds:?}");
}
