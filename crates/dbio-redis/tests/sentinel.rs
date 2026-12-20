//! Redis Sentinel, against running sentinels. Skipped unless
//! REDIS_SENTINEL_URL is set, e.g.
//! `redis+sentinel://10.0.0.5:26379,10.0.0.6:26379/mymaster`; the test
//! fails the master over twice, so it ends where it began.

use dbio_redis::{Config, Conn, Reply};
use std::time::{Duration, Instant};

fn role(c: &mut Conn) -> String {
    c.cmd::<Reply, _>(&("ROLE",)).unwrap().get(0).unwrap().as_str().unwrap().to_string()
}

fn addr(c: &mut Conn) -> String {
    c.cmd::<Reply, _>(&("CLIENT", "INFO"))
        .unwrap()
        .as_str()
        .unwrap()
        .split(' ')
        .find(|f| f.starts_with("laddr="))
        .unwrap()
        .to_string()
}

#[test]
fn finds_the_master_and_follows_a_failover() {
    let Some(u) = std::env::var("REDIS_SENTINEL_URL").ok().filter(|u| !u.is_empty()) else {
        eprintln!("REDIS_SENTINEL_URL not set; skipping");
        return;
    };
    let mut m = Conn::connect(&u).unwrap();
    assert_eq!(role(&mut m), "master");
    m.set("dbio:sentinel", 1).unwrap();
    let before = addr(&mut m);

    let mut r = Conn::connect(&format!("{u}?sentinel_role=replica")).unwrap();
    assert_eq!(role(&mut r), "slave");
    let t = Instant::now();
    while r.get::<i64, _>("dbio:sentinel").unwrap() != Some(1) {
        assert!(t.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(20));
    }

    // A sentinel that does not answer is passed over; a name no sentinel
    // knows is an error.
    let hosts = u.trim_start_matches("redis+sentinel://").split('/').next().unwrap();
    let mut cfg: Config = format!("redis+sentinel://127.0.0.1:1,{hosts}/mymaster").parse().unwrap();
    cfg.connect_timeout(Some(Duration::from_millis(500)));
    assert_eq!(role(&mut Conn::connect_config(&cfg).unwrap()), "master");
    let mut cfg: Config = format!("redis+sentinel://{hosts}/no-such-master").parse().unwrap();
    cfg.connect_timeout(Some(Duration::from_millis(500)));
    assert!(Conn::connect_config(&cfg).is_err());

    for round in 0..2 {
        let first = hosts.split(',').next().unwrap();
        let mut s = Conn::connect(&format!("redis://{first}")).unwrap();
        // A sentinel refuses a failover while one is settling: try again.
        let t = Instant::now();
        while let Err(e) = s.cmd::<(), _>(&("SENTINEL", "FAILOVER", "mymaster")) {
            assert!(t.elapsed() < Duration::from_secs(30), "{e}");
            std::thread::sleep(Duration::from_millis(500));
        }
        // The old connection's server turns replica: writes are refused.
        let t = Instant::now();
        loop {
            if let Err(e) = m.set("dbio:sentinel", 2) {
                assert!(e.kind() == Some("READONLY") || e.is_fatal(), "{e}");
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(30), "round {round}: no failover");
            std::thread::sleep(Duration::from_millis(100));
        }
        // A new connection asks the sentinels again and finds the new master.
        let t = Instant::now();
        m = loop {
            let mut c = Conn::connect(&u).unwrap();
            if role(&mut c) == "master" && addr(&mut c) != before || round == 1 {
                break c;
            }
            assert!(t.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(200));
        };
        assert_eq!(role(&mut m), "master");
        m.set("dbio:sentinel", 3 + round).unwrap();
    }
    m.cmd::<i64, _>(&("DEL", "dbio:sentinel")).unwrap();
}
