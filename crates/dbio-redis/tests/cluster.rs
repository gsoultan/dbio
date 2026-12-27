//! Redis Cluster, against a running one. Skipped unless REDIS_CLUSTER_URL
//! names some of its nodes, e.g. `redis://10.0.0.2:7000,10.0.0.3:7000`;
//! the tests reshard a slot and fail a master over, and leave the cluster
//! as they found it.

use dbio_redis::{Cluster, Config, Error, Reply};
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    std::env::var("REDIS_CLUSTER_URL").ok().filter(|u| !u.is_empty())
}

/// The tests reshard and fail over: one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn cluster() -> Option<Cluster> {
    let Some(u) = url() else {
        eprintln!("REDIS_CLUSTER_URL not set; skipping");
        return None;
    };
    Some(Cluster::connect(&u).unwrap())
}

/// The id of the node at host:port, and that of the master of `slot`.
fn node_id(c: &mut Cluster, host: &str, port: u16) -> String {
    c.conn_to(host, port).unwrap().cmd::<String, _>(&("CLUSTER", "MYID")).unwrap()
}

fn owner(c: &mut Cluster, slot: u16) -> (String, u16) {
    let r: Reply = c.conn_to(&c.masters()[0].0.clone(), c.masters()[0].1).unwrap().cmd(&("CLUSTER", "SLOTS")).unwrap();
    for range in r.iter() {
        let (a, b) = (range.get(0).unwrap().as_i64().unwrap(), range.get(1).unwrap().as_i64().unwrap());
        if (a..=b).contains(&(slot as i64)) {
            let m = range.get(2).unwrap();
            return (m.get(0).unwrap().as_str().unwrap().to_string(), m.get(1).unwrap().as_i64().unwrap() as u16);
        }
    }
    panic!("slot {slot} has no owner");
}

#[test]
fn routes_each_key_to_its_slot() {
    let _serial = serial();
    let Some(mut c) = cluster() else { return };
    assert_eq!(c.masters().len(), 3, "{:?}", c.masters());
    assert_eq!(Cluster::slot("foo"), 12182);
    let pid = std::process::id();
    for i in 0..300 {
        c.set(format!("dbio:{pid}:{i}"), i).unwrap();
    }
    for i in 0..300 {
        let v: Option<i64> = c.get(format!("dbio:{pid}:{i}")).unwrap();
        assert_eq!(v, Some(i));
    }
    // Each key is on the master the map gives its slot, and only there.
    for i in (0..300).step_by(37) {
        let key = format!("dbio:{pid}:{i}");
        let (h, p) = owner(&mut c, Cluster::slot(&key));
        let n: i64 = c.conn_to(&h, p).unwrap().cmd(&("EXISTS", key.as_str())).unwrap();
        assert_eq!(n, 1);
    }
    // Several keys of one slot, by a hash tag; and of several, refused.
    let tag = format!("{{dbio{pid}}}");
    c.cmd::<(), _>(&("MSET", format!("{tag}a"), 1, format!("{tag}b"), 2)).unwrap();
    let v: Vec<i64> = c.cmd(&("MGET", format!("{tag}a"), format!("{tag}b"))).unwrap();
    assert_eq!(v, [1, 2]);
    let e = c.cmd::<(), _>(&("MSET", "dbio:x1", 1, "dbio:x2", 2)).unwrap_err();
    assert_eq!(e.kind(), Some("CROSSSLOT"));
    // A script by its key; keyless commands anywhere.
    let v: i64 = c.cmd(&("EVAL", "return redis.call('INCR', KEYS[1])", 1, format!("{tag}n"))).unwrap();
    assert_eq!(v, 1);
    let pong: String = c.cmd(&("PING",)).unwrap();
    assert_eq!(pong, "PONG");
    let s: Reply = c.cmd(&("XADD", format!("{tag}s"), "*", "f", "v")).unwrap();
    assert!(s.as_str().is_some());
    let r: Reply = c.cmd(&("XREAD", "COUNT", 1, "STREAMS", format!("{tag}s"), "0")).unwrap();
    assert_eq!(r.len(), 1);
    // A pipeline on one slot's connection.
    let conn = c.conn_for_key(&tag).unwrap();
    let mut p = conn.pipeline().unwrap();
    p.cmd(&("INCR", format!("{tag}n"))).cmd(&("INCR", format!("{tag}n")));
    let mut replies = p.send().unwrap();
    assert_eq!(replies.next::<i64>().unwrap(), 2);
    assert_eq!(replies.next::<i64>().unwrap(), 3);
    drop(replies);
    for i in 0..300 {
        c.cmd::<i64, _>(&("DEL", format!("dbio:{pid}:{i}"))).unwrap();
    }
    c.cmd::<i64, _>(&("DEL", format!("{tag}a"), format!("{tag}b"), format!("{tag}n"), format!("{tag}s"))).unwrap();
}

#[test]
fn follows_a_slot_being_moved() {
    let _serial = serial();
    let Some(mut c) = cluster() else { return };
    let Some(mut watcher) = cluster() else { return };
    let pid = std::process::id();
    let tag = format!("{{mig{pid}}}");
    let slot = Cluster::slot(&tag);
    let (from_h, from_p) = owner(&mut c, slot);
    let (to_h, to_p) = c.masters().into_iter().find(|m| *m != (from_h.clone(), from_p)).unwrap();
    let from_id = node_id(&mut c, &from_h, from_p);
    let to_id = node_id(&mut c, &to_h, to_p);
    for i in 0..20 {
        c.set(format!("{tag}{i}"), i).unwrap();
    }
    // Mid-migration: half the keys moved, the rest still at home.
    let admin = |c: &mut Cluster, h: &str, p: u16, args: &[&str]| {
        c.conn_to(h, p).unwrap().cmd::<Reply, _>(args).map(|_| ()).unwrap();
    };
    admin(&mut c, &to_h, to_p, &["CLUSTER", "SETSLOT", &slot.to_string(), "IMPORTING", &from_id]);
    admin(&mut c, &from_h, from_p, &["CLUSTER", "SETSLOT", &slot.to_string(), "MIGRATING", &to_id]);
    let moved: Vec<String> = (0..10).map(|i| format!("{tag}{i}")).collect();
    let mut migrate: Vec<String> =
        vec![to_h.clone(), to_p.to_string(), String::new(), "0".into(), "5000".into(), "KEYS".into()];
    migrate.extend(moved.iter().cloned());
    c.conn_to(&from_h, from_p).unwrap().cmd::<(), _>(&("MIGRATE", &migrate[..])).unwrap();
    // A moved key is found after an ASK; one not moved where it was. In a
    // pipeline too, the ASKed commands run again alone.
    {
        let mut p = watcher.pipeline();
        for i in 0..20 {
            p.cmd(&("GET", format!("{tag}{i}")));
        }
        let mut r = p.send().unwrap();
        for i in 0..20 {
            assert_eq!(r.next::<Option<i64>>().unwrap(), Some(i), "pipelined key {i}");
        }
    }
    for i in 0..20 {
        let v: Option<i64> = watcher.get(format!("{tag}{i}")).unwrap();
        assert_eq!(v, Some(i), "key {i}");
    }
    // A new key in a migrating slot goes where the ASK sends it.
    watcher.set(format!("{tag}new"), 99).unwrap();
    // Done: the slot is the other node's, and the next command is MOVED.
    let mut rest: Vec<String> =
        vec![to_h.clone(), to_p.to_string(), String::new(), "0".into(), "5000".into(), "KEYS".into()];
    rest.extend((10..20).map(|i| format!("{tag}{i}")));
    c.conn_to(&from_h, from_p).unwrap().cmd::<(), _>(&("MIGRATE", &rest[..])).unwrap();
    for (h, p) in c.masters() {
        admin(&mut c, &h, p, &["CLUSTER", "SETSLOT", &slot.to_string(), "NODE", &to_id]);
    }
    // The watcher's map is stale: a pipeline is MOVED, and runs again.
    {
        let mut p = watcher.pipeline();
        for i in 0..20 {
            p.cmd(&("GET", format!("{tag}{i}")));
        }
        let mut r = p.send().unwrap();
        for i in 0..20 {
            assert_eq!(r.next::<Option<i64>>().unwrap(), Some(i), "pipelined key {i} after the move");
        }
    }
    for i in 0..20 {
        let v: Option<i64> = watcher.get(format!("{tag}{i}")).unwrap();
        assert_eq!(v, Some(i));
    }
    assert_eq!(watcher.get::<i64, _>(format!("{tag}new")).unwrap(), Some(99));
    assert_eq!(owner(&mut watcher, slot), (to_h.clone(), to_p));
    // And back again, so the cluster is as it was.
    let mut back: Vec<String> =
        vec![from_h.clone(), from_p.to_string(), String::new(), "0".into(), "5000".into(), "KEYS".into()];
    back.extend((0..20).map(|i| format!("{tag}{i}")));
    back.push(format!("{tag}new"));
    admin(&mut c, &from_h, from_p, &["CLUSTER", "SETSLOT", &slot.to_string(), "IMPORTING", &to_id]);
    admin(&mut c, &to_h, to_p, &["CLUSTER", "SETSLOT", &slot.to_string(), "MIGRATING", &from_id]);
    c.conn_to(&to_h, to_p).unwrap().cmd::<(), _>(&("MIGRATE", &back[..])).unwrap();
    for (h, p) in c.masters() {
        admin(&mut c, &h, p, &["CLUSTER", "SETSLOT", &slot.to_string(), "NODE", &from_id]);
    }
    assert_eq!(watcher.get::<i64, _>(format!("{tag}3")).unwrap(), Some(3));
    let keys: Vec<String> = (0..20).map(|i| format!("{tag}{i}")).chain([format!("{tag}new")]).collect();
    assert_eq!(watcher.cmd::<i64, _>(&("DEL", &keys[..])).unwrap(), 21);
}

/// Has the replica `r` take over from its master. An election can fail
/// when another ran in the last two node timeouts (this test's, or a run's
/// before it), so the replica takes over without one: `TAKEOVER`.
fn take_over(r: &mut dbio_redis::Conn) {
    let t = Instant::now();
    loop {
        assert!(t.elapsed() < Duration::from_secs(60), "no failover");
        if r.cmd::<(), _>(&("CLUSTER", "FAILOVER", "TAKEOVER")).is_err() {
            std::thread::sleep(Duration::from_millis(500));
            continue;
        }
        let asked = Instant::now();
        while asked.elapsed() < Duration::from_secs(6) {
            if r.cmd::<Reply, _>(&("ROLE",)).unwrap().get(0).unwrap().as_str() == Some("master") {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

#[test]
fn follows_a_failover() {
    let _serial = serial();
    let Some(mut c) = cluster() else { return };
    let pid = std::process::id();
    let key = format!("fo:{pid}");
    c.set(&key, 1).unwrap();
    let (mh, mp) = owner(&mut c, Cluster::slot(&key));
    // The master's replica takes over; the old master becomes its replica.
    let replicas: Reply = c.conn_to(&mh, mp).unwrap().cmd(&("ROLE",)).unwrap();
    let rep = replicas.get(2).unwrap().get(0).unwrap();
    let (rh, rp) = (
        rep.get(0).unwrap().as_str().unwrap().to_string(),
        rep.get(1).unwrap().as_str().unwrap().parse::<u16>().unwrap(),
    );
    let mut admin = dbio_redis::Conn::connect(&format!("redis://{rh}:{rp}")).unwrap();
    take_over(&mut admin);
    // The client's map still names the old master: MOVED, then the new one.
    for i in 0..50 {
        let v: i64 = c.cmd(&("INCR", key.as_str())).unwrap();
        assert_eq!(v, i + 2);
    }
    assert_eq!(owner(&mut c, Cluster::slot(&key)), (rh.clone(), rp));
    // Back as it was.
    let mut old = dbio_redis::Conn::connect(&format!("redis://{mh}:{mp}")).unwrap();
    take_over(&mut old);
    assert_eq!(c.cmd::<i64, _>(&("INCR", key.as_str())).unwrap(), 52);
    c.cmd::<i64, _>(&("DEL", key.as_str())).unwrap();
    // The other tests read from replicas: wait until this one has synced
    // with its master again.
    let t = Instant::now();
    loop {
        let info: String = admin.cmd(&("INFO", "replication")).unwrap();
        if info.contains("master_link_status:up") && !info.contains("master_sync_in_progress:1") {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(30), "the replica did not sync");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn seeds_that_do_not_answer_are_passed_over() {
    let _serial = serial();
    let Some(u) = url() else { return };
    let first = u.trim_start_matches("redis://").split(',').next().unwrap().to_string();
    let mut cfg: Config = format!("redis://127.0.0.1:1,{first}").parse().unwrap();
    cfg.connect_timeout(Some(Duration::from_millis(500)));
    let mut c = Cluster::connect_config(&cfg).unwrap();
    assert_eq!(c.masters().len(), 3);
    c.set("dbio:seed", 1).unwrap();
    assert_eq!(c.cmd::<i64, _>(&("DEL", "dbio:seed")).unwrap(), 1);
    // A plain server is not a cluster.
    if let Ok(plain) = std::env::var("REDIS_URL") {
        match Cluster::connect(&plain) {
            Err(Error::Server(e)) => assert!(e.message.contains("cluster"), "{e}"),
            Err(e) => panic!("{e}"),
            Ok(_) => panic!("a plain server taken for a cluster"),
        }
    }
}

#[test]
fn a_pipeline_across_nodes() {
    let _serial = serial();
    let Some(mut c) = cluster() else { return };
    let pid = std::process::id();
    let key = |i: usize| format!("pl:{pid}:{i}");
    let n = 500;
    let mut p = c.pipeline();
    for i in 0..n {
        p.cmd(&("SET", key(i), i));
    }
    p.cmd(&("SET", format!("pl:{pid}:text"), "abc"));
    p.cmd(&("INCR", format!("pl:{pid}:text")));
    for i in 0..n {
        p.cmd(&("GET", key(i)));
    }
    p.cmd(&("PING",));
    assert_eq!(p.len(), 2 * n + 3);
    let mut r = p.send().unwrap();
    for _ in 0..n {
        r.next::<()>().unwrap();
    }
    r.next::<()>().unwrap();
    // An error reply fails its own command only.
    assert!(r.next::<i64>().is_err());
    for i in 0..n {
        assert_eq!(r.next::<Option<usize>>().unwrap(), Some(i));
    }
    assert_eq!(r.next::<String>().unwrap(), "PONG");
    assert_eq!(r.remaining(), 0);
    assert!(r.next::<()>().is_err());
    // The keys were on every master.
    let masters: std::collections::HashSet<u16> = (0..n).map(|i| Cluster::slot(key(i)) / 5462).collect();
    assert_eq!(masters.len(), 3);
    // A key of 64 KiB or more, which a pipeline copies, is routed too.
    let mut p = c.pipeline();
    p.cmd(&("GET", vec![b'k'; 70_000]));
    assert_eq!(p.send().unwrap().next::<Option<i64>>().unwrap(), None);
    // A command with no arguments fails the pipeline before it is sent.
    let mut p = c.pipeline();
    p.cmd(&[] as &[&str]);
    assert!(p.send().is_err());
    let mut p = c.pipeline();
    for i in 0..n {
        p.cmd(&("DEL", key(i)));
    }
    p.cmd(&("DEL", format!("pl:{pid}:text")));
    p.send().unwrap().finish().unwrap();
}

/// The GET calls each replica has served.
fn replica_gets(c: &mut Cluster) -> (u64, Vec<(String, u16)>) {
    // The replicas the map names, as the client reads it.
    c.refresh().unwrap();
    let mut replicas = Vec::new();
    let slots: Reply = c.cmd(&("CLUSTER", "SLOTS")).unwrap();
    for range in slots.iter() {
        for r in range.iter().skip(3) {
            replicas
                .push((r.get(0).unwrap().as_str().unwrap().to_string(), r.get(1).unwrap().as_i64().unwrap() as u16));
        }
    }
    let mut total = 0;
    for (h, p) in &replicas {
        let info: String = c.conn_to(h, *p).unwrap().cmd(&("INFO", "commandstats")).unwrap();
        total += info
            .lines()
            .find_map(|l| l.strip_prefix("cmdstat_get:calls="))
            .and_then(|v| v.split(',').next())
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
    }
    (total, replicas)
}

#[test]
fn reads_from_replicas() {
    let _serial = serial();
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.replica_reads(true);
    let mut c = Cluster::connect_config(&cfg).unwrap();
    let pid = std::process::id();
    let key = |i: usize| format!("rr:{pid}:{i}");
    for i in 0..100 {
        c.set(key(i), i).unwrap();
    }
    for (h, p) in c.masters() {
        let _: i64 = c.conn_to(&h, p).unwrap().cmd(&("WAIT", 1, 2000)).unwrap();
    }
    // After a failover, a replica is named in the map once it has synced.
    let t = Instant::now();
    loop {
        let slots: Reply = c.cmd(&("CLUSTER", "SLOTS")).unwrap();
        if slots.iter().all(|r| r.len() > 3) {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(30), "a master has no replica");
        std::thread::sleep(Duration::from_millis(200));
    }
    let (before, replicas) = replica_gets(&mut c);
    if replicas.is_empty() {
        eprintln!("no replicas; skipping");
        return;
    }
    for i in 0..100 {
        assert_eq!(c.get::<usize, _>(key(i)).unwrap(), Some(i));
    }
    let mut p = c.pipeline();
    for i in 0..100 {
        p.cmd(&("GET", key(i)));
    }
    let mut r = p.send().unwrap();
    for i in 0..100 {
        assert_eq!(r.next::<Option<usize>>().unwrap(), Some(i));
    }
    r.finish().unwrap();
    // Writes still go to the masters.
    c.set(key(0), "w").unwrap();
    let (after, _) = replica_gets(&mut c);
    assert!(after - before >= 200, "replicas served {} GETs", after - before);
    for i in 0..100 {
        c.cmd::<i64, _>(&("DEL", key(i))).unwrap();
    }
}

#[cfg(feature = "kinetio")]
#[test]
fn kinetio_pipeline_and_replica_reads() {
    let _serial = serial();
    let Some(u) = url() else { return };
    kinetio::block_on(async move {
        let mut cfg: Config = u.parse().unwrap();
        cfg.replica_reads(true);
        let mut c = dbio_redis::kinetio::Cluster::connect_config(&cfg).await.unwrap();
        let pid = std::process::id();
        let mut p = c.pipeline();
        for i in 0..50 {
            p.cmd(&("SET", format!("kp:{pid}:{i}"), i));
        }
        p.send().await.unwrap().finish().unwrap();
        for (h, port) in c.masters() {
            let _: i64 = c.conn_to(&h, port).await.unwrap().cmd(&("WAIT", 1, 2000)).await.unwrap();
        }
        let mut p = c.pipeline();
        for i in 0..50 {
            p.cmd(&("GET", format!("kp:{pid}:{i}")));
        }
        let mut r = p.send().await.unwrap();
        for i in 0..50 {
            assert_eq!(r.next::<Option<i64>>().unwrap(), Some(i));
        }
        r.finish().unwrap();
        assert_eq!(c.get::<i64, _>(format!("kp:{pid}:7")).await.unwrap(), Some(7));
        let mut p = c.pipeline();
        for i in 0..50 {
            p.cmd(&("DEL", format!("kp:{pid}:{i}")));
        }
        p.send().await.unwrap().finish().unwrap();
    });
}

/// A command or a pipeline dropped while its replies were on their way
/// costs its connections, not the next command.
#[cfg(feature = "kinetio")]
#[test]
fn kinetio_dropped_commands_leave_the_cluster_usable() {
    let _serial = serial();
    let Some(u) = url() else { return };
    kinetio::block_on(async move {
        let mut c = dbio_redis::kinetio::Cluster::connect(&u).await.unwrap();
        let key = format!("kd:{}", std::process::id());
        for i in 0..20 {
            c.set(&key, i).await.unwrap();
            let slow = Duration::from_millis(5);
            let args = ("BLPOP", format!("{key}:none"), 1);
            assert!(kinetio::time::timeout(slow, c.cmd::<Option<Vec<String>>, _>(&args)).await.is_err());
            let v: Option<i64> = c.get(format!("{key}:none")).await.unwrap();
            assert_eq!(v, None);
            assert_eq!(c.get::<i64, _>(&key).await.unwrap(), Some(i));

            let mut p = c.pipeline();
            for n in 0..30 {
                p.cmd(&("SET", format!("{key}:{n}"), n));
            }
            p.cmd(&("BLPOP", format!("{key}:none"), 1));
            assert!(kinetio::time::timeout(slow, p.send()).await.is_err());
            for n in 0..30 {
                assert_eq!(c.get::<i64, _>(format!("{key}:{n}")).await.unwrap(), Some(n), "round {i}");
            }
        }
        for n in 0..30 {
            let _: i64 = c.cmd(&("DEL", format!("{key}:{n}"))).await.unwrap();
        }
        let _: i64 = c.cmd(&("DEL", &key)).await.unwrap();
    });
}
