//! A session over a cluster, against each of CASSANDRA_URL, SCYLLA_URL and
//! SCYLLA_CLUSTER_URL that is set (each skipped otherwise). A cluster of
//! more than one node exercises routing to replicas and shards; one node
//! the rest.

use dbio_cassandra::{Compressor, Config, Conn, Error, Session, Uuid};
use std::time::{Duration, Instant};

fn urls() -> Vec<String> {
    let v: Vec<String> = ["CASSANDRA_URL", "SCYLLA_URL", "SCYLLA_CLUSTER_URL"]
        .iter()
        .filter_map(|k| std::env::var(k).ok().filter(|u| !u.is_empty()))
        .collect();
    if v.is_empty() {
        eprintln!("no CASSANDRA_URL, SCYLLA_URL or SCYLLA_CLUSTER_URL; skipping");
    }
    v
}

fn name(what: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("dbio_{what}_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

/// Whether the cluster is ScyllaDB.
fn is_scylla(s: &Session) -> bool {
    let v: String = s.query_scalar("SELECT release_version FROM system.local", &()).unwrap();
    let c = s.conn().unwrap();
    c.shard().is_some() || v.starts_with("3.0.8")
}

/// A keyspace with one replica of each partition placed by token: on
/// ScyllaDB, without tablets.
fn keyspace(s: &Session, rf: usize, tablets: bool) -> String {
    let ks = name("ks");
    let mut cql = format!(
        "CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}}"
    );
    if is_scylla(s) {
        cql.push_str(if tablets { " AND tablets = {'enabled': true}" } else { " AND tablets = {'enabled': false}" });
    } else if tablets {
        return String::new();
    }
    s.execute(&cql, &()).unwrap();
    ks
}

/// The shard of a token on a node of `shards` shards, as ScyllaDB splits
/// them (the default 12 top bits ignored).
fn shard_of(token: i64, shards: u16) -> u16 {
    let z = (token as u64).wrapping_add(1 << 63) << 12;
    ((z as u128 * shards as u128) >> 64) as u16
}

#[test]
fn routes_to_replicas_and_shards() {
    for u in urls() {
        let s = Session::connect(&u).unwrap();
        let nodes = s.nodes();
        assert!(!nodes.is_empty());
        let rf = 1;
        let ks = keyspace(&s, rf, false);
        s.execute(&format!("CREATE TABLE {ks}.t (id int PRIMARY KEY, v text)"), &()).unwrap();
        let ins = format!("INSERT INTO {ks}.t (id, v) VALUES (?, ?)");
        let sel = format!("SELECT v FROM {ks}.t WHERE id = ?");
        for i in 0..200 {
            assert!(s.execute(&ins, &(i, format!("v{i}"))).unwrap());
        }
        for i in 0..200 {
            let v: String = s.query_scalar(&sel, &(i,)).unwrap();
            assert_eq!(v, format!("v{i}"));
        }
        assert_eq!(s.query_opt::<(String,), _>(&sel, &(1000,)).unwrap(), None);
        // Each partition's statement goes to its replica, and on ScyllaDB
        // to the shard that owns its token.
        let mut shard_checked = 0;
        for i in 0..40 {
            let reps = s.replicas(&sel, &(i,));
            assert_eq!(reps.len(), rf.min(nodes.len()), "{reps:?}");
            let mut c = s.conn_for(&sel, &(i,)).unwrap();
            let id: Uuid = c.query_scalar("SELECT host_id FROM system.local", &()).unwrap();
            assert!(reps.iter().any(|n| n.host_id == id), "key {i}: {id} not in {reps:?}");
            if let Some((shard, shards)) = c.shard()
                && shards > 1
            {
                let token: i64 = c.query_scalar(&format!("SELECT token(id) FROM {ks}.t WHERE id = ?"), &(i,)).unwrap();
                assert_eq!(shard, shard_of(token, shards), "key {i}");
                shard_checked += 1;
            }
        }
        eprintln!("{u}: {} nodes, {shard_checked} statements checked on their shard", nodes.len());
        // Rows read as they come, on a routed connection.
        let mut c = s.conn_for(&sel, &(7,)).unwrap();
        let mut rows = c.query(&sel, &(7,)).unwrap();
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get::<&str, _>(0).unwrap(), "v7");
        drop(c);
        // for_each and query_all.
        let n = s.for_each(&format!("SELECT id FROM {ks}.t"), &(), |_| Ok(())).unwrap();
        assert_eq!(n, 200);
        let all: Vec<(i32, String)> = s.query_all(&format!("SELECT id, v FROM {ks}.t"), &()).unwrap();
        assert_eq!(all.len(), 200);
        // A failing statement's error comes back as it is.
        assert!(matches!(s.execute("SELECT nope FROM system.local", &()), Err(Error::Db(_))));
        // Lightweight transactions.
        let lwt = format!("INSERT INTO {ks}.t (id, v) VALUES (?, ?) IF NOT EXISTS");
        assert!(s.execute(&lwt, &(5000, "a")).unwrap());
        assert!(!s.execute(&lwt, &(5000, "b")).unwrap());
        s.execute(&format!("DROP KEYSPACE {ks}"), &()).unwrap();
        s.close();
        assert!(matches!(s.execute("SELECT now() FROM system.local", &()), Err(Error::Closed)));
    }
}

#[test]
fn tablets_and_replication_changes() {
    for u in urls() {
        let s = Session::connect(&u).unwrap();
        // A keyspace on tablets (ScyllaDB): statements learn where each
        // tablet is from the nodes' answers.
        let ks = keyspace(&s, 1, true);
        if !ks.is_empty() {
            s.execute(&format!("CREATE TABLE {ks}.t (id int PRIMARY KEY, v int)"), &()).unwrap();
            let ins = format!("INSERT INTO {ks}.t (id, v) VALUES (?, ?)");
            let sel = format!("SELECT v FROM {ks}.t WHERE id = ?");
            for round in 0..3 {
                for i in 0..100 {
                    s.execute(&ins, &(i, i + round)).unwrap();
                    assert_eq!(s.query_scalar::<i32, _>(&sel, &(i,)).unwrap(), i + round);
                }
            }
            s.execute(&format!("DROP KEYSPACE {ks}"), &()).unwrap();
        }
        // A keyspace made after the session started: its replication is
        // read again once the schema event settles.
        if s.nodes().len() > 1 {
            let ks = keyspace(&s, 2, false);
            s.execute(&format!("CREATE TABLE {ks}.t (id int PRIMARY KEY)"), &()).unwrap();
            let sel = format!("SELECT id FROM {ks}.t WHERE id = ?");
            s.query_opt::<(i32,), _>(&sel, &(1,)).unwrap();
            let start = Instant::now();
            while s.replicas(&sel, &(1,)).len() < 2 {
                assert!(start.elapsed() < Duration::from_secs(10), "{:?}", s.replicas(&sel, &(1,)));
                std::thread::sleep(Duration::from_millis(200));
                s.query_opt::<(i32,), _>(&sel, &(1,)).unwrap();
            }
            s.execute(&format!("DROP KEYSPACE {ks}"), &()).unwrap();
        }
    }
}

#[test]
fn a_dead_host_is_passed_over() {
    for u in urls() {
        let mut cfg: Config = u.parse().unwrap();
        let (host, port) = {
            let c = Conn::connect_config(&cfg).unwrap();
            drop(c);
            let u2 = u.split("://").nth(1).unwrap();
            let hp = u2.rsplit_once('@').map_or(u2, |x| x.1).split(['/', ',', '?']).next().unwrap().to_string();
            let (h, p) = hp.rsplit_once(':').unwrap();
            (h.to_string(), p.parse::<u16>().unwrap())
        };
        // A port nothing listens on, first.
        cfg.host("127.0.0.1", 1).add_host(&host, port).discovery(false).connect_timeout(Some(Duration::from_secs(2)));
        let s = Session::connect_config(&cfg).unwrap();
        for _ in 0..10 {
            let v: String = s.query_scalar("SELECT release_version FROM system.local", &()).unwrap();
            assert!(!v.is_empty());
        }
        let nodes = s.nodes();
        assert_eq!(nodes.len(), 2);
        assert!(!nodes.iter().find(|n| n.port == 1).unwrap().up);
        assert!(nodes.iter().find(|n| n.port == port).unwrap().up);
        // A write is sent again only if it was never sent: here it never
        // was, so it goes to the live node.
        let ks = name("ks");
        s.execute(
            &format!("CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"),
            &(),
        )
        .unwrap();
        s.execute(&format!("DROP KEYSPACE {ks}"), &()).unwrap();
        // No node at all.
        let mut none = Config::new();
        none.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(1)));
        assert!(matches!(Session::connect_config(&none), Err(Error::Io(_))));
    }
}

#[test]
fn tracing() {
    for u in urls() {
        let s = Session::connect(&u).unwrap();
        let id = s.execute_traced("SELECT release_version FROM system.local", &()).unwrap();
        let t = s.trace(id).unwrap();
        assert_eq!(t.id, id);
        assert!(t.coordinator.is_some());
        assert!(!t.request.is_empty());
        if t.is_complete() {
            assert!(!t.events.is_empty());
            assert!(t.events.iter().all(|e| !e.activity.is_empty()));
        }
        // On a connection.
        let mut c = Conn::connect(&u).unwrap();
        c.set_tracing(true);
        c.execute("SELECT key FROM system.local WHERE key = ?", &("local",)).unwrap();
        let id = c.trace_id().unwrap();
        c.set_tracing(false);
        c.execute("SELECT key FROM system.local", &()).unwrap();
        assert_eq!(c.trace_id(), None);
        let t = c.trace(id).unwrap();
        assert!(t.parameters.iter().any(|(k, _)| k == "query"), "{:?}", t.parameters);
        assert!(matches!(c.trace(Uuid::new_v4()), Err(Error::NoRows)));
    }
}

#[test]
fn snappy() {
    for u in urls() {
        let mut cfg: Config = u.parse().unwrap();
        cfg.compressor(Some(Compressor::Snappy)).page_size(300);
        let mut c = match Conn::connect_config(&cfg) {
            Ok(c) => c,
            Err(Error::Config(m)) => {
                eprintln!("{u}: {m}; skipping");
                continue;
            }
            Err(e) => panic!("{e}"),
        };
        let ks = name("ks");
        c.execute(
            &format!("CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"),
            &(),
        )
        .unwrap();
        c.execute(&format!("CREATE TABLE {ks}.t (id int PRIMARY KEY, v text)"), &()).unwrap();
        let big = "snappy ".repeat(2000);
        for i in 0..1000 {
            c.execute(&format!("INSERT INTO {ks}.t (id, v) VALUES (?, ?)"), &(i, &big)).unwrap();
        }
        let mut n = 0;
        c.for_each(&format!("SELECT v FROM {ks}.t"), &(), |r| {
            assert_eq!(r.get::<&str, _>(0)?, big);
            n += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 1000);
        // A session compresses too.
        let s = Session::connect_config(&cfg).unwrap();
        let v: String = s.query_scalar(&format!("SELECT v FROM {ks}.t WHERE id = ?"), &(3,)).unwrap();
        assert_eq!(v, big);
        c.execute(&format!("DROP KEYSPACE {ks}"), &()).unwrap();
    }
}

#[test]
fn a_session_across_threads() {
    for u in urls() {
        let s = Session::connect(&u).unwrap();
        let ks = keyspace(&s, 1, false);
        s.execute(&format!("CREATE TABLE {ks}.t (id int PRIMARY KEY, v int)"), &()).unwrap();
        std::thread::scope(|scope| {
            for t in 0..8 {
                let s = s.clone();
                let ks = &ks;
                scope.spawn(move || {
                    for i in 0..100 {
                        let id = t * 1000 + i;
                        s.execute(&format!("INSERT INTO {ks}.t (id, v) VALUES (?, ?)"), &(id, i)).unwrap();
                        let v: i32 = s.query_scalar(&format!("SELECT v FROM {ks}.t WHERE id = ?"), &(id,)).unwrap();
                        assert_eq!(v, i);
                    }
                });
            }
        });
        let n: i64 = s.query_scalar(&format!("SELECT COUNT(*) FROM {ks}.t"), &()).unwrap();
        assert_eq!(n, 800);
        s.execute(&format!("DROP KEYSPACE {ks}"), &()).unwrap();
    }
}
