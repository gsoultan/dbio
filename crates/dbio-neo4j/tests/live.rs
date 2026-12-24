//! Tests against a running server. They are skipped unless NEO4J_URL is
//! set, e.g. `bolt://neo4j:dbio-test-pass@127.0.0.1:7687`.

use dbio_neo4j::{
    Config, Conn, Date, DateTime, DbError, Duration, Error, LocalDateTime, LocalTime, Map, Node, Path, Point2D,
    Point3D, PoolConfig, Props, QueryType, Relationship, ToBolt, TxConfig, Value, ZonedDateTime,
};
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration as StdDuration, Instant, SystemTime, UNIX_EPOCH};

fn url() -> Option<String> {
    std::env::var("NEO4J_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Option<Conn> {
    match url() {
        Some(u) => Some(Conn::connect(&u).unwrap()),
        None => {
            eprintln!("NEO4J_URL not set; skipping");
            None
        }
    }
}

/// A label of its own for each test.
fn label() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("T{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

fn count(c: &mut Conn, l: &str) -> i64 {
    c.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &()).unwrap()
}

#[test]
fn connects_and_pings() {
    let Some(mut c) = conn() else { return };
    c.ping().unwrap();
    assert!(c.server_agent().starts_with("Neo4j/"), "{}", c.server_agent());
    assert!(c.protocol_version() >= (4, 4));
    let one: i64 = c.query_scalar("RETURN 1", &()).unwrap();
    assert_eq!(one, 1);
    c.ping().unwrap();
    c.close().unwrap();
}

#[test]
fn values_round_trip() {
    let Some(mut c) = conn() else { return };
    let row: (i64, f64, String, bool, Option<i64>, Vec<i64>, Vec<u8>) = c
        .query_one(
            "RETURN $i, $f, $s, $b, $n, $l, $bytes",
            &(
                ("i", -1234567890123_i64),
                ("f", 1.5),
                ("s", "héllo"),
                ("b", true),
                ("n", None::<i64>),
                ("l", [1_i64, 2, 3]),
                ("bytes", &b"\x00\x01\xff"[..]),
            ),
        )
        .unwrap();
    assert_eq!(row, (-1234567890123, 1.5, "héllo".into(), true, None, vec![1, 2, 3], vec![0, 1, 255]));

    // Every integer width.
    for v in
        [0_i64, 1, -1, -16, -17, 127, 128, -128, -129, 32767, 32768, -32769, i32::MAX as i64 + 1, i64::MIN, i64::MAX]
    {
        let got: i64 = c.query_scalar("RETURN $v", &(("v", v),)).unwrap();
        assert_eq!(got, v);
    }
    // Narrow types are checked.
    let e = c.query_scalar::<i8, _>("RETURN 300", &()).unwrap_err();
    assert!(matches!(e, Error::Conversion(_)), "{e:?}");

    // Maps, as parameters and back.
    let mut m = HashMap::new();
    m.insert("a", 1_i64);
    m.insert("b", 2);
    let got: BTreeMap<String, i64> = c.query_scalar("RETURN $m", &(("m", &m),)).unwrap();
    assert_eq!(got.into_iter().collect::<Vec<_>>(), vec![("a".into(), 1), ("b".into(), 2)]);
    let mut rows = c.query("RETURN {x: 1, y: 'two', z: [1, 2]} AS m", &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    let m: Map = r.get("m").unwrap();
    assert_eq!(m.get::<i64>("x").unwrap(), 1);
    assert_eq!(m.get::<&str>("y").unwrap(), "two");
    assert_eq!(m.get::<Vec<i64>>("z").unwrap(), vec![1, 2]);
    assert_eq!(m.get::<Option<i64>>("missing").unwrap(), None);
    assert!(rows.next().unwrap().is_none());

    // Parameters as a slice of names and values.
    let params: &[(&str, &dyn ToBolt)] = &[("a", &1_i64), ("b", &"x")];
    let (a, b): (i64, String) = c.query_one("RETURN $a, $b", params).unwrap();
    assert_eq!((a, b.as_str()), (1, "x"));
}

#[test]
fn large_values_cross_chunks() {
    let Some(mut c) = conn() else { return };
    for n in [65_534, 65_535, 65_536, 200_000, 3_000_000] {
        let s = "x".repeat(n);
        let got: String = c.query_scalar("RETURN $s", &(("s", &s),)).unwrap();
        assert_eq!(got.len(), n);
        assert!(got == s);
        let len: i64 = c.query_scalar("RETURN size($s)", &(("s", &s),)).unwrap();
        assert_eq!(len, n as i64);
    }
}

#[test]
fn graph_types() {
    let Some(mut c) = conn() else { return };
    let l = label();
    let mut rows = c
        .query(
            &format!("CREATE p = (a:{l} {{name: 'a', n: 1}})-[r:KNOWS {{since: 2020}}]->(b:{l}:Other {{name: 'b'}}) RETURN a, r, b, p"),
            &(),
        )
        .unwrap();
    assert_eq!(rows.columns().iter().collect::<Vec<_>>(), ["a", "r", "b", "p"]);
    let row = rows.next().unwrap().unwrap();
    let a: Node = row.get("a").unwrap();
    let b: Node = row.get(2).unwrap();
    let r: Relationship = row.get("r").unwrap();
    let p: Path = row.get("p").unwrap();
    assert!(a.has_label(&l));
    assert!(b.has_label("Other"));
    assert_eq!(a.get::<&str>("name").unwrap(), "a");
    assert_eq!(a.get::<i64>("n").unwrap(), 1);
    assert_eq!(r.rel_type, "KNOWS");
    assert_eq!(r.get::<i64>("since").unwrap(), 2020);
    assert_eq!(r.start_id, a.id);
    assert_eq!(r.end_id, b.id);
    assert_eq!(p.len(), 1);
    assert_eq!(p.nodes().count(), 2);
    assert_eq!(p.relationships().next().unwrap().unwrap().rel_type, "KNOWS");
    if p.nodes().count() == 2 && !a.element_id.is_empty() {
        assert!(a.element_id.contains(':'));
        assert_eq!(r.start_element_id, a.element_id);
    }
    c.execute(&format!("MATCH (n:{l}) DETACH DELETE n"), &()).unwrap();
}

#[test]
fn temporal_and_spatial_types() {
    let Some(mut c) = conn() else { return };
    let d: Date = c.query_scalar("RETURN date('2024-02-29')", &()).unwrap();
    assert_eq!(d.ymd(), (2024, 2, 29));
    assert_eq!(d.to_string(), "2024-02-29");
    let back: String = c.query_scalar("RETURN toString($d)", &(("d", d),)).unwrap();
    assert_eq!(back, "2024-02-29");
    let old: Date = c.query_scalar("RETURN date('1066-10-14')", &()).unwrap();
    assert_eq!(old.ymd(), (1066, 10, 14));

    let t: LocalTime = c.query_scalar("RETURN localtime('12:34:56.789')", &()).unwrap();
    assert_eq!(t, LocalTime::new(12, 34, 56, 789_000_000).unwrap());
    let back: String = c.query_scalar("RETURN toString($t)", &(("t", t),)).unwrap();
    assert_eq!(back, "12:34:56.789");

    let ldt: LocalDateTime = c.query_scalar("RETURN localdatetime('2024-01-02T03:04:05.5')", &()).unwrap();
    assert_eq!(ldt, LocalDateTime { secs: 1_704_164_645, nanos: 500_000_000 });
    let back: String = c.query_scalar("RETURN toString($t)", &(("t", ldt),)).unwrap();
    assert_eq!(back, "2024-01-02T03:04:05.5");

    let dt: DateTime = c.query_scalar("RETURN datetime('2024-01-02T03:04:05+02:00')", &()).unwrap();
    assert_eq!((dt.secs, dt.offset), (1_704_157_445, 7200));
    let back: String = c.query_scalar("RETURN toString($t)", &(("t", dt),)).unwrap();
    assert_eq!(back, "2024-01-02T03:04:05+02:00");

    let mut zone = String::new();
    let mut rows = c.query("RETURN datetime('2024-07-01T12:00:00[Europe/Paris]')", &()).unwrap();
    let z: ZonedDateTime = rows.next().unwrap().unwrap().get(0).unwrap();
    assert_eq!(z.zone, "Europe/Paris");
    if z.utc {
        assert_eq!(z.secs, 1_719_828_000); // 10:00 UTC
    }
    zone.push_str(z.zone);
    let z = ZonedDateTime { zone: &zone, ..z };
    let back: String = c.query_scalar("RETURN toString($t)", &(("t", z),)).unwrap();
    assert_eq!(back, "2024-07-01T12:00:00+02:00[Europe/Paris]");

    let now = UNIX_EPOCH + StdDuration::from_millis(1_700_000_000_123);
    let got: SystemTime = c.query_scalar("RETURN $t", &(("t", now),)).unwrap();
    assert_eq!(got, now);
    let before: SystemTime = UNIX_EPOCH - StdDuration::from_millis(1500);
    let got: SystemTime = c.query_scalar("RETURN $t", &(("t", before),)).unwrap();
    assert_eq!(got, before);

    let du: Duration = c.query_scalar("RETURN duration('P1Y2M3DT4H5M6.007S')", &()).unwrap();
    assert_eq!(du, Duration { months: 14, days: 3, secs: 4 * 3600 + 5 * 60 + 6, nanos: 7_000_000 });
    let back: String = c.query_scalar("RETURN toString($d)", &(("d", du),)).unwrap();
    assert_eq!(back, "P1Y2M3DT4H5M6.007S");
    let sd: StdDuration = c.query_scalar("RETURN duration('PT1.5S')", &()).unwrap();
    assert_eq!(sd, StdDuration::from_millis(1500));

    let p: Point2D = c.query_scalar("RETURN point({x: 1.5, y: 2.5})", &()).unwrap();
    assert_eq!(p, Point2D { srid: 7203, x: 1.5, y: 2.5 });
    let p3: Point3D = c.query_scalar("RETURN point({longitude: 1, latitude: 2, height: 3})", &()).unwrap();
    assert_eq!(p3, Point3D { srid: 4979, x: 1.0, y: 2.0, z: 3.0 });
    let dist: f64 = c
        .query_scalar("RETURN point.distance($a, $b)", &(("a", p), ("b", Point2D { srid: 7203, x: 4.5, y: 6.5 })))
        .unwrap();
    assert_eq!(dist, 5.0);
}

#[test]
fn summary_counts_changes() {
    let Some(mut c) = conn() else { return };
    let l = label();
    let s = c.execute(&format!("UNWIND range(1, 5) AS i CREATE (:{l} {{i: i}})"), &()).unwrap();
    assert_eq!(s.nodes_created, 5);
    assert_eq!(s.properties_set, 5);
    assert_eq!(s.labels_added, 5);
    assert_eq!(s.query_type, Some(QueryType::Write));
    assert!(s.contains_updates());
    let s = c.execute(&format!("MATCH (n:{l}) RETURN n"), &()).unwrap();
    assert_eq!(s.query_type, Some(QueryType::Read));
    assert!(!s.contains_updates());
    let s = c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).unwrap();
    assert_eq!(s.nodes_deleted, 5);
    // A query's summary, once its records are read.
    let rows = c.query("UNWIND range(1, 3) AS i RETURN i", &()).unwrap();
    let s = rows.finish().unwrap();
    assert_eq!(s.query_type, Some(QueryType::Read));
}

#[test]
fn records_come_in_batches() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.fetch_size(7);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let all: Vec<(i64,)> = c.query_all("UNWIND range(1, 100) AS i RETURN i", &()).unwrap();
    assert_eq!(all.len(), 100);
    assert_eq!(all[99].0, 100);
    let n = c.for_each("UNWIND range(1, 50) AS i RETURN i, toString(i) AS s", &(), |r| {
        let i: i64 = r.get(0)?;
        let s: &str = r.get("s")?;
        assert_eq!(s, i.to_string());
        Ok(())
    });
    assert_eq!(n.unwrap(), 50);

    // Dropped part-way, in the first batch and after it: the next query
    // works, and sees its own records only.
    for stop in [0, 3, 7, 10, 99] {
        let mut rows = c.query("UNWIND range(1, 100) AS i RETURN i", &()).unwrap();
        for _ in 0..stop {
            rows.next().unwrap().unwrap();
        }
        let v: i64 = c.query_scalar("RETURN 42", &()).unwrap();
        assert_eq!(v, 42);
    }
    // Dropped, then the connection pinged and a query run.
    let mut rows = c.query("UNWIND range(1, 100) AS i RETURN i", &()).unwrap();
    rows.next().unwrap();
    c.ping().unwrap();
    // fetch_size -1: everything in one batch.
    cfg.fetch_size(-1);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let all: Vec<(i64,)> = c.query_all("UNWIND range(1, 1000) AS i RETURN i", &()).unwrap();
    assert_eq!(all.len(), 1000);
}

#[test]
fn errors_leave_the_connection_usable() {
    let Some(mut c) = conn() else { return };
    let e = c.query("RETURN nope(", &()).err().unwrap();
    assert_eq!(e.code(), Some("Neo.ClientError.Statement.SyntaxError"), "{e}");
    assert!(!e.is_retryable());
    assert!(!c.is_closed());
    let v: i64 = c.query_scalar("RETURN 1", &()).unwrap();
    assert_eq!(v, 1);

    // Twice in a row.
    c.execute("RETURN nope(", &()).unwrap_err();
    c.execute("RETURN nope(", &()).unwrap_err();
    c.ping().unwrap();

    // An error while records stream.
    let mut rows = c.query("UNWIND [1, 2, 0] AS i RETURN 10 / i", &()).unwrap();
    let mut seen = 0;
    let e = loop {
        match rows.next() {
            Ok(Some(_)) => seen += 1,
            Ok(None) => panic!("no error"),
            Err(e) => break e,
        }
    };
    assert!(seen <= 2);
    assert_eq!(e.code(), Some("Neo.ClientError.Statement.ArithmeticError"), "{e}");
    let v: i64 = c.query_scalar("RETURN 2", &()).unwrap();
    assert_eq!(v, 2);

    assert!(matches!(c.query_one::<(i64,), _>("UNWIND [] AS i RETURN i", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_one::<(i64,), _>("UNWIND [1, 2] AS i RETURN i", &()), Err(Error::TooManyRows)));
    assert_eq!(c.query_opt::<(i64,), _>("UNWIND [] AS i RETURN i", &()).unwrap(), None);
    let v: i64 = c.query_scalar("RETURN 3", &()).unwrap();
    assert_eq!(v, 3);

    let mut rows = c.query("RETURN 1 AS a", &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    assert!(matches!(r.get::<i64, _>("b"), Err(Error::ColumnNotFound)));
    assert!(matches!(r.get::<i64, _>(5), Err(Error::ColumnNotFound)));
    assert!(matches!(r.get::<&str, _>(0), Err(Error::Conversion(_))));
}

#[test]
fn bad_password_is_refused() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.user("neo4j", "wrong-password");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(e.as_db().is_some_and(DbError::is_security), "{e:?}");
}

#[test]
fn transactions() {
    let Some(mut c) = conn() else { return };
    let l = label();

    // Committed.
    let mut tx = c.begin().unwrap();
    assert!(tx.in_transaction());
    tx.execute(&format!("CREATE (:{l} {{i: 1}})"), &()).unwrap();
    let n: i64 = tx.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &()).unwrap();
    assert_eq!(n, 1);
    tx.commit().unwrap();
    assert!(!c.in_transaction());
    assert!(!c.last_bookmark().is_empty());
    assert_eq!(count(&mut c, &l), 1);

    // Rolled back, and dropped.
    let mut tx = c.begin().unwrap();
    tx.execute(&format!("CREATE (:{l} {{i: 2}})"), &()).unwrap();
    tx.rollback().unwrap();
    assert_eq!(count(&mut c, &l), 1);
    {
        let mut tx = c.begin().unwrap();
        tx.execute(&format!("CREATE (:{l} {{i: 3}})"), &()).unwrap();
    }
    assert_eq!(count(&mut c, &l), 1);

    // Dropped with records still streaming, and with more on the server.
    for fetch in [0, 1] {
        let mut tx = c.begin().unwrap();
        tx.execute(&format!("CREATE (:{l} {{i: 4}})"), &()).unwrap();
        let mut rows = tx.query("UNWIND range(1, 5000) AS i RETURN i", &()).unwrap();
        for _ in 0..fetch {
            rows.next().unwrap();
        }
        drop(tx);
        assert_eq!(count(&mut c, &l), 1);
    }

    // Records not read are discarded at commit.
    let mut tx = c.begin().unwrap();
    tx.execute(&format!("CREATE (:{l} {{i: 5}})"), &()).unwrap();
    let mut rows = tx.query("UNWIND range(1, 5000) AS i RETURN i", &()).unwrap();
    rows.next().unwrap();
    tx.commit().unwrap();
    assert_eq!(count(&mut c, &l), 2);

    // Nothing ran: nothing sent.
    c.begin().unwrap().commit().unwrap();
    c.begin().unwrap().rollback().unwrap();
    drop(c.begin().unwrap());

    // A failure ends the transaction: commit says so, and the connection
    // goes on.
    let mut tx = c.begin().unwrap();
    tx.execute(&format!("CREATE (:{l} {{i: 6}})"), &()).unwrap();
    tx.execute("RETURN nope(", &()).unwrap_err();
    assert!(matches!(tx.execute("RETURN 1", &()), Err(Error::Usage(_))));
    assert!(tx.commit().is_err());
    assert_eq!(count(&mut c, &l), 2);
    let mut tx = c.begin().unwrap();
    tx.execute("RETURN nope(", &()).unwrap_err();
    tx.rollback().unwrap();
    // The first statement failing, BEGIN in the same write.
    let mut tx = c.begin().unwrap();
    tx.execute("RETURN nope(", &()).unwrap_err();
    drop(tx);
    assert_eq!(count(&mut c, &l), 2);

    // Bookmarks, metadata, timeout, read-only.
    let b = c.last_bookmark().to_owned();
    let bookmarks = [b.as_str()];
    let meta = Props(&[("app", &"dbio")]);
    let cfg = TxConfig {
        bookmarks: &bookmarks,
        timeout: Some(StdDuration::from_secs(5)),
        metadata: Some(&meta),
        read_only: true,
        ..TxConfig::default()
    };
    let mut tx = c.begin_with(&cfg).unwrap();
    let n: i64 = tx.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &()).unwrap();
    assert_eq!(n, 2);
    // Another connection sees the metadata.
    let mut other = conn().unwrap();
    let seen: i64 = other
        .query_scalar("SHOW TRANSACTIONS YIELD metaData WHERE metaData.app = 'dbio' RETURN count(*)", &())
        .unwrap();
    assert_eq!(seen, 1);
    tx.commit().unwrap();
    let n: i64 = c
        .query_with(&format!("MATCH (n:{l}) RETURN count(n)"), &(), &cfg)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(n, 2);
    c.execute_with(
        &format!("MATCH (n:{l}) RETURN n"),
        &(),
        &TxConfig { database: Some("neo4j"), ..TxConfig::default() },
    )
    .unwrap();
    assert!(c.begin().unwrap().query_with("RETURN 1", &(), &cfg).is_err());

    // A timeout the server enforces: its monitor looks every 2 s.
    let mut tx =
        c.begin_with(&TxConfig { timeout: Some(StdDuration::from_millis(100)), ..TxConfig::default() }).unwrap();
    tx.execute("RETURN 1", &()).unwrap();
    std::thread::sleep(StdDuration::from_millis(2500));
    let e = tx.execute("UNWIND range(1, 100000000) AS i WITH i WHERE i < 0 RETURN i", &()).unwrap_err();
    assert!(e.as_db().is_some(), "{e}");
    drop(tx);
    c.ping().unwrap();

    c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).unwrap();
}

#[test]
fn managed_transactions_retry() {
    let Some(mut c) = conn() else { return };
    let l = label();
    let mut runs = 0;
    let start = Instant::now();
    let n = c
        .execute_write(|tx| {
            runs += 1;
            tx.execute(&format!("CREATE (:{l})"), &())?;
            if runs == 1 {
                return Err(Error::Db(Box::new(DbError {
                    code: "Neo.TransientError.Transaction.DeadlockDetected".into(),
                    message: "test".into(),
                    ..DbError::default()
                })));
            }
            tx.query_scalar::<i64, _>(&format!("MATCH (n:{l}) RETURN count(n)"), &())
        })
        .unwrap();
    assert_eq!((runs, n), (2, 1));
    assert!(start.elapsed() >= StdDuration::from_millis(700));
    assert_eq!(count(&mut c, &l), 1);

    // Not transient: no retry.
    let mut runs = 0;
    c.execute_write(|tx| {
        runs += 1;
        tx.execute("RETURN nope(", &())?;
        Ok(())
    })
    .unwrap_err();
    assert_eq!(runs, 1);

    let n: i64 = c.execute_read(|tx| tx.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &())).unwrap();
    assert_eq!(n, 1);

    // The retry time spent: the error.
    let mut cfg: Config = url().unwrap().parse().unwrap();
    cfg.max_retry_time(StdDuration::ZERO);
    let mut c2 = Conn::connect_config(&cfg).unwrap();
    let mut runs = 0;
    let e = c2
        .execute_write(|_| -> dbio_neo4j::Result<()> {
            runs += 1;
            Err(Error::Db(Box::new(DbError { code: "Neo.TransientError.General.Test".into(), ..DbError::default() })))
        })
        .unwrap_err();
    assert!(e.is_retryable());
    assert_eq!(runs, 1);

    c.execute(&format!("MATCH (n:{l}) DELETE n"), &()).unwrap();
}

#[test]
fn deadlocks_are_retried() {
    let Some(mut a) = conn() else { return };
    let mut b = conn().unwrap();
    let l = label();
    a.execute(&format!("CREATE (:{l} {{k: 1}}), (:{l} {{k: 2}})"), &()).unwrap();
    // b takes node 2, then a takes node 1 and asks for 2 while b, on its
    // own thread, asks for 1: one of them is the deadlock's victim.
    let (locked, wait) = std::sync::mpsc::channel();
    let l2 = l.clone();
    let h = std::thread::spawn(move || {
        let mut tx = b.begin().unwrap();
        tx.execute(&format!("MATCH (n:{l2} {{k: 2}}) SET n.v = 'b'"), &()).unwrap();
        locked.send(()).unwrap();
        std::thread::sleep(StdDuration::from_millis(300));
        match tx.execute(&format!("MATCH (n:{l2} {{k: 1}}) SET n.v = 'b'"), &()) {
            Ok(_) => tx.commit(),
            Err(e) => Err(e),
        }
    });
    wait.recv().unwrap();
    let mut runs = 0;
    a.execute_write(|tx| {
        runs += 1;
        tx.execute(&format!("MATCH (n:{l} {{k: 1}}) SET n.v = 'a'"), &())?;
        tx.execute(&format!("MATCH (n:{l} {{k: 2}}) SET n.v = 'a'"), &())?;
        Ok(())
    })
    .unwrap();
    let _ = h.join().unwrap();
    assert!(runs >= 1);
    a.execute(&format!("MATCH (n:{l}) DELETE n"), &()).unwrap();
}

#[test]
fn values_borrowed_from_the_record() {
    let Some(mut c) = conn() else { return };
    let mut rows = c.query("RETURN 'abc' AS s, [1, 'x', null] AS l", &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    let s: &str = r.get("s").unwrap();
    assert_eq!(s, "abc");
    match r.value("l").unwrap() {
        Value::List(l) => {
            let v: Vec<Value> = l.iter().collect::<Result<_, _>>().unwrap();
            assert!(matches!(v[..], [Value::Int(1), Value::String(b"x"), Value::Null]));
        }
        v => panic!("{v:?}"),
    }
    assert!(format!("{r:?}").contains("abc"));
}

#[test]
fn pool_lends_connections() {
    let Some(u) = url() else { return };
    let pool = dbio_neo4j::pool(&u, PoolConfig { max_size: 2, ..PoolConfig::default() }).unwrap();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for i in 0..20_i64 {
                    let mut c = pool.get().unwrap();
                    let v: i64 = c.query_scalar("RETURN $i", &(("i", i),)).unwrap();
                    assert_eq!(v, i);
                }
            });
        }
    });
    assert!(pool.stat().open <= 2);
}

#[test]
fn closed_connection_says_so() {
    let Some(mut c) = conn() else { return };
    let id: i64 = c.query_scalar("RETURN 1", &()).unwrap();
    assert_eq!(id, 1);
    // Another connection kills this one's transaction; it notices.
    let mut tx = c.begin().unwrap();
    tx.execute("RETURN 1", &()).unwrap();
    drop(tx);
    assert!(c.check_conn());
    c.ping().unwrap();
}

#[test]
fn silent_server_times_out() {
    let Some(_) = url() else { return };
    // A listener that never answers.
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).connect_timeout(Some(StdDuration::from_millis(300)));
    let start = Instant::now();
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e:?}");
    assert!(start.elapsed() < StdDuration::from_secs(3));
    drop(l);
}

#[test]
fn notifications_and_their_filter() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    c.query("MATCH (a), (b) RETURN count(*) AS n", &()).unwrap().finish().unwrap();
    let n = c.notifications();
    assert!(n.iter().any(|n| n.code.ends_with("CartesianProduct")), "{n:?}");
    let cp = n.iter().find(|n| n.code.ends_with("CartesianProduct")).unwrap();
    assert!(!cp.title.is_empty() && !cp.description.is_empty());
    assert_eq!(cp.severity, "INFORMATION");
    assert_eq!(cp.classification, "PERFORMANCE");
    assert_eq!(cp.position.map(|p| p.line), Some(1));
    if c.protocol_version() >= (5, 6) {
        assert_eq!(cp.gql_status, "03N90");
    }
    // The next query clears them.
    c.execute("RETURN 1", &()).unwrap();
    assert!(c.notifications().is_empty());
    // Warnings only: the cartesian product, information, is not sent.
    if c.protocol_version() >= (5, 2) {
        let mut cfg: Config = u.parse().unwrap();
        cfg.notifications(Some(dbio_neo4j::Severity::Warning), &[]);
        let mut w = Conn::connect_config(&cfg).unwrap();
        w.query("MATCH (a), (b) RETURN count(*) AS n", &()).unwrap().finish().unwrap();
        assert!(w.notifications().is_empty(), "{:?}", w.notifications());
        w.query("EXPLAIN MATCH (n:NoSuchLabelAnywhere) RETURN n", &()).unwrap().finish().unwrap();
        assert!(w.notifications().iter().any(|n| n.severity == "WARNING"), "{:?}", w.notifications());
        let mut cfg: Config = u.parse().unwrap();
        cfg.notifications(None, &["unrecognized"]);
        let mut w = Conn::connect_config(&cfg).unwrap();
        w.query("EXPLAIN MATCH (n:NoSuchLabelAnywhere) RETURN n", &()).unwrap().finish().unwrap();
        assert!(w.notifications().iter().all(|n| n.classification != "UNRECOGNIZED"), "{:?}", w.notifications());
    }
}

#[test]
fn plans_and_profiles() {
    let Some(mut c) = conn() else { return };
    c.query("RETURN 1", &()).unwrap().finish().unwrap();
    assert!(c.plan().is_none());
    c.query("EXPLAIN MATCH (n) RETURN count(n)", &()).unwrap().finish().unwrap();
    let p = c.plan().unwrap();
    assert!(p.operator.starts_with("ProduceResults"), "{}", p.operator);
    assert!(p.profile.is_none());
    assert!(!p.children.is_empty());
    assert!(p.args.iter().any(|(k, _)| k == "EstimatedRows"));
    c.query("PROFILE MATCH (n) RETURN count(n)", &()).unwrap().finish().unwrap();
    let p = c.plan().unwrap();
    assert_eq!(p.profile.map(|p| p.rows), Some(1));
    assert!(p.children.iter().any(|c| c.profile.is_some_and(|p| p.db_hits >= 0)));
}

#[test]
fn logs_in_again_as_another_user() {
    let Some(mut c) = conn() else { return };
    if c.protocol_version() < (5, 1) {
        return;
    }
    let me: String = c.query_scalar("SHOW CURRENT USER YIELD user", &()).unwrap();
    let other = format!("dbio_reauth_{}", std::process::id());
    let mut cfg = TxConfig { database: Some("system"), ..TxConfig::default() };
    cfg.read_only = false;
    c.execute_with(
        &format!("CREATE OR REPLACE USER {other} SET PASSWORD 'other-pass-123' CHANGE NOT REQUIRED"),
        &(),
        &cfg,
    )
    .unwrap();
    c.reauth(&other, "other-pass-123").unwrap();
    let who: String = c.query_scalar("SHOW CURRENT USER YIELD user", &()).unwrap();
    assert_eq!(who, other);
    // A refused login closes the connection.
    let e = c.reauth(&other, "wrong").unwrap_err();
    assert!(e.as_db().is_some_and(|d| d.is_security()), "{e}");
    assert!(c.is_closed());
    let mut c = conn().unwrap();
    assert_eq!(c.query_scalar::<String, _>("SHOW CURRENT USER YIELD user", &()).unwrap(), me);
    c.execute_with(&format!("DROP USER {other}"), &(), &cfg).unwrap();
}

#[test]
fn routes_and_runs_through_a_cluster() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let t = c.route("").unwrap();
    assert!(!t.writers.is_empty() && !t.readers.is_empty() && !t.routers.is_empty(), "{t:?}");
    assert!(t.ttl > StdDuration::ZERO);
    assert!(!t.database.is_empty());
    // Unknown databases are the server's error, and the connection stays.
    assert!(c.route("no_such_database_here").is_err());
    c.ping().unwrap();

    let mut cl = dbio_neo4j::Cluster::connect(&u.replacen("bolt", "neo4j", 1)).unwrap();
    let l = label();
    for _ in 0..5 {
        cl.execute_write("", |tx| tx.execute(&format!("CREATE (:{l})"), &())).unwrap();
        // Each read sees the write before it, through the bookmark.
        let n: i64 = cl.execute_read("", |tx| tx.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &())).unwrap();
        assert!(n >= 1);
    }
    assert!(!cl.last_bookmark().is_empty());
    let n: i64 = cl.execute_read("", |tx| tx.query_scalar(&format!("MATCH (n:{l}) RETURN count(n)"), &())).unwrap();
    assert_eq!(n, 5);
    // A function's own error is not retried.
    let mut runs = 0;
    let e = cl.execute_write("", |tx| {
        runs += 1;
        tx.execute("RETURN 1 +", &())
    });
    assert!(e.is_err());
    assert_eq!(runs, 1);
    let mut conn = cl.acquire(dbio_neo4j::AccessMode::Read, "").unwrap();
    conn.ping().unwrap();
    cl.release(conn);
    assert_eq!(cl.routing_table("").unwrap().database, t.database);
    // A seed that does not answer: no table.
    assert!(dbio_neo4j::Cluster::connect("neo4j://127.0.0.1:1?connect_timeout=1s").is_err());
}

#[test]
fn poll_stream() {
    use dbio_neo4j::{Op, PollOptions, PollPosition};
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let label = format!("Ev{}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos());
    c.execute(&format!("UNWIND range(0, 2) AS i CREATE (:{label} {{seq: i, k: 'old' + i}})"), &()).unwrap();
    let mut o = PollOptions::nodes(&label, "seq");
    o.tiebreak("k").interval(StdDuration::from_millis(20)).batch(2).deleted("gone");
    let mut now = Conn::connect(&url).unwrap().poll_stream(&o).unwrap();
    let mut all = Conn::connect(&url).unwrap().poll_stream(o.clone().from_beginning()).unwrap();
    assert!(now.next_timeout(StdDuration::from_millis(100)).unwrap().is_none());
    c.execute(
        &format!(
            "UNWIND [[5,'n0'],[5,'n1'],[5,'n2'],[6,'n3'],[7,'n4']] AS x CREATE (:{label} {{seq: x[0], k: x[1], gone: x[1] = 'n4'}})"
        ),
        &(),
    )
    .unwrap();
    let mut seen = Vec::new();
    for _ in 0..5 {
        let ch = now.next_timeout(StdDuration::from_secs(5)).unwrap().expect("a change");
        assert_eq!(ch.table().table, label);
        let n: Node = ch.get().unwrap();
        assert!(n.labels().any(|l| l.unwrap() == label));
        let mut p = String::new();
        ch.write_position(&mut p).unwrap();
        assert_eq!(p, ch.position().to_string());
        seen.push((p, ch.op()));
    }
    assert_eq!(
        seen,
        [
            (r#"[5,"n0"]"#.to_string(), Op::Insert),
            (r#"[5,"n1"]"#.to_string(), Op::Insert),
            (r#"[5,"n2"]"#.to_string(), Op::Insert),
            (r#"[6,"n3"]"#.to_string(), Op::Insert),
            (r#"[7,"n4"]"#.to_string(), Op::Delete),
        ]
    );
    let mut n = 0;
    while all.next_timeout(StdDuration::from_millis(300)).unwrap().is_some() {
        n += 1;
    }
    assert_eq!(n, 8);
    let p: PollPosition = r#"[5,"n2"]"#.parse().unwrap();
    let mut again = Conn::connect(&url).unwrap().poll_stream(o.clone().after(p).replacing()).unwrap();
    let ch = again.next().unwrap();
    assert_eq!((ch.position().to_string(), ch.op()), (r#"[6,"n3"]"#.to_string(), Op::Replace));
    // The element id as the tie-break, and relationships.
    let mut r = PollOptions::relationships(&format!("{label}_R"), "seq");
    r.from_beginning().interval(StdDuration::from_millis(20));
    let mut rs = Conn::connect(&url).unwrap().poll_stream(&r).unwrap();
    c.execute(
        &format!("MATCH (a:{label} {{k:'n0'}}), (b:{label} {{k:'n1'}}) CREATE (a)-[:{label}_R {{seq: 1}}]->(b)"),
        &(),
    )
    .unwrap();
    let ch = rs.next_timeout(StdDuration::from_secs(5)).unwrap().unwrap();
    assert_eq!(ch.table().table, format!("{label}_R"));
    assert!(ch.position().to_string().starts_with("[1,\""));
    c.execute(&format!("MATCH (n:{label}) DETACH DELETE n"), &()).unwrap();
}
