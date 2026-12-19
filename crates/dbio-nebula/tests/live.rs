//! Tests against a running graph service. They are skipped unless
//! NEBULA_URL is set, e.g. `nebula://root:nebula@127.0.0.1:9669/dbio_test`;
//! the space must exist. The tags and edge types the tests use are made
//! here.

use dbio_nebula::{
    Config, Conn, Date, DateTime, Edge, Error, Geography, List, Map, Path, PoolConfig, Props, Time, ToValue, Value,
    Vertex, code,
};
use std::collections::BTreeMap;
use std::sync::Once;
use std::time::{Duration as StdDuration, Instant, UNIX_EPOCH};

fn url() -> Option<String> {
    std::env::var("NEBULA_URL").ok().filter(|u| !u.is_empty())
}

/// A connection, once the schema the tests use is ready.
fn conn() -> Option<Conn> {
    let u = url().or_else(|| {
        eprintln!("NEBULA_URL not set; skipping");
        None
    })?;
    let mut c = Conn::connect(&u).unwrap();
    static SCHEMA: Once = Once::new();
    SCHEMA.call_once(|| schema(&mut c));
    Some(c)
}

/// Makes the tags and edge type, and waits until the storage service knows
/// them: schema changes reach it with the next heartbeat.
fn schema(c: &mut Conn) {
    c.execute("CREATE TAG IF NOT EXISTS person(name string, age int)", &()).unwrap();
    c.execute("CREATE EDGE IF NOT EXISTS knows(since int)", &()).unwrap();
    let start = Instant::now();
    loop {
        let r = c.execute("INSERT VERTEX person(name, age) VALUES 'probe':('probe', 0)", &()).map(|_| ());
        let e = c.execute("INSERT EDGE knows(since) VALUES 'probe'->'probe':(0)", &()).map(|_| ());
        match (r, e) {
            (Ok(()), Ok(())) => return,
            (r, e) if start.elapsed() > StdDuration::from_secs(60) => panic!("schema not ready: {r:?} {e:?}"),
            _ => std::thread::sleep(StdDuration::from_millis(500)),
        }
    }
}

/// Vertex ids of a test's own.
fn vid(name: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("{name}{}_{}", std::process::id() % 100_000, N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn connects_and_pings() {
    let Some(mut c) = conn() else { return };
    c.ping().unwrap();
    assert_eq!(c.space(), "dbio_test");
    assert_ne!(c.session_id(), 0);
    assert!(!c.time_zone().0.is_empty());
    let one: i64 = c.query_scalar("YIELD 1", &()).unwrap();
    assert_eq!(one, 1);
    assert!(!c.is_closed());
    assert!(c.check_conn());
    c.close().unwrap();
}

#[test]
#[allow(clippy::type_complexity)]
fn values_round_trip() {
    let Some(mut c) = conn() else { return };
    let dt = DateTime {
        date: Date { year: 2024, month: 2, day: 29 },
        time: Time { hour: 3, minute: 4, second: 5, microsecond: 6 },
    };
    let row: (i64, f64, String, bool, Option<i64>, Vec<i64>, BTreeMap<String, String>, Date, DateTime, Time) = c
        .query_one(
            "YIELD $i, $f, $s, $b, $n, $l, $m, $d, $dt, $t",
            &(
                ("i", -1234567890123_i64),
                ("f", 1.5),
                ("s", "héllo"),
                ("b", true),
                ("n", None::<i64>),
                ("l", [1_i64, 2, 3]),
                ("m", Props(&[("k", &"v")])),
                ("d", dt.date),
                ("dt", dt),
                ("t", dt.time),
            ),
        )
        .unwrap();
    assert_eq!(row.0, -1234567890123);
    assert_eq!(row.1, 1.5);
    assert_eq!(row.2, "héllo");
    assert!(row.3);
    assert_eq!(row.4, None);
    assert_eq!(row.5, [1, 2, 3]);
    assert_eq!(row.6.get("k").map(String::as_str), Some("v"));
    assert_eq!((row.7, row.8, row.9), (dt.date, dt, dt.time));
    let t = dt.to_system_time().unwrap();
    let back: std::time::SystemTime = c.query_scalar("YIELD $t", &(("t", t),)).unwrap();
    assert_eq!(back, t);
    assert!(back > UNIX_EPOCH);

    // Values of the server's own making.
    let rs = c
        .execute(
            "YIELD 1 / 0.0 AS inf, [1, 'a', [2.5]] AS l, {a: {b: 1}} AS m, \
             duration({years: 1, days: 2, seconds: 3}) AS dur, NULL AS n",
            &(),
        )
        .unwrap();
    assert_eq!(rs.columns().iter().collect::<Vec<_>>(), ["inf", "l", "m", "dur", "n"]);
    let r = rs.row(0).unwrap();
    let l: List = r.get("l").unwrap();
    let items: Vec<Value> = l.iter().collect::<Result<_, _>>().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0], Value::Int(1));
    assert_eq!(items[1], Value::String(b"a"));
    let inner: Vec<f64> = dbio_nebula::FromValue::from_value(items[2]).unwrap();
    assert_eq!(inner, [2.5]);
    let m: Map = r.get("m").unwrap();
    let inner: Map = m.get("a").unwrap();
    assert_eq!(inner.get::<i64>("b").unwrap(), 1);
    let d: dbio_nebula::Duration = r.get("dur").unwrap();
    assert_eq!((d.months, d.seconds), (12, 2 * 86400 + 3));
    assert!(r.value("n").unwrap().is_null());
    assert_eq!(r.get::<Option<i64>, _>("n").unwrap(), None);
    // Conversions that cannot be made are errors, not panics.
    assert!(matches!(r.get::<i64, _>("l"), Err(Error::Conversion(_))));
    assert!(matches!(r.get::<i8, _>(9), Err(Error::ColumnNotFound)));
    assert!(matches!(r.get::<i8, _>("nope"), Err(Error::ColumnNotFound)));
    assert!(format!("{r:?}").contains("\"a\""));
}

#[test]
fn vertices_edges_and_paths() {
    let Some(mut c) = conn() else { return };
    let (a, b) = (vid("ada"), vid("bob"));
    c.execute(
        "INSERT VERTEX person(name, age) VALUES $a:('Ada', 36), $b:('Bob', 40)",
        &(("a", a.as_str()), ("b", b.as_str())),
    )
    .unwrap_err(); // An id in VALUES cannot be a parameter.
    c.execute(&format!("INSERT VERTEX person(name, age) VALUES '{a}':('Ada', 36), '{b}':('Bob', 40)"), &()).unwrap();
    c.execute(&format!("INSERT EDGE knows(since) VALUES '{a}'->'{b}'@7:(1999)"), &()).unwrap();

    let rs = c
        .execute("MATCH p = (x:person)-[e:knows]->(y) WHERE id(x) == $a RETURN x, e, y, p", &(("a", a.as_str()),))
        .unwrap();
    assert_eq!(rs.len(), 1);
    let r = rs.row(0).unwrap();
    let x: Vertex = r.get("x").unwrap();
    assert_eq!(x.id().unwrap(), Value::String(a.as_bytes()));
    assert_eq!(x.tag_count(), 1);
    let t = x.tag("person").unwrap().unwrap();
    assert_eq!(t.props.get::<&str>("name").unwrap(), "Ada");
    assert_eq!(t.props.get::<i64>("age").unwrap(), 36);
    assert!(x.tag("place").unwrap().is_none());

    let e: Edge = r.get("e").unwrap();
    assert_eq!(e.src().unwrap(), Value::String(a.as_bytes()));
    assert_eq!(e.dst().unwrap(), Value::String(b.as_bytes()));
    assert_eq!((e.name, e.ranking), ("knows", 7));
    assert!(e.edge_type > 0);
    assert_eq!(e.props.get::<i64>("since").unwrap(), 1999);

    let p: Path = r.get("p").unwrap();
    assert_eq!(p.len(), 1);
    assert_eq!(p.src.id().unwrap(), Value::String(a.as_bytes()));
    let step = p.steps().next().unwrap().unwrap();
    assert_eq!(step.dst.id().unwrap(), Value::String(b.as_bytes()));
    assert_eq!((step.name, step.ranking), ("knows", 7));
    assert_eq!(step.props.get::<i64>("since").unwrap(), 1999);

    // GO and FETCH, and a property map.
    let name: String = c.query_scalar(&format!("GO FROM '{a}' OVER knows YIELD $$.person.name AS name"), &()).unwrap();
    assert_eq!(name, "Bob");
    let age: i64 = c.query_scalar(&format!("FETCH PROP ON person '{b}' YIELD person.age AS age"), &()).unwrap();
    assert_eq!(age, 40);
    c.execute(&format!("DELETE VERTEX '{a}', '{b}' WITH EDGE"), &()).unwrap();
}

#[test]
fn geography() {
    let Some(mut c) = conn() else { return };
    let rs = c
        .execute(
            "YIELD ST_Point(1.5, 2.5) AS p, ST_GeogFromText('LINESTRING(0 0, 1 1, 2 0)') AS l, \
             ST_GeogFromText('POLYGON((0 0, 1 0, 1 1, 0 0))') AS g",
            &(),
        )
        .unwrap();
    let r = rs.row(0).unwrap();
    match r.get("p").unwrap() {
        Geography::Point(p) => assert_eq!((p.x, p.y), (1.5, 2.5)),
        g => panic!("{g:?}"),
    }
    match r.get("l").unwrap() {
        Geography::LineString(l) => {
            let pts: Vec<_> = l.iter().map(|p| p.map(|p| (p.x, p.y))).collect::<Result<_, _>>().unwrap();
            assert_eq!(pts, [(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)]);
        }
        g => panic!("{g:?}"),
    }
    match r.get("g").unwrap() {
        Geography::Polygon(rings) => {
            assert_eq!(rings.len(), 1);
            assert_eq!(rings.iter().next().unwrap().unwrap().len(), 4);
        }
        g => panic!("{g:?}"),
    }
}

#[test]
fn helpers_and_errors() {
    let Some(mut c) = conn() else { return };
    let rows: Vec<(i64, String)> = c.query_all("UNWIND [1, 2, 3] AS i RETURN i, toString(i) AS s", &()).unwrap();
    assert_eq!(rows, [(1, "1".into()), (2, "2".into()), (3, "3".into())]);
    let none: Option<(i64,)> = c.query_opt("UNWIND [0] AS i WITH i WHERE i > 0 RETURN i", &()).unwrap();
    assert_eq!(none, None);
    assert!(matches!(c.query_one::<(i64,), _>("UNWIND [0] AS i WITH i WHERE i > 0 RETURN i", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_opt::<(i64,), _>("UNWIND [1, 2] AS i RETURN i", &()), Err(Error::TooManyRows)));
    let mut sum = 0;
    let n = c
        .for_each("UNWIND range(1, 10) AS i RETURN i", &(), |r| {
            sum += r.get::<i64, _>(0)?;
            Ok(())
        })
        .unwrap();
    assert_eq!((n, sum), (10, 55));

    let e = c.execute("YIELD nonsense(", &()).unwrap_err();
    assert_eq!(e.code(), Some(code::SYNTAX_ERROR), "{e}");
    assert!(!e.is_fatal());
    assert!(e.to_string().contains("syntax error"), "{e}");
    let e = c.execute("", &()).unwrap_err();
    assert!(e.code().is_some(), "{e}");
    // The connection is still good.
    let one: i64 = c.query_scalar("YIELD 1", &()).unwrap();
    assert_eq!(one, 1);
    // A parameter that cannot be written is refused before anything is sent.
    let e = c.execute("YIELD $x", &(("x", u64::MAX),)).unwrap_err();
    assert!(matches!(e, Error::Conversion(_)), "{e}");
    c.ping().unwrap();
    // The last result stays at hand.
    c.execute("YIELD 7 AS x", &()).unwrap();
    assert_eq!(c.last_result().row(0).unwrap().get::<i64, _>("x").unwrap(), 7);
}

#[test]
fn many_rows() {
    let Some(mut c) = conn() else { return };
    let rs = c.execute("UNWIND range(1, 20000) AS i RETURN i, 'a fairly long string value' AS s", &()).unwrap();
    assert_eq!(rs.len(), 20000);
    let mut sum = 0i64;
    for r in rs.rows() {
        sum += r.get::<i64, _>(0).unwrap();
        assert_eq!(r.get::<&str, _>(1).unwrap().len(), 26);
    }
    assert_eq!(sum, 20000 * 20001 / 2);
    assert!(rs.latency() > StdDuration::ZERO);
    // A smaller limit refuses the same reply and closes the connection.
    let mut cfg: Config = url().unwrap().parse().unwrap();
    cfg.max_message(64 << 10);
    let mut small = Conn::connect_config(&cfg).unwrap();
    let e = small.execute("UNWIND range(1, 20000) AS i RETURN i", &()).unwrap_err();
    assert!(matches!(e, Error::Protocol(_)), "{e}");
    assert!(small.is_closed());
    assert!(matches!(small.ping(), Err(Error::Closed)));
}

#[test]
fn spaces() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.space("");
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.space(), "");
    let e = c.execute("MATCH (v) RETURN v LIMIT 1", &()).unwrap_err();
    assert_eq!(e.code(), Some(code::SEMANTIC_ERROR), "{e}");
    c.execute("USE dbio_test", &()).unwrap();
    assert_eq!(c.space(), "dbio_test");
    assert_eq!(c.last_result().space(), "dbio_test");
    // A space that does not exist fails at connect.
    cfg.space("no_such_space_dbio");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(e.code().is_some(), "{e}");
}

#[test]
fn hosts_are_tried_in_turn() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    let good = cfg.clone();
    // A port nothing listens on, then the server.
    cfg.host("127.0.0.1", 1);
    let (host, port) = good_host(&u);
    cfg.add_host(&host, port);
    for _ in 0..3 {
        let mut c = Conn::connect_config(&cfg).unwrap();
        c.ping().unwrap();
    }
    drop(good);
}

fn good_host(u: &str) -> (String, u16) {
    let rest = u.split_once('@').map_or(u, |(_, r)| r);
    let hp = rest.split(['/', '?']).next().unwrap();
    let (h, p) = hp.rsplit_once(':').unwrap();
    (h.into(), p.parse().unwrap())
}

#[test]
fn a_lost_session_closes_the_connection() {
    let Some(mut c) = conn() else { return };
    let mut admin = conn().unwrap();
    admin.execute(&format!("KILL SESSION {}", c.session_id()), &()).unwrap();
    let e = c.execute("YIELD 1", &()).unwrap_err();
    assert!(e.is_fatal(), "{e}");
    assert!(c.is_closed());
    assert!(matches!(c.execute("YIELD 1", &()), Err(Error::Closed)));
}

#[test]
fn a_dropped_connection_signs_out() {
    let Some(mut admin) = conn() else { return };
    let c = conn().unwrap();
    let id = c.session_id();
    // SHOW SESSIONS fails now and then when a session of another test goes
    // away while it lists them: such a listing says nothing, and is tried
    // again.
    let listed = |admin: &mut Conn| -> Option<bool> {
        let rs = admin.execute("SHOW SESSIONS", &()).ok()?;
        Some(rs.rows().any(|r| r.get::<i64, _>("SessionId").ok() == Some(id)))
    };
    let until = |admin: &mut Conn, want: bool, what: &str| {
        let start = Instant::now();
        while listed(admin) != Some(want) {
            assert!(start.elapsed() < StdDuration::from_secs(10), "{what}");
            std::thread::sleep(StdDuration::from_millis(100));
        }
    };
    until(&mut admin, true, "the session is not listed");
    drop(c);
    until(&mut admin, false, "the session is still there");
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_nebula::pool(&u, PoolConfig { max_size: 3, ..PoolConfig::default() }).unwrap();
    std::thread::scope(|s| {
        for t in 0..6 {
            let pool = &pool;
            s.spawn(move || {
                for i in 0..20 {
                    let mut c = pool.get().unwrap();
                    let n: i64 = c.query_scalar("YIELD $n + 1", &(("n", t * 100 + i),)).unwrap();
                    assert_eq!(n, t * 100 + i + 1);
                }
            });
        }
    });
    assert!(pool.stat().open <= 3);
}

#[test]
fn params_of_every_shape() {
    let Some(mut c) = conn() else { return };
    let mut m = std::collections::HashMap::new();
    m.insert("a", 1_i64);
    m.insert("b", 2);
    let s: i64 = c.query_scalar("YIELD $a + $b", &m).unwrap();
    assert_eq!(s, 3);
    let dynamic: [(&str, &dyn ToValue); 2] = [("x", &"q"), ("y", &2.5)];
    let (x, y): (String, f64) = c.query_one("YIELD $x, $y", &dynamic).unwrap();
    assert_eq!((x.as_str(), y), ("q", 2.5));
    let p = Props(&[("x", &1_i32)]);
    let x: i64 = c.query_scalar("YIELD $x", &p).unwrap();
    assert_eq!(x, 1);
    let nested: i64 = c.query_scalar("YIELD $m.k[1]", &(("m", Props(&[("k", &vec![5_i64, 6])])),)).unwrap();
    assert_eq!(nested, 6);
}
