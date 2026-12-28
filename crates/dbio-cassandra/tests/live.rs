//! Tests against a running node. They are skipped unless CASSANDRA_URL is
//! set, e.g. `cassandra://dbio:dbio@127.0.0.1:9042/dbio_test`, a keyspace
//! with replication factor 1.

use dbio_cassandra::{
    BatchKind, Config, Conn, CqlDuration, Date, Decimal, Error, IsNull, List, Map, PoolConfig, ToCql, Type, Udt, Unset,
    Uuid, code, write_udt,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{IpAddr, Ipv6Addr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn url() -> Option<String> {
    std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Option<Conn> {
    match url() {
        Some(u) => Some(Conn::connect(&u).unwrap()),
        None => {
            eprintln!("CASSANDRA_URL not set; skipping");
            None
        }
    }
}

/// A table name of its own for each test.
fn table() -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn connects_and_pings() {
    let Some(mut c) = conn() else { return };
    c.ping().unwrap();
    assert_eq!(c.keyspace(), "dbio_test");
    let v: String = c.query_scalar("SELECT release_version FROM system.local", &()).unwrap();
    assert!(v.starts_with(char::is_numeric), "{v}");
    let mut rows = c.query("SELECT key, native_protocol_version FROM system.local", &()).unwrap();
    let cols = rows.columns();
    assert_eq!(cols.len(), 2);
    assert_eq!(cols.get(0).unwrap().name(), "key");
    assert_eq!(cols.get(0).unwrap().table(), "local");
    let row = rows.next().unwrap().unwrap();
    let k: &str = row.get("key").unwrap();
    assert_eq!(k, "local");
    let p: &str = row.get(1).unwrap();
    assert!(p.starts_with('5') || p.starts_with('4'), "{p}");
    c.close().unwrap();
}

#[test]
fn crud() {
    let Some(mut c) = conn() else { return };
    let t = table();
    c.execute(
        &format!("CREATE TABLE {t} (id int PRIMARY KEY, name text, amount double, tags list<text>, at timestamp)"),
        &(),
    )
    .unwrap();
    let now = UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
    let ins = format!("INSERT INTO {t} (id, name, amount, tags, at) VALUES (?, ?, ?, ?, ?)");
    for i in 0..10 {
        assert!(c.execute(&ins, &(i, format!("n{i}"), i as f64 * 1.5, ["a", "b"], now)).unwrap());
    }
    let (name, amount, tags, at): (String, f64, Vec<String>, SystemTime) =
        c.query_one(&format!("SELECT name, amount, tags, at FROM {t} WHERE id = ?"), &(3,)).unwrap();
    assert_eq!((name.as_str(), amount, tags.len(), at), ("n3", 4.5, 2, now));
    c.execute(&format!("UPDATE {t} SET name = ? WHERE id = ?"), &("renamed", 3)).unwrap();
    let name: String = c.query_scalar(&format!("SELECT name FROM {t} WHERE id = ?"), &(3,)).unwrap();
    assert_eq!(name, "renamed");
    c.execute(&format!("DELETE FROM {t} WHERE id = ?"), &(3,)).unwrap();
    let none: Option<(String,)> = c.query_opt(&format!("SELECT name FROM {t} WHERE id = ?"), &(3,)).unwrap();
    assert!(none.is_none());
    assert!(matches!(
        c.query_one::<(String,), _>(&format!("SELECT name FROM {t} WHERE id = ?"), &(3,)),
        Err(Error::NoRows)
    ));
    assert!(matches!(c.query_one::<(String,), _>(&format!("SELECT name FROM {t}"), &()), Err(Error::TooManyRows)));
    let all: Vec<(i32, Option<String>)> = c.query_all(&format!("SELECT id, name FROM {t}"), &()).unwrap();
    assert_eq!(all.len(), 9);
    let mut sum = 0;
    let n = c
        .for_each(&format!("SELECT id FROM {t}"), &(), |r| {
            sum += r.get::<i32, _>(0)?;
            Ok(())
        })
        .unwrap();
    assert_eq!((n, sum), (9, 45 - 3));
    // A null column, and the dyn slice form of parameters.
    c.execute(&format!("INSERT INTO {t} (id) VALUES (?)"), &[&100i32 as &dyn ToCql][..]).unwrap();
    let (name, tags): (Option<String>, Option<Vec<String>>) =
        c.query_one(&format!("SELECT name, tags FROM {t} WHERE id = 100"), &()).unwrap();
    assert_eq!((name, tags), (None, None));
    assert_eq!(c.prepare(&format!("SELECT * FROM {t} WHERE id = ?")).unwrap(), 1);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[derive(Debug, PartialEq)]
struct Address {
    street: String,
    zip: i32,
}

impl ToCql for Address {
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> dbio_cassandra::Result<IsNull> {
        write_udt(ty, out, &[("street", &self.street), ("zip", &self.zip)])
    }
}

#[test]
fn types() {
    let Some(mut c) = conn() else { return };
    let t = table();
    c.execute("CREATE TYPE IF NOT EXISTS address (street text, zip int)", &()).unwrap();
    c.execute(
        &format!(
            "CREATE TABLE {t} (id int PRIMARY KEY, a ascii, bi bigint, bl blob, bo boolean, de decimal, do double, \
             fl float, ip inet, i int, si smallint, ti tinyint, ts timestamp, d date, tm time, u uuid, tu timeuuid, \
             tx text, vi varint, du duration, l list<int>, s set<text>, m map<text, int>, tup tuple<int, text>, \
             ad frozen<address>, v vector<float, 3>, ls list<frozen<list<int>>>)"
        ),
        &(),
    )
    .unwrap();
    let u = Uuid::new_v4();
    let tu = Uuid::time_based(SystemTime::now());
    let date = Date::from_ymd(2024, 2, 29).unwrap();
    let dec: Decimal = "-1234.5678".parse().unwrap();
    let dur = CqlDuration { months: 1, days: 2, nanos: 3_000_000_004 };
    let ip6: Ipv6Addr = "2001:db8::1".parse().unwrap();
    let mut m = BTreeMap::new();
    m.insert("x", 1);
    m.insert("y", 2);
    let addr = Address { street: "Main".into(), zip: 12345 };
    c.execute(
        &format!(
            "INSERT INTO {t} (id, a, bi, bl, bo, de, do, fl, ip, i, si, ti, ts, d, tm, u, tu, tx, vi, du, l, s, m, \
             tup, ad, v, ls) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        &[
            &"ascii" as &dyn ToCql,
            &i64::MIN,
            &&b"\x00\x01\xff"[..],
            &true,
            &dec,
            &1.25f64,
            &2.5f32,
            &IpAddr::V6(ip6),
            &-7i32,
            &300i16,
            &-5i8,
            &(UNIX_EPOCH - Duration::from_millis(1500)),
            &date,
            &Duration::from_nanos(3_600_000_000_001),
            &u,
            &tu,
            &"héllo",
            &(i128::MAX),
            &dur,
            &vec![3, 1, 2],
            &BTreeSet::from(["b", "a"]),
            &m,
            &(9i32, "nine"),
            &addr,
            &[1.0f32, -2.0, 0.5],
            &vec![vec![1, 2], vec![]],
        ][..],
    )
    .unwrap();
    let mut rows = c.query(&format!("SELECT * FROM {t} WHERE id = 1"), &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<&str, _>("a").unwrap(), "ascii");
    assert_eq!(r.get::<i64, _>("bi").unwrap(), i64::MIN);
    assert_eq!(r.get::<&[u8], _>("bl").unwrap(), b"\x00\x01\xff");
    assert!(r.get::<bool, _>("bo").unwrap());
    assert_eq!(r.get::<Decimal, _>("de").unwrap(), dec);
    assert_eq!(r.get::<f64, _>("do").unwrap(), 1.25);
    assert_eq!(r.get::<f32, _>("fl").unwrap(), 2.5);
    assert_eq!(r.get::<f64, _>("fl").unwrap(), 2.5);
    assert_eq!(r.get::<IpAddr, _>("ip").unwrap(), IpAddr::V6(ip6));
    assert_eq!(r.get::<i32, _>("i").unwrap(), -7);
    assert_eq!(r.get::<i64, _>("i").unwrap(), -7);
    assert!(r.get::<u32, _>("i").is_err());
    assert_eq!(r.get::<i16, _>("si").unwrap(), 300);
    assert!(r.get::<i8, _>("si").is_err());
    assert_eq!(r.get::<i8, _>("ti").unwrap(), -5);
    assert_eq!(r.get::<SystemTime, _>("ts").unwrap(), UNIX_EPOCH - Duration::from_millis(1500));
    assert_eq!(r.get::<i64, _>("ts").unwrap(), -1500);
    assert_eq!(r.get::<Date, _>("d").unwrap().to_string(), "2024-02-29");
    assert_eq!(r.get::<Duration, _>("tm").unwrap(), Duration::from_nanos(3_600_000_000_001));
    assert_eq!(r.get::<Uuid, _>("u").unwrap(), u);
    assert_eq!(r.get::<Uuid, _>("tu").unwrap(), tu);
    assert_eq!(r.get::<String, _>("tx").unwrap(), "héllo");
    assert_eq!(r.get::<i128, _>("vi").unwrap(), i128::MAX);
    assert!(r.get::<i64, _>("vi").is_err());
    assert_eq!(r.get::<CqlDuration, _>("du").unwrap(), dur);
    assert_eq!(r.get::<Vec<i32>, _>("l").unwrap(), [3, 1, 2]);
    let mut it: List<i32> = r.get("l").unwrap();
    assert_eq!(it.len(), 3);
    assert_eq!(it.next().unwrap().unwrap(), 3);
    assert_eq!(r.get::<BTreeSet<String>, _>("s").unwrap(), BTreeSet::from(["a".into(), "b".into()]));
    assert_eq!(r.get::<HashMap<String, i32>, _>("m").unwrap().get("y"), Some(&2));
    let mm: Map<&str, i32> = r.get("m").unwrap();
    assert_eq!(mm.map(|e| e.unwrap()).collect::<Vec<_>>(), [("x", 1), ("y", 2)]);
    assert_eq!(r.get::<(i32, &str), _>("tup").unwrap(), (9, "nine"));
    let ad: Udt = r.get("ad").unwrap();
    assert_eq!((ad.get::<&str>("street").unwrap(), ad.get::<i32>("zip").unwrap()), ("Main", 12345));
    assert_eq!(r.get::<Vec<f32>, _>("v").unwrap(), [1.0, -2.0, 0.5]);
    assert_eq!(r.get::<Vec<Vec<i32>>, _>("ls").unwrap(), [vec![1, 2], vec![]]);
    assert_eq!(r.columns().get(25).unwrap().ty().to_string(), "vector<float, 3>");
    // Conversions that do not fit are errors, not panics, and the
    // connection goes on.
    assert!(matches!(r.get::<bool, _>("i"), Err(Error::Conversion(_))));
    assert!(matches!(r.get::<i32, _>("nope"), Err(Error::ColumnNotFound)));

    // Unset leaves a column alone; null deletes it.
    c.execute(&format!("UPDATE {t} SET tx = ?, a = ? WHERE id = 1"), &(Unset, None::<&str>)).unwrap();
    let (tx, a): (Option<String>, Option<String>) =
        c.query_one(&format!("SELECT tx, a FROM {t} WHERE id = 1"), &()).unwrap();
    assert_eq!((tx.as_deref(), a), (Some("héllo"), None));
    // A value of the wrong type is refused before anything is sent.
    let e = c.execute(&format!("INSERT INTO {t} (id, i) VALUES (?, ?)"), &(2, "x")).unwrap_err();
    assert!(matches!(e, Error::Conversion(_)), "{e}");
    let e = c.execute(&format!("INSERT INTO {t} (id, ti) VALUES (?, ?)"), &(2, 1000)).unwrap_err();
    assert!(matches!(e, Error::Conversion(_)), "{e}");
    let e = c.execute(&format!("INSERT INTO {t} (id, i) VALUES (?, ?)"), &(2,)).unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    c.ping().unwrap();
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn paging() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    config.page_size(1000);
    let mut c = Conn::connect_config(&config).unwrap();
    let t = table();
    c.execute(&format!("CREATE TABLE {t} (p int, c int, v text, PRIMARY KEY (p, c))"), &()).unwrap();
    let mut b = c.batch(BatchKind::Unlogged);
    for i in 0..2500 {
        b.add(&format!("INSERT INTO {t} (p, c, v) VALUES (?, ?, ?)"), &(1, i, "value"));
    }
    assert_eq!(b.len(), 2500);
    b.send().unwrap();
    for (cql, params) in
        [(format!("SELECT c, v FROM {t} WHERE p = 1"), false), (format!("SELECT c, v FROM {t} WHERE p = ?"), true)]
    {
        let mut rows = if params { c.query(&cql, &(1,)).unwrap() } else { c.query(&cql, &()).unwrap() };
        assert!(rows.paging_state().is_some());
        let mut n = 0;
        while let Some(r) = rows.next().unwrap() {
            assert_eq!(r.get::<i32, _>(0).unwrap(), n);
            assert_eq!(r.get::<&str, _>("v").unwrap(), "value");
            n += 1;
        }
        assert_eq!(n, 2500);
        assert!(rows.paging_state().is_none());
    }
    let all: Vec<(i32,)> = c.query_all(&format!("SELECT c FROM {t} WHERE p = ?"), &(1,)).unwrap();
    assert_eq!(all.len(), 2500);
    // Rows dropped part-way leave the connection ready.
    let mut rows = c.query(&format!("SELECT c FROM {t} WHERE p = 1"), &()).unwrap();
    rows.next().unwrap();
    let n: i64 = c.query_scalar(&format!("SELECT count(*) FROM {t} WHERE p = ?"), &(1,)).unwrap();
    assert_eq!(n, 2500);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn lightweight_transactions_and_batches() {
    let Some(mut c) = conn() else { return };
    let t = table();
    c.execute(&format!("CREATE TABLE {t} (id int PRIMARY KEY, v text)"), &()).unwrap();
    let ins = format!("INSERT INTO {t} (id, v) VALUES (?, ?) IF NOT EXISTS");
    assert!(c.execute(&ins, &(1, "a")).unwrap());
    assert!(!c.execute(&ins, &(1, "b")).unwrap());
    let up = format!("UPDATE {t} SET v = ? WHERE id = ? IF v = ?");
    assert!(c.execute(&up, &("c", 1, "a")).unwrap());
    assert!(!c.execute(&up, &("d", 1, "a")).unwrap());

    let mut b = c.batch(BatchKind::Logged);
    b.add(&format!("INSERT INTO {t} (id, v) VALUES (?, ?)"), &(2, "x"))
        .add(&format!("INSERT INTO {t} (id, v) VALUES (3, 'y')"), &())
        .add(&format!("DELETE FROM {t} WHERE id = ?"), &(1,));
    assert!(b.send().unwrap());
    let all: Vec<(i32, String)> = c.query_all(&format!("SELECT id, v FROM {t}"), &()).unwrap();
    assert_eq!(all.len(), 2);
    // A conditional batch on one partition.
    let mut b = c.batch(BatchKind::Logged);
    b.add(&format!("UPDATE {t} SET v = ? WHERE id = ? IF v = ?"), &("z", 2, "nope"));
    assert!(!b.send().unwrap());
    // A batch's error comes back from send, and the connection goes on.
    let mut b = c.batch(BatchKind::Logged);
    b.add(&format!("INSERT INTO {t} (id, v) VALUES (?, ?)"), &(4,));
    assert!(matches!(b.send(), Err(Error::Usage(_))));
    let b = c.batch(BatchKind::Unlogged);
    assert!(b.is_empty());
    assert!(matches!(b.send(), Err(Error::Usage(_))));

    let ct = table();
    c.execute(&format!("CREATE TABLE {ct} (id int PRIMARY KEY, n counter)"), &()).unwrap();
    let mut b = c.batch(BatchKind::Counter);
    for _ in 0..3 {
        b.add(&format!("UPDATE {ct} SET n = n + ? WHERE id = ?"), &(5i64, 1));
    }
    b.send().unwrap();
    let n: i64 = c.query_scalar(&format!("SELECT n FROM {ct} WHERE id = 1"), &()).unwrap();
    assert_eq!(n, 15);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    c.execute(&format!("DROP TABLE {ct}"), &()).unwrap();
}

#[test]
fn server_errors_leave_the_connection_ready() {
    let Some(mut c) = conn() else { return };
    let e = c.execute("SELEC 1", &()).unwrap_err();
    assert_eq!(e.code(), Some(code::SYNTAX), "{e}");
    assert!(!e.is_fatal());
    let e = c.query("SELECT * FROM no_such_table WHERE id = ?", &(1,)).map(|_| ()).unwrap_err();
    assert_eq!(e.code(), Some(code::INVALID), "{e}");
    let t = table();
    c.execute(&format!("CREATE TABLE {t} (id int PRIMARY KEY)"), &()).unwrap();
    let e = c.execute(&format!("CREATE TABLE {t} (id int PRIMARY KEY)"), &()).unwrap_err();
    let db = e.as_db().unwrap();
    assert_eq!((db.code, db.table.as_str()), (code::ALREADY_EXISTS, t.as_str()));
    c.ping().unwrap();
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn statements_follow_schema_changes() {
    let Some(mut c) = conn() else { return };
    let Some(mut other) = conn() else { return };
    let t = table();
    c.execute(&format!("CREATE TABLE {t} (id int PRIMARY KEY, a text)"), &()).unwrap();
    c.execute(&format!("INSERT INTO {t} (id, a) VALUES (?, ?)"), &(1, "x")).unwrap();
    let sel = format!("SELECT * FROM {t} WHERE id = ?");
    assert_eq!(c.query_one::<(i32, String), _>(&sel, &(1,)).unwrap(), (1, "x".into()));
    // Another connection changes the table: this one's cached statement
    // and its column metadata are out of date.
    other.execute(&format!("ALTER TABLE {t} ADD b int"), &()).unwrap();
    other.execute(&format!("UPDATE {t} SET b = 7 WHERE id = 1"), &()).unwrap();
    let (id, a, b): (i32, String, Option<i32>) = c.query_one(&sel, &(1,)).unwrap();
    assert_eq!((id, a.as_str(), b), (1, "x", Some(7)));
    other.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    other.execute(&format!("CREATE TABLE {t} (id int PRIMARY KEY, z boolean)"), &()).unwrap();
    other.execute(&format!("INSERT INTO {t} (id, z) VALUES (1, true)"), &()).unwrap();
    let (id, z): (i32, bool) = c.query_one(&sel, &(1,)).unwrap();
    assert_eq!((id, z), (1, true));
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

/// A change that leaves as many columns as there were, on each protocol
/// version: v4 has no way to say that they are others.
#[test]
fn as_many_columns_but_others() {
    let Some(u) = url() else { return };
    for version in [4, 0] {
        let mut config: Config = u.parse().unwrap();
        config.protocol_version(version);
        let mut c = Conn::connect_config(&config).unwrap();
        let mut other = Conn::connect_config(&config).unwrap();
        let t = table();
        c.execute(&format!("CREATE TABLE {t} (id int PRIMARY KEY, a int, v bigint)"), &()).unwrap();
        c.execute(&format!("INSERT INTO {t} (id, a, v) VALUES (1, 7, 3)"), &()).unwrap();
        let sel = format!("SELECT * FROM {t} WHERE id = ?");
        let names = |c: &mut Conn| {
            let mut rows = c.query(&sel, &(1,)).unwrap();
            let row = rows.next().unwrap().unwrap();
            assert_eq!(row.get::<i64, _>("v").unwrap(), 3);
            row.columns().iter().map(|c| c.name().to_owned()).collect::<Vec<_>>()
        };
        assert_eq!(names(&mut c), ["id", "a", "v"]);
        other.execute(&format!("ALTER TABLE {t} ADD z text"), &()).unwrap();
        other.execute(&format!("ALTER TABLE {t} DROP a"), &()).unwrap();
        // The other connection prepares it again, so this one's id is good.
        assert_eq!(names(&mut other), ["id", "v", "z"]);
        assert_eq!(names(&mut c), ["id", "v", "z"]);
        assert_eq!(names(&mut c), ["id", "v", "z"]);
        c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    }
}

#[test]
fn keyspaces() {
    let Some(mut c) = conn() else { return };
    c.use_keyspace("system").unwrap();
    assert_eq!(c.keyspace(), "system");
    let n: i64 = c.query_scalar("SELECT count(*) FROM local", &()).unwrap();
    assert_eq!(n, 1);
    c.execute("USE dbio_test", &()).unwrap();
    assert_eq!(c.keyspace(), "dbio_test");
    assert!(c.use_keyspace("no_such_keyspace").is_err());
    c.ping().unwrap();
}

#[test]
fn compression() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    config.compression(true).page_size(300);
    let mut c = Conn::connect_config(&config).unwrap();
    let t = table();
    c.execute(&format!("CREATE TABLE {t} (p int, c int, v text, PRIMARY KEY (p, c))"), &()).unwrap();
    let long = "compressible ".repeat(200);
    let mut b = c.batch(BatchKind::Unlogged);
    for i in 0..1000 {
        b.add(&format!("INSERT INTO {t} (p, c, v) VALUES (?, ?, ?)"), &(1, i, &long));
    }
    b.send().unwrap();
    let mut n = 0;
    c.for_each(&format!("SELECT v FROM {t} WHERE p = ?"), &(1,), |r| {
        assert_eq!(r.get::<&str, _>(0)?, long);
        n += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(n, 1000);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn logins() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    config.password("wrong");
    let e = Conn::connect_config(&config).unwrap_err();
    assert_eq!(e.code(), Some(code::CREDENTIALS), "{e}");
    config.user("").password("");
    assert!(matches!(Conn::connect_config(&config), Err(Error::Auth(_))));
    // A node that cannot be reached, then the real one.
    let with_dead = u.replacen('@', "@127.0.0.1:1,", 1);
    let mut c = Conn::connect(&with_dead).unwrap();
    c.ping().unwrap();
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_cassandra::pool(&u, PoolConfig::default()).unwrap();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for _ in 0..20 {
                    let mut c = pool.get().unwrap();
                    let v: String = c.query_scalar("SELECT release_version FROM system.local", &()).unwrap();
                    assert!(!v.is_empty());
                }
            });
        }
    });
}
