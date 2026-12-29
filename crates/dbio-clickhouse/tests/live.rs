//! Tests against a running server. They are skipped unless CLICKHOUSE_URL is
//! set, e.g. `clickhouse://dbio:dbio@127.0.0.1:9000/dbio_test`.

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use dbio_clickhouse::{Array, Config, Conn, Date, Decimal, Error, PoolConfig, Timestamp, ToSql, Uuid};

fn url() -> Option<String> {
    std::env::var("CLICKHOUSE_URL").ok().filter(|u| !u.is_empty())
}

/// Both a plain and an LZ4-compressed connection.
fn conns() -> Vec<Conn> {
    match url() {
        Some(u) => {
            let mut cfg: Config = u.parse().unwrap();
            let plain = Conn::connect_config(&cfg).unwrap();
            cfg.compress(true);
            vec![plain, Conn::connect_config(&cfg).unwrap()]
        }
        None => {
            eprintln!("CLICKHOUSE_URL not set; skipping");
            Vec::new()
        }
    }
}

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(&format!("DROP TABLE IF EXISTS {name}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {name} ({ddl}) ENGINE = Memory"), &()).unwrap();
    name
}

fn drop_table(c: &mut Conn, name: &str) {
    c.execute(&format!("DROP TABLE IF EXISTS {name}"), &()).unwrap();
}

#[test]
fn scalars_and_params() {
    for mut c in conns() {
        assert!(c.server_version().0 >= 21);
        assert!(!c.server_timezone().is_empty());
        let v: u8 = c.query_scalar("SELECT 1", &()).unwrap();
        assert_eq!(v, 1);
        let v: i64 = c.query_scalar("SELECT ? + ?", &(-5i64, 3i32)).unwrap();
        assert_eq!(v, -2);
        let v: u64 = c.query_scalar("SELECT ?", &(u64::MAX,)).unwrap();
        assert_eq!(v, u64::MAX);
        let v: i64 = c.query_scalar("SELECT ?", &(i64::MIN,)).unwrap();
        assert_eq!(v, i64::MIN);
        let v: f64 = c.query_scalar("SELECT ?", &(1.5e300f64,)).unwrap();
        assert_eq!(v, 1.5e300);
        let v: f64 = c.query_scalar("SELECT ?", &(-0.1f64,)).unwrap();
        assert_eq!(v, -0.1);
        let v: bool = c.query_scalar("SELECT ?", &(true,)).unwrap();
        assert!(v);
        for s in ["", "it's", "back\\slash", "tab\tnew\nline\r", "nul\0byte", "ünïcødé ✓", "{p0:String}", "?"] {
            let v: String = c.query_scalar("SELECT ?", &(s,)).unwrap();
            assert_eq!(v, s);
        }
        let v: Vec<u8> = c.query_scalar("SELECT ?", &(&b"\x00\xff\x80bytes"[..],)).unwrap();
        assert_eq!(v, b"\x00\xff\x80bytes");
        let v: Option<i32> = c.query_scalar("SELECT ?", &(None::<i32>,)).unwrap();
        assert_eq!(v, None);
        let v: Option<i32> = c.query_scalar("SELECT ?", &(Some(7i32),)).unwrap();
        assert_eq!(v, Some(7));
        // A question mark in a string or a comment is not a placeholder.
        let (a, b): (String, i32) = c.query_one("SELECT '?', /* ? */ ? -- ?\n", &(4,)).unwrap();
        assert_eq!((a.as_str(), b), ("?", 4));
        let v: Vec<i64> = c.query_scalar("SELECT ?", &(vec![1i64, -2, 3],)).unwrap();
        assert_eq!(v, [1, -2, 3]);
        let v: Vec<String> = c.query_scalar("SELECT ?", &(["a'b", "c"],)).unwrap();
        assert_eq!(v, ["a'b", "c"]);
        let v: u64 =
            c.query_scalar("SELECT count() FROM numbers(?) WHERE number IN ?", &(100, vec![1u64, 5, 500])).unwrap();
        assert_eq!(v, 2);
        // Dynamic parameters.
        let ps: [&(dyn ToSql + Sync); 2] = [&1i32, &"x"];
        let (a, b): (i32, String) = c.query_one("SELECT ?, ?", &ps[..]).unwrap();
        assert_eq!((a, b.as_str()), (1, "x"));
        // With no parameters the SQL goes as it is, a `?` and all.
        assert!(c.query_scalar::<i32, _>("SELECT ?", &()).is_err());
        assert!(matches!(c.query_scalar::<i32, _>("SELECT 1", &(1,)), Err(Error::Usage(_))));
        assert!(!c.is_closed());
        let v: i32 = c.query_scalar("SELECT 2", &()).unwrap();
        assert_eq!(v, 2);
    }
}

#[test]
fn integer_types() {
    for mut c in conns() {
        let r: (i8, i16, i32, i64, u8, u16, u32, u64) = c
            .query_one(
                "SELECT toInt8(-128), toInt16(-32768), toInt32(-2147483648), toInt64(-9223372036854775808), \
                 toUInt8(255), toUInt16(65535), toUInt32(4294967295), toUInt64(18446744073709551615)",
                &(),
            )
            .unwrap();
        assert_eq!(r, (i8::MIN, i16::MIN, i32::MIN, i64::MIN, u8::MAX, u16::MAX, u32::MAX, u64::MAX));
        let (a, b, d, e): (i128, u128, i128, i64) = c
            .query_one(
                "SELECT toInt128('-170141183460469231731687303715884105728'), \
                 toUInt128('340282366920938463463374607431768211455'), toInt256(-5), toUInt256(9)",
                &(),
            )
            .unwrap();
        assert_eq!((a, b, d, e), (i128::MIN, u128::MAX, -5, 9));
        // Widening is allowed, narrowing that loses the value is refused.
        let v: i64 = c.query_scalar("SELECT toUInt8(200)", &()).unwrap();
        assert_eq!(v, 200);
        let e = c.query_scalar::<i8, _>("SELECT toInt32(300)", &()).unwrap_err();
        assert!(matches!(e, Error::Conversion(_)), "{e:?}");
        let e = c.query_scalar::<u64, _>("SELECT toInt256('-1')", &()).unwrap_err();
        assert!(matches!(e, Error::Conversion(_)), "{e:?}");
        let e = c.query_scalar::<i64, _>("SELECT toUInt256('100000000000000000000000000000')", &()).unwrap_err();
        assert!(matches!(e, Error::Conversion(_)), "{e:?}");
        // A conversion error leaves the connection usable.
        let v: i32 = c.query_scalar("SELECT 3", &()).unwrap();
        assert_eq!(v, 3);
    }
}

#[test]
fn value_types() {
    for mut c in conns() {
        let (f32v, f64v, b, s, fs): (f32, f64, bool, String, String) =
            c.query_one("SELECT toFloat32(1.25), toFloat64(-2.5), true, 'text', toFixedString('ab', 5)", &()).unwrap();
        assert_eq!((f32v, f64v, b, s.as_str(), fs.as_str()), (1.25, -2.5, true, "text", "ab"));
        let raw: Vec<u8> = c.query_scalar("SELECT toFixedString('ab', 4)", &()).unwrap();
        assert_eq!(raw, b"ab\0\0");

        let u = "6ba7b810-9dad-11d1-80b4-00c04fd430c8".parse::<Uuid>().unwrap();
        let (v, text): (Uuid, String) = c.query_one("SELECT toUUID(?), toString(toUUID(?))", &(&u, &u)).unwrap();
        assert_eq!(v, u);
        assert_eq!(text, "6ba7b810-9dad-11d1-80b4-00c04fd430c8");
        assert_eq!(v.to_string(), text);

        let (v4, v6, any4, any6): (Ipv4Addr, Ipv6Addr, IpAddr, IpAddr) = c
            .query_one(
                "SELECT toIPv4('10.1.2.3'), toIPv6('2001:db8::1'), toIPv4(?), toIPv6(?)",
                &(Ipv4Addr::new(192, 168, 0, 1), "::ffff:1.2.3.4".parse::<Ipv6Addr>().unwrap()),
            )
            .unwrap();
        assert_eq!(v4, Ipv4Addr::new(10, 1, 2, 3));
        assert_eq!(v6, "2001:db8::1".parse::<Ipv6Addr>().unwrap());
        assert_eq!(any4, IpAddr::V4(Ipv4Addr::new(192, 168, 0, 1)));
        assert_eq!(any6, IpAddr::V6("::ffff:1.2.3.4".parse().unwrap()));

        let (d, d32, dt, dt64, dt64tz): (Date, Date, Timestamp, Timestamp, Timestamp) = c
            .query_one(
                "SELECT toDate('2024-02-29'), toDate32('1900-01-01'), toDateTime('2024-02-29 12:34:56', 'UTC'), \
                 toDateTime64('2024-02-29 12:34:56.123456', 6, 'UTC'), \
                 toDateTime64('1960-01-01 00:00:00.5', 3, 'Asia/Tokyo')",
                &(),
            )
            .unwrap();
        assert_eq!(d.ymd(), (2024, 2, 29));
        assert_eq!(d32.ymd(), (1900, 1, 1));
        assert_eq!(dt.utc(), (2024, 2, 29, 12, 34, 56));
        assert_eq!(dt64, Timestamp::from_utc(2024, 2, 29, 12, 34, 56, 123_456_000));
        assert_eq!(dt64tz, Timestamp::from_utc(1959, 12, 31, 15, 0, 0, 500_000_000));
        // Times round-trip as parameters, before 1970 too.
        for t in [
            Timestamp::from_utc(2024, 2, 29, 12, 34, 56, 123_456_789),
            Timestamp::from_utc(1900, 1, 1, 0, 0, 0, 1),
            Timestamp::from_unix_nanos(0),
        ] {
            let v: Timestamp = c.query_scalar("SELECT ?", &(t,)).unwrap();
            assert_eq!(v, t);
        }
        for dd in [Date::from_ymd(2024, 2, 29), Date::from_ymd(1900, 1, 1), Date::from_ymd(2299, 12, 31)] {
            let v: Date = c.query_scalar("SELECT ?", &(dd,)).unwrap();
            assert_eq!(v, dd);
        }
        let now = std::time::SystemTime::UNIX_EPOCH + Duration::from_nanos(1_700_000_000_123_456_789);
        let v: std::time::SystemTime = c.query_scalar("SELECT ?", &(now,)).unwrap();
        assert_eq!(v, now);

        let (d1, d2, d3, d4): (Decimal, Decimal, Decimal, Decimal) = c
            .query_one(
                "SELECT toDecimal32('-1.25', 2), toDecimal64('123456789.123456789', 9), \
                 toDecimal128('-1.5', 20), toDecimal256('7', 3)",
                &(),
            )
            .unwrap();
        assert_eq!(d1.to_string(), "-1.25");
        assert_eq!(d2.to_string(), "123456789.123456789");
        assert_eq!(d3, Decimal::new(-15, 1).rescale(20).unwrap());
        assert_eq!(d4.to_string(), "7.000");
        let v: Decimal = c.query_scalar("SELECT ?", &(Decimal::new(-12345, 3),)).unwrap();
        assert_eq!(v.to_string(), "-12.345");
        let v: f64 = c.query_scalar("SELECT toDecimal64('2.5', 4)", &()).unwrap();
        assert_eq!(v, 2.5);

        let (e8, e16, n8): (String, String, i8) = c
            .query_one(
                "SELECT CAST('b' AS Enum8('a' = 1, 'b' = -2)), CAST('z' AS Enum16('y' = 1000, 'z' = 2000)), \
                 CAST('b' AS Enum8('a' = 1, 'b' = -2))",
                &(),
            )
            .unwrap();
        assert_eq!((e8.as_str(), e16.as_str(), n8), ("b", "z", -2));

        let (lc, lcn, lcnull): (String, Option<String>, Option<String>) = c
            .query_one(
                "SELECT toLowCardinality('x'), toLowCardinality(toNullable('y')), \
                 CAST(NULL AS LowCardinality(Nullable(String)))",
                &(),
            )
            .unwrap();
        assert_eq!((lc.as_str(), lcn.as_deref(), lcnull), ("x", Some("y"), None));

        let interval: i64 = c.query_scalar("SELECT toIntervalSecond(90)", &()).unwrap();
        assert_eq!(interval, 90);
        let nothing: Option<i32> = c.query_scalar("SELECT NULL", &()).unwrap();
        assert_eq!(nothing, None);
        let e = c.query_scalar::<i32, _>("SELECT NULL", &()).unwrap_err();
        assert!(matches!(e, Error::Conversion(_)), "{e:?}");
        let e = c.query_scalar::<i32, _>("SELECT 'text'", &()).unwrap_err();
        assert!(matches!(e, Error::Conversion(_)), "{e:?}");
    }
}

#[test]
fn composite_types() {
    for mut c in conns() {
        let v: Vec<Vec<Option<i32>>> = c.query_scalar("SELECT [[1, NULL], [], [3]]", &()).unwrap();
        assert_eq!(v, vec![vec![Some(1), None], vec![], vec![Some(3)]]);
        let v: Vec<String> = c.query_scalar("SELECT CAST([] AS Array(LowCardinality(String)))", &()).unwrap();
        assert!(v.is_empty());
        let v: Vec<Vec<String>> =
            c.query_scalar("SELECT CAST([[], ['a', 'b'], []] AS Array(Array(LowCardinality(String))))", &()).unwrap();
        assert_eq!(v, vec![vec![], vec!["a".to_string(), "b".to_string()], vec![]]);
        let m: HashMap<String, u64> = c.query_scalar("SELECT map('a', 1, 'b', 2)", &()).unwrap();
        assert_eq!(m.len(), 2);
        assert_eq!(m["b"], 2);
        let m: BTreeMap<u8, Vec<String>> = c.query_scalar("SELECT map(1, ['x'], 2, [])", &()).unwrap();
        assert_eq!(m.get(&1).unwrap(), &vec!["x".to_string()]);
        assert!(m.get(&2).unwrap().is_empty());
        let t: (i32, String, Option<f64>) = c.query_scalar("SELECT tuple(1, 'two', NULL)", &()).unwrap();
        assert_eq!(t, (1, "two".to_string(), None));
        let t: (u8, (String, Vec<u16>)) = c.query_scalar("SELECT tuple(1, tuple('n', [1, 2]))", &()).unwrap();
        assert_eq!(t, (1, ("n".to_string(), vec![1, 2])));
        let t: (i64, String) = c.query_scalar("SELECT CAST((5, 'x') AS Tuple(id Int64, name String))", &()).unwrap();
        assert_eq!(t, (5, "x".to_string()));
        let v: Vec<(String, u32)> = c.query_scalar("SELECT [('a', toUInt32(1)), ('b', toUInt32(2))]", &()).unwrap();
        assert_eq!(v, vec![("a".to_string(), 1), ("b".to_string(), 2)]);
        let v: Vec<Option<String>> = c.query_scalar("SELECT [NULL, 'a']::Array(Nullable(String))", &()).unwrap();
        assert_eq!(v, vec![None, Some("a".to_string())]);

        // Array views borrow the row.
        let mut rows = c.query("SELECT [10, 20, 30], ['p', 'q'] FROM numbers(3)", &()).unwrap();
        while let Some(r) = rows.next().unwrap() {
            let a: Array<'_> = r.get(0).unwrap();
            assert_eq!(a.len(), 3);
            let s: i64 = a.iter().map(|v| v.get::<i64>().unwrap()).sum();
            assert_eq!(s, 60);
            let b: Array<'_> = r.get(1).unwrap();
            let q: &str = b.get(1).unwrap().get().unwrap();
            assert_eq!(q, "q");
            assert!(b.get(2).is_none());
        }
        drop(rows);

        // Points and other geo aliases.
        let p: (f64, f64) = c.query_scalar("SELECT CAST((1.5, 2.5) AS Point)", &()).unwrap();
        assert_eq!(p, (1.5, 2.5));
        let ring: Vec<(f64, f64)> = c.query_scalar("SELECT CAST([(0, 0), (1, 0)] AS Ring)", &()).unwrap();
        assert_eq!(ring.len(), 2);
        // Tuples and maps as parameters.
        let t: (i64, String, Option<i32>) = c.query_scalar("SELECT ?", &((5i64, "it's", None::<i32>),)).unwrap();
        assert_eq!(t, (5, "it's".to_string(), None));
        let t: (u64,) = c.query_scalar("SELECT ?", &((9u64,),)).unwrap();
        assert_eq!(t, (9,));
        let m: BTreeMap<String, Vec<i32>> = [("k'1".to_string(), vec![1, 2]), ("k2".to_string(), vec![])].into();
        let v: BTreeMap<String, Vec<i32>> = c.query_scalar("SELECT ?", &(&m,)).unwrap();
        assert_eq!(v, m);
        let v: Vec<(String, u64)> = c.query_scalar("SELECT ?", &(vec![("a", 1u64), ("b", 2)],)).unwrap();
        assert_eq!(v, [("a".to_string(), 1), ("b".to_string(), 2)]);
        let j: String = c.query_scalar("SELECT '{\"a\":1}'::JSON", &()).unwrap();
        assert!(j.contains("\"a\""), "{j}");
    }
}

#[test]
fn nulls_and_names() {
    for mut c in conns() {
        let mut rows = c
            .query("SELECT number AS n, if(number % 2 = 0, NULL, toString(number)) AS s FROM numbers(4)", &())
            .unwrap();
        assert_eq!(rows.columns().len(), 2);
        assert_eq!(rows.columns()[0].name(), "n");
        assert_eq!(rows.columns()[1].type_name(), "Nullable(String)");
        assert!(rows.columns()[1].nullable());
        let mut seen = 0;
        while let Some(r) = rows.next().unwrap() {
            let n: u64 = r.get("n").unwrap();
            let s: Option<&str> = r.get("s").unwrap();
            assert_eq!(r.is_null(1), n.is_multiple_of(2));
            assert_eq!(s.map(str::to_owned), (n % 2 == 1).then(|| n.to_string()));
            assert!(matches!(r.get::<u64, _>("missing"), Err(Error::ColumnNotFound)));
            assert!(r.get::<u64, _>(5usize).is_err());
            seen += 1;
        }
        assert_eq!(seen, 4);
    }
}

#[test]
fn many_rows_and_blocks() {
    for mut c in conns() {
        let mut rows = c
            .query(
                "SELECT number, toString(number), [number, 1], toNullable(number) FROM numbers(200000) \
                 SETTINGS max_block_size = 7919",
                &(),
            )
            .unwrap();
        let mut n = 0u64;
        while let Some(r) = rows.next().unwrap() {
            let (a, b, arr, o): (u64, &str, Vec<u64>, Option<u64>) =
                (r.get(0).unwrap(), r.get(1).unwrap(), r.get(2).unwrap(), r.get(3).unwrap());
            assert_eq!(a, n);
            assert_eq!(b, n.to_string());
            assert_eq!(arr, [n, 1]);
            assert_eq!(o, Some(n));
            n += 1;
        }
        assert_eq!(n, 200_000);
        drop(rows);
        let total = c.for_each("SELECT number FROM numbers(1000)", &(), |_| Ok(())).unwrap();
        assert_eq!(total, 1000);
        let all: Vec<(u64, String)> = c.query_all("SELECT number, 'x' FROM numbers(10)", &()).unwrap();
        assert_eq!(all.len(), 10);
        assert_eq!(all[9], (9, "x".to_string()));
        let none: Option<(u64,)> = c.query_opt("SELECT 1 WHERE 0", &()).unwrap();
        assert_eq!(none, None);
        assert!(matches!(c.query_one::<(u64,), _>("SELECT 1 WHERE 0", &()), Err(Error::NoRows)));
        let n = c.query("SELECT number FROM numbers(12345)", &()).unwrap().finish().unwrap();
        assert_eq!(n, 12345);
        // An error from the callback ends the calls and comes back once the
        // reply is read; the connection goes on.
        let mut calls = 0;
        let r = c.for_each("SELECT number FROM numbers(100000)", &(), |_| {
            calls += 1;
            if calls == 3 { Err(Error::Usage("stop")) } else { Ok(()) }
        });
        assert!(matches!(r, Err(Error::Usage("stop"))));
        assert_eq!(calls, 3);
        let v: i32 = c.query_scalar("SELECT 5", &()).unwrap();
        assert_eq!(v, 5);
    }
}

#[test]
fn dropping_rows_early_leaves_the_connection_ready() {
    for mut c in conns() {
        {
            let mut rows = c.query("SELECT number FROM system.numbers LIMIT 100000000", &()).unwrap();
            for _ in 0..10 {
                rows.next().unwrap().unwrap();
            }
        }
        let t = std::time::Instant::now();
        let v: i32 = c.query_scalar("SELECT 6", &()).unwrap();
        assert_eq!(v, 6);
        assert!(t.elapsed() < Duration::from_secs(10));
        // A result never read at all.
        drop(c.query("SELECT number FROM numbers(1000000)", &()).unwrap());
        let v: i32 = c.query_scalar("SELECT 7", &()).unwrap();
        assert_eq!(v, 7);
    }
}

#[test]
fn errors() {
    for mut c in conns() {
        let e = c.execute("SELECT * FROM no_such_table_dbio", &()).unwrap_err();
        assert_eq!(e.code(), Some(60), "{e}");
        assert!(!e.is_fatal());
        let db = e.as_db().unwrap();
        assert_eq!(db.name, "DB::Exception");
        assert!(db.message.contains("no_such_table_dbio"), "{}", db.message);
        match c.query("SELECT throwIf(number = 50000, 'boom') FROM numbers(100000) SETTINGS max_block_size = 1000", &())
        {
            Ok(mut rows) => {
                let mut r = Ok(None);
                for _ in 0..200_000 {
                    r = rows.next().map(|o| o.map(|_| ()));
                    if !matches!(r, Ok(Some(()))) {
                        break;
                    }
                }
                let e = r.unwrap_err();
                assert_eq!(e.code(), Some(395), "{e}");
            }
            Err(e) => assert_eq!(e.code(), Some(395), "{e}"),
        };
        let e = c.execute("SELEKT 1", &()).unwrap_err();
        assert_eq!(e.code(), Some(62));
        let v: i32 = c.query_scalar("SELECT 8", &()).unwrap();
        assert_eq!(v, 8);
        assert!(!c.is_closed());
        assert!(c.check_conn());
        c.ping().unwrap();
    }
}

#[test]
fn insert_blocks() {
    for mut c in conns() {
        let t = table(
            &mut c,
            "id Int64, name String, lc LowCardinality(String), lcn LowCardinality(Nullable(String)), \
             t DateTime64(6, 'UTC'), d Date, a Float64, n Nullable(String), arr Array(Int32), \
             lca Array(LowCardinality(String)), m Map(String, UInt64), tup Tuple(UInt8, String), \
             u UUID, ip IPv6, dec Decimal(18, 4), fs FixedString(3)",
        );
        let mut ins = c.insert(&format!("INSERT INTO {t}")).unwrap();
        assert_eq!(ins.columns().len(), 16);
        let u = "01234567-89ab-cdef-0123-456789abcdef".parse::<Uuid>().unwrap();
        let ip: Ipv6Addr = "fe80::1".parse().unwrap();
        for i in 0..5000i64 {
            let m: HashMap<&str, u64> = [("k", i as u64)].into_iter().collect();
            ins.append(&(
                i,
                format!("n{i}"),
                if i % 3 == 0 { "a" } else { "b" },
                if i % 2 == 0 { None } else { Some("v") },
                Timestamp::from_unix_micros(i * 1_000_001),
                Date::from_ymd(2024, 1, 1 + (i % 28) as u32),
                i as f64 + 0.5,
                if i % 2 == 0 { None } else { Some("x") },
                vec![i as i32, 2],
                if i % 4 == 0 { Vec::new() } else { vec!["p", "q"] },
                m,
                (7u8, "tup"),
                u,
                ip,
                Decimal::new(i as i128 * 10_000 + 1, 4),
                &b"abc"[..],
            ))
            .unwrap();
        }
        // A row that does not fit is refused whole and the insert goes on.
        assert!(ins.append(&(1i64,)).is_err());
        assert!(
            ins.append(&(1i64, "n", "a", None::<&str>, Timestamp::from_unix_micros(0), Date(0), "not a float"))
                .is_err()
        );
        assert_eq!(ins.pending(), 5000);
        assert_eq!(ins.end().unwrap(), 5000);
        assert_eq!(c.affected_rows(), 5000);

        let (n, s, lcs, nulls, empties): (u64, i64, u64, u64, u64) = c
            .query_one(
                &format!(
                    "SELECT count(), sum(id), countIf(lc = 'a'), countIf(lcn IS NULL), countIf(empty(lca)) FROM {t}"
                ),
                &(),
            )
            .unwrap();
        assert_eq!((n, s, lcs, nulls, empties), (5000, 4999 * 5000 / 2, 1667, 2500, 1250));
        type Wide = (i64, String, String, Option<String>, Timestamp, Date, f64, Option<String>, Vec<i32>, Vec<String>);
        let r: Wide = c
            .query_one(&format!("SELECT id, name, lc, lcn, t, d, a, n, arr, lca FROM {t} WHERE id = ?"), &(7,))
            .unwrap();
        assert_eq!(r.0, 7);
        assert_eq!(r.1, "n7");
        assert_eq!(r.2, "b");
        assert_eq!(r.3.as_deref(), Some("v"));
        assert_eq!(r.4, Timestamp::from_unix_micros(7_000_007));
        assert_eq!(r.5.ymd(), (2024, 1, 8));
        assert_eq!(r.6, 7.5);
        assert_eq!(r.7.as_deref(), Some("x"));
        assert_eq!(r.8, [7, 2]);
        assert_eq!(r.9, ["p", "q"]);
        let r: (HashMap<String, u64>, (u8, String), Uuid, Ipv6Addr, Decimal, String) =
            c.query_one(&format!("SELECT m, tup, u, ip, dec, fs FROM {t} WHERE id = ?"), &(8,)).unwrap();
        assert_eq!(r.0["k"], 8);
        assert_eq!(r.1, (7, "tup".to_string()));
        assert_eq!(r.2, u);
        assert_eq!(r.3, ip);
        assert_eq!(r.4.to_string(), "8.0001");
        assert_eq!(r.5, "abc");

        // Enums take names or numbers; Bool takes bool.
        let t2 = table(&mut c, "e Enum8('x' = 1, 'y' = -2), e16 Enum16('big' = 1000), b Bool");
        let mut ins = c.insert(&format!("INSERT INTO {t2}")).unwrap();
        ins.append(&("y", "big", true)).unwrap();
        ins.append(&(1i8, 1000i16, false)).unwrap();
        assert!(ins.append(&("nope", "big", true)).is_err());
        assert_eq!(ins.end().unwrap(), 2);
        let all: Vec<(String, String, bool)> =
            c.query_all(&format!("SELECT * FROM {t2} ORDER BY b DESC"), &()).unwrap();
        assert_eq!(all, [("y".into(), "big".into(), true), ("x".into(), "big".into(), false)]);
        drop_table(&mut c, &t2);

        // A column list, the rest from their defaults; dynamic rows.
        let mut ins = c.insert(&format!("INSERT INTO {t} (id, name)")).unwrap();
        assert_eq!(ins.columns().len(), 2);
        for i in 0..3i64 {
            let row: [&(dyn ToSql + Sync); 2] = [&(10_000 + i), &"dyn"];
            ins.append(&row[..]).unwrap();
        }
        assert_eq!(ins.end().unwrap(), 3);
        let n: u64 = c.query_scalar(&format!("SELECT count() FROM {t} WHERE name = 'dyn' AND lc = ''"), &()).unwrap();
        assert_eq!(n, 3);

        // An insert with no rows.
        let ins = c.insert(&format!("INSERT INTO {t} (id)")).unwrap();
        assert_eq!(ins.end().unwrap(), 0);

        // Statements that write.
        assert_eq!(c.execute(&format!("INSERT INTO {t} (id) VALUES (1), (2)"), &()).unwrap(), 2);
        assert_eq!(c.execute(&format!("INSERT INTO {t} (id) SELECT number FROM numbers(5)"), &()).unwrap(), 5);
        assert_eq!(c.execute(&format!("INSERT INTO {t} (id, name) VALUES (?, ?)"), &(3, "it's")).unwrap(), 1);
        let n: u64 = c.query_scalar(&format!("SELECT count() FROM {t} WHERE name = ?"), &("it's",)).unwrap();
        assert_eq!(n, 1);
        drop_table(&mut c, &t);
    }
}

#[test]
fn insert_in_many_blocks() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.insert_block_rows(1000).compress(true);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let t = table(&mut c, "id UInt64, s String, a Array(LowCardinality(String))");
    let mut ins = c.insert(&format!("INSERT INTO {t}")).unwrap();
    for i in 0..25_500u64 {
        ins.append(&(i, "row", ["l"])).unwrap();
        assert!(ins.pending() < 1000);
    }
    assert_eq!(ins.end().unwrap(), 25_500);
    let (n, s): (u64, u64) = c.query_one(&format!("SELECT count(), sum(id) FROM {t}"), &()).unwrap();
    assert_eq!((n, s), (25_500, 25_499 * 25_500 / 2));
    drop_table(&mut c, &t);
}

#[test]
fn insert_errors() {
    for mut c in conns() {
        let e = c.insert("INSERT INTO no_such_table_dbio").err().unwrap();
        assert_eq!(e.code(), Some(60), "{e}");
        assert!(!c.is_closed());
        assert!(matches!(c.insert("INSERT INTO t VALUES (1)"), Err(Error::Usage(_))));
        assert!(!c.is_closed());
        let t = table(&mut c, "id UInt8, s String");
        // A dropped insert closes its connection rather than leaving it
        // half-sent.
        {
            let mut ins = c.insert(&format!("INSERT INTO {t}")).unwrap();
            ins.append(&(1u8, "a")).unwrap();
        }
        assert!(c.is_closed());
        assert!(matches!(c.execute("SELECT 1", &()), Err(Error::Closed)));
    }
}

#[test]
fn settings_and_config() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    let mut c = Conn::connect(&format!("{u}{sep}max_threads=1&compress=lz4")).unwrap();
    let v: u64 = c.query_scalar("SELECT getSetting('max_threads')", &()).unwrap();
    assert_eq!(v, 1);
    let mut cfg: Config = u.parse().unwrap();
    cfg.setting("max_result_rows", "10").setting("result_overflow_mode", "throw");
    let mut c = Conn::connect_config(&cfg).unwrap();
    let e = c.execute("SELECT number FROM numbers(100000)", &()).unwrap_err();
    assert_eq!(e.code(), Some(396), "{e}");
    let v: u8 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(v, 1);
    // A wrong password is a server error.
    let mut cfg: Config = u.parse().unwrap();
    cfg.password("wrong password");
    let e = Conn::connect_config(&cfg).err().unwrap();
    assert_eq!(e.code(), Some(516), "{e}");
    // A database that does not exist.
    let mut cfg: Config = u.parse().unwrap();
    cfg.database("no_such_db_dbio");
    let e = Conn::connect_config(&cfg).err().unwrap();
    assert_eq!(e.code(), Some(81), "{e}");
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_clickhouse::pool(&u, PoolConfig { max_size: 4, ..Default::default() }).unwrap();
    std::thread::scope(|s| {
        for t in 0..8i64 {
            let pool = &pool;
            s.spawn(move || {
                for i in 0..20 {
                    let mut c = pool.get().unwrap();
                    let v: i64 = c.query_scalar("SELECT ?", &(t * 100 + i,)).unwrap();
                    assert_eq!(v, t * 100 + i);
                }
            });
        }
    });
    // A connection given back mid-insert is closed, and not lent again.
    {
        let mut c = pool.get().unwrap();
        let mut ins = c.insert("INSERT INTO system.one").ok();
        if let Some(i) = ins.as_mut() {
            let _ = i.append(&(0u8,));
        }
    }
    let mut c = pool.get().unwrap();
    let v: u8 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(v, 1);
}

/// A proxy to the server that stops passing its replies on once `mute`
/// is set: a server that goes silent mid-session.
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
    // host:port, from the URL.
    let rest = u.split_once("://").map_or(u.as_str(), |x| x.1);
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let addr = rest.split(['/', '?']).next().unwrap();
    let addr = if addr.contains(':') { addr.to_string() } else { format!("{addr}:9000") };
    let (port, mute) = silent_proxy(&addr);
    cfg.host("127.0.0.1", port).io_timeout(Some(Duration::from_millis(300)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let v: u8 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(v, 1);
    mute.store(true, std::sync::atomic::Ordering::SeqCst);
    let t = std::time::Instant::now();
    let r = c.execute("SELECT 1", &());
    assert!(matches!(r, Err(Error::Io(_))), "{r:?}");
    assert!(t.elapsed() < Duration::from_secs(2));
    assert!(c.is_closed());
    assert!(matches!(c.execute("SELECT 1", &()), Err(Error::Closed)));
}

/// A slow query is not a silent server: the server reports progress while
/// it works, and the wait goes on.
#[test]
fn io_timeout_spares_a_slow_query() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.io_timeout(Some(Duration::from_millis(500)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    c.execute("SELECT sleep(1.5)", &()).unwrap();
    let v: u8 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(v, 1);
}

#[test]
fn connect_timeout_bounds_an_unroutable_host() {
    let mut cfg = Config::new();
    cfg.host("10.255.255.1", 9000).connect_timeout(Duration::from_millis(300));
    let t = std::time::Instant::now();
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(t.elapsed() < Duration::from_secs(3));
}

/// TLS to a listener that does not speak it fails with an error, within the
/// connect timeout.
#[cfg(feature = "tls")]
#[test]
fn tls_to_a_plain_listener_fails_cleanly() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.tls(dbio_clickhouse::Tls::Insecure).connect_timeout(Duration::from_secs(2));
    let t = std::time::Instant::now();
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(t.elapsed() < Duration::from_secs(5));
}

#[test]
fn variant_columns() {
    for mut c in conns() {
        let t = table(&mut c, "id UInt32, v Variant(String, UInt64, Array(UInt8))");
        c.execute(
            &format!("INSERT INTO {t} VALUES (1, 'hi'), (2, 42), (3, NULL), (4, [1, 2, 3]), (5, 'there'), (6, 7)"),
            &(),
        )
        .unwrap();
        let mut rows = c.query(&format!("SELECT id, v, variantType(v) FROM {t} ORDER BY id"), &()).unwrap();
        let mut seen = Vec::new();
        while let Some(r) = rows.next().unwrap() {
            let id: u32 = r.get(0).unwrap();
            let v = r.value(1).unwrap();
            let ty: &str = r.get(2).unwrap();
            // Variant(Array(UInt8), String, UInt64): sorted by name.
            let got = match v.variant() {
                None => {
                    assert!(v.is_null());
                    assert_eq!(v.get::<Option<u64>>().unwrap(), None);
                    "NULL".to_string()
                }
                Some((0, a)) => format!("{:?}", a.get::<Vec<u32>>().unwrap()),
                Some((1, s)) => {
                    assert_eq!(v.get::<&str>().unwrap(), s.get::<&str>().unwrap());
                    s.get::<String>().unwrap()
                }
                Some((2, n)) => {
                    assert_eq!(v.get::<u64>().unwrap(), n.get::<u64>().unwrap());
                    assert!(v.get::<&str>().is_err());
                    n.get::<u64>().unwrap().to_string()
                }
                Some(o) => panic!("{o:?}"),
            };
            seen.push((id, got, ty.to_string()));
        }
        drop(rows);
        let want = [
            (1, "hi", "String"),
            (2, "42", "UInt64"),
            (3, "NULL", "None"),
            (4, "[1, 2, 3]", "Array(UInt8)"),
            (5, "there", "String"),
            (6, "7", "UInt64"),
        ];
        assert_eq!(seen.len(), want.len());
        for ((id, got, ty), (wid, wgot, wty)) in seen.iter().zip(want) {
            assert_eq!((*id, got.as_str(), ty.as_str()), (wid, wgot, wty));
        }
        // Many rows, over several blocks, inside an array too.
        let n: u64 = c
            .query_scalar(
                "SELECT sum(if(variantType(v) = 'UInt64', 1, 0)) FROM (SELECT if(number % 3 = 0, number::Variant(String, UInt64), concat('s', toString(number))::Variant(String, UInt64)) AS v FROM numbers(200000))",
                &(),
            )
            .unwrap();
        let mut total = 0u64;
        let mut strings = 0u64;
        c.for_each(
            "SELECT if(number % 3 = 0, number::Variant(String, UInt64), concat('s', toString(number))::Variant(String, UInt64)) FROM numbers(200000)",
            &(),
            |r| {
                match r.value(0)?.variant() {
                    Some((1, v)) => total += v.get::<u64>()?,
                    Some((0, v)) => {
                        strings += 1;
                        assert!(!v.get::<&str>()?.is_empty());
                    }
                    _ => panic!("unexpected"),
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(strings + n, 200000);
        assert_eq!(total, (0..200000u64).filter(|i| i % 3 == 0).sum::<u64>());
        // Inside an array: read through to each element's own type.
        let a: Vec<Option<i64>> =
            c.query_scalar("SELECT [1::Variant(String, Int64), NULL, 5::Variant(String, Int64)]", &()).unwrap();
        assert_eq!(a, [Some(1), None, Some(5)]);
        let mut out = Vec::new();
        c.for_each(
            "SELECT arrayJoin([1::Variant(String, Int64), NULL, 'x'::Variant(String, Int64), 5::Variant(String, Int64)])",
            &(),
            |r| {
                out.push(match r.value(0)?.variant() {
                    // Variant(Int64, String), as the server sorts them.
                    Some((0, n)) => Some(n.get::<i64>()?.to_string()),
                    Some((1, s)) => Some(s.get::<String>()?),
                    _ => None,
                });
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(out, [Some("1".into()), None, Some("x".into()), Some("5".into())]);
        drop_table(&mut c, &t);
    }
}

#[test]
fn progress_logs_and_query_ids() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.setting("send_logs_level", "debug");
    let mut c = Conn::connect_config(&cfg).unwrap();
    let n: u64 = c.query_scalar("SELECT count() FROM numbers(3000000)", &()).unwrap();
    assert_eq!(n, 3000000);
    let p = c.progress();
    assert_eq!(p.read_rows, 3000000, "{p:?}");
    assert!(p.read_bytes >= 3000000 * 8, "{p:?}");
    assert!(!c.server_logs().is_empty());
    let l = &c.server_logs()[0];
    assert!(!l.query_id.is_empty() && !l.host.is_empty() && !l.text.is_empty(), "{l:?}");
    assert!((1..=9).contains(&l.priority));
    assert!(l.time > std::time::UNIX_EPOCH + Duration::from_secs(1_600_000_000));

    // The rows' progress as they are read.
    let mut rows = c.query("SELECT number FROM numbers(1000000)", &()).unwrap();
    let mut k = 0u64;
    while rows.next().unwrap().is_some() {
        k += 1;
    }
    assert_eq!(k, 1000000);
    assert!(rows.progress().read_rows >= 1000000);
    drop(rows);

    // A query id of our own, then a fresh one from the server.
    let id = format!("dbio-qid-{}", std::process::id());
    c.set_query_id(&id);
    let _: u8 = c.query_scalar("SELECT 1", &()).unwrap();
    assert!(c.server_logs().iter().all(|l| l.query_id == id));
    let _: u8 = c.query_scalar("SELECT 1", &()).unwrap();
    assert!(c.server_logs().iter().all(|l| l.query_id != id));

    // Writes counted.
    let mut plain = Conn::connect(&u).unwrap();
    let t = table(&mut plain, "x UInt64");
    plain.execute(&format!("INSERT INTO {t} SELECT number FROM numbers(1234)"), &()).unwrap();
    assert_eq!(plain.progress().written_rows, 1234);
    drop_table(&mut plain, &t);

    // A long query stopped from another connection.
    let killer_url = u.clone();
    let kid = format!("dbio-kill-{}", std::process::id());
    let k2 = kid.clone();
    let h = std::thread::spawn(move || {
        let mut k = Conn::connect(&killer_url).unwrap();
        for _ in 0..100 {
            std::thread::sleep(Duration::from_millis(50));
            if k.kill_query(&k2).unwrap() {
                return true;
            }
        }
        false
    });
    plain.set_query_id(&kid);
    let r = plain.execute("SELECT sleepEachRow(0.5) FROM numbers(40) SETTINGS max_block_size = 1", &());
    assert!(h.join().unwrap());
    match r {
        Err(Error::Db(e)) => assert_eq!(e.code, 394, "{e:?}"), // QUERY_WAS_CANCELLED
        other => panic!("{other:?}"),
    }
    let v: u8 = plain.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(v, 1);
    // Quotes in an id do not break the statement.
    assert!(!plain.kill_query("it's \\ odd").unwrap());
}

#[test]
fn external_tables() {
    use dbio_clickhouse::ExternalTable;
    for mut c in conns() {
        let mut ids = ExternalTable::new("ids", &[("id", "UInt64"), ("name", "String")]).unwrap();
        for i in 0..1000u64 {
            ids.append(&(i * 3, format!("n{i}"))).unwrap();
        }
        assert!(ids.append(&(1u64,)).is_err());
        assert!(ids.append(&("x", "y")).is_err());
        assert_eq!(ids.len(), 1000);
        let mut other = ExternalTable::new("other", &[("v", "Nullable(Int32)")]).unwrap();
        other.append(&(Some(5i32),)).unwrap();
        other.append(&(None::<i32>,)).unwrap();
        c.external_table(&ids).unwrap();
        c.external_table(&other).unwrap();
        assert!(c.external_table(&ids).is_err());
        let n: u64 =
            c.query_scalar("SELECT count() FROM numbers(3000) WHERE number IN (SELECT id FROM ids)", &()).unwrap();
        assert_eq!(n, 1000);
        // Sent once: the next query has none.
        assert!(c.query_scalar::<u64, _>("SELECT count() FROM ids", &()).is_err());
        // Two at once, and a table sent again.
        c.external_table(&ids).unwrap();
        c.external_table(&other).unwrap();
        let (s, k): (String, u64) = c
            .query_one("SELECT (SELECT name FROM ids WHERE id = 30), (SELECT count() FROM other WHERE v IS NULL)", &())
            .unwrap();
        assert_eq!((s.as_str(), k), ("n10", 1));
        ids.clear();
        ids.append(&(7u64, "seven")).unwrap();
        c.external_table(&ids).unwrap();
        let s: String = c.query_scalar("SELECT name FROM ids", &()).unwrap();
        assert_eq!(s, "seven");
        // An empty table, and with an execute.
        ids.clear();
        c.external_table(&ids).unwrap();
        let n: u64 = c.query_scalar("SELECT count() FROM ids", &()).unwrap();
        assert_eq!(n, 0);
        assert!(ExternalTable::new("", &[("a", "UInt8")]).is_err());
        assert!(ExternalTable::new("t", &[]).is_err());
        assert!(ExternalTable::new("t", &[("a", "NoSuchType")]).is_err());
    }
}

#[test]
fn sparse_columns() {
    for mut c in conns() {
        let t = format!("dbio_sparse_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
        c.execute(
            &format!(
                "CREATE TABLE {t} (id UInt64, v UInt64, s String, f FixedString(3), d Decimal(18, 2), \
                 tu Tuple(a UInt32, b String), n Nullable(Int32)) ENGINE = MergeTree ORDER BY id \
                 SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5"
            ),
            &(),
        )
        .unwrap();
        c.execute(
            &format!(
                "INSERT INTO {t} SELECT number, if(number % 100 = 0, number, 0), if(number % 100 = 0, 'x', ''), \
                 if(number % 50 = 0, 'abc', ''), if(number % 25 = 0, number / 100, 0), \
                 (if(number % 10 = 0, number, 0), if(number % 7 = 0, 'y', '')), if(number % 3 = 0, NULL, 0) \
                 FROM numbers(100000)"
            ),
            &(),
        )
        .unwrap();
        c.execute(&format!("OPTIMIZE TABLE {t} FINAL"), &()).unwrap();
        let kinds: String = c
            .query_scalar(
                "SELECT groupArray(serialization_kind)::String FROM system.parts_columns WHERE table = ? AND active",
                &(t.as_str(),),
            )
            .unwrap();
        assert!(kinds.contains("Sparse"), "{kinds}");
        // The server sends the sparse columns as they are stored: every
        // row reads as the dense column would.
        let (mut sum, mut xs, mut fs, mut ds, mut ta, mut tb, mut nulls, mut rows) = (0u64, 0, 0, 0i128, 0u64, 0, 0, 0);
        c.for_each(&format!("SELECT id, v, s, f, d, tu, n FROM {t}"), &(), |r| {
            let id: u64 = r.get(0)?;
            let v: u64 = r.get(1)?;
            assert_eq!(v, if id.is_multiple_of(100) { id } else { 0 });
            sum += v;
            xs += (r.get::<&str, _>(2)? == "x") as u32;
            let f: &[u8] = r.get(3)?;
            assert!(f == b"abc" || f == [0, 0, 0], "{f:?}");
            fs += (f == b"abc") as u32;
            let d: dbio_clickhouse::Decimal = r.get(4)?;
            ds += d.mantissa;
            let (a, b): (u32, &str) = r.get(5)?;
            ta += a as u64;
            tb += (b == "y") as u32;
            nulls += r.get::<Option<i32>, _>(6)?.is_none() as u32;
            rows += 1;
            Ok(())
        })
        .unwrap();
        let n = 0..100000u64;
        assert_eq!(rows, 100000);
        assert_eq!((sum, xs, fs), (n.clone().filter(|i| i % 100 == 0).sum(), 1000, 2000));
        assert_eq!(ds, n.clone().filter(|i| i % 25 == 0).map(|i| i as i128).sum::<i128>());
        assert_eq!((ta, tb), (n.clone().filter(|i| i % 10 == 0).sum(), 100000u32.div_ceil(7)));
        assert_eq!(nulls, 100000u32.div_ceil(3));
        // A few rows, read where the defaults and the values meet.
        let mut got = Vec::new();
        c.for_each(
            &format!("SELECT id, v, s FROM {t} WHERE id IN (0, 1, 99, 100, 101, 99999) ORDER BY id"),
            &(),
            |r| {
                got.push((r.get::<u64, _>(0)?, r.get::<u64, _>(1)?, r.get::<String, _>(2)?));
                Ok(())
            },
        )
        .unwrap();
        let want = [(0, 0, "x"), (1, 0, ""), (99, 0, ""), (100, 100, "x"), (101, 0, ""), (99999, 0, "")];
        assert_eq!(got, want.map(|(a, b, c)| (a, b, c.to_string())));
        drop_table(&mut c, &t);
    }
}

#[test]
fn aggregate_function_states() {
    for mut c in conns() {
        // Each state read into the value it finalizes to, as
        // finalizeAggregation gives it beside.
        let q = "SELECT g, countState(), sumState(n), sumState(toInt8(n) - 50), sumState(toFloat32(n) / 2), \
                 sumState(toDecimal32(n, 2)), sumWithOverflowState(toUInt8(n)), avgState(n), avgState(toDecimal64(n, 3)), \
                 minState(n), maxState(toString(n)), anyState(toDate('2024-01-01') + n), anyLastState(toFixedString('ab', 2)), \
                 uniqExactState(n % 7), uniqExactState(toString(n % 5)), countIfState(n > 10), sumIfState(n, n % 2 = 0), \
                 minIfState(n, n > 1000), maxIfState(toString(n), n > 1000), \
                 finalizeAggregation(avgState(n)), finalizeAggregation(uniqExactState(toString(n % 5))) \
                 FROM (SELECT number AS n FROM numbers(100)) GROUP BY n % 3 AS g ORDER BY g";
        let mut rows = c.query(q, &()).unwrap();
        let mut seen = 0;
        while let Some(r) = rows.next().unwrap() {
            let g: u8 = r.get(0).unwrap();
            let ns: Vec<u64> = (0..100).filter(|n| n % 3 == g as u64).collect();
            assert_eq!(r.get::<u64, _>(1).unwrap(), ns.len() as u64);
            assert_eq!(r.get::<u64, _>(2).unwrap(), ns.iter().sum::<u64>());
            assert_eq!(r.get::<i64, _>(3).unwrap(), ns.iter().map(|&n| n as i64 - 50).sum::<i64>());
            assert_eq!(r.get::<f64, _>(4).unwrap(), ns.iter().map(|&n| n as f64 / 2.0).sum::<f64>());
            let d: dbio_clickhouse::Decimal = r.get(5).unwrap();
            assert_eq!((d.mantissa, d.scale), (ns.iter().sum::<u64>() as i128 * 100, 2));
            assert_eq!(r.get::<u8, _>(6).unwrap(), ns.iter().map(|&n| n as u8).fold(0u8, |a, b| a.wrapping_add(b)));
            let avg: f64 = r.get(7).unwrap();
            assert_eq!(avg, r.get::<f64, _>(19).unwrap());
            assert!((r.get::<f64, _>(8).unwrap() - avg).abs() < 1e-9);
            assert_eq!(r.get::<u64, _>(9).unwrap(), ns[0]);
            assert_eq!(r.get::<&str, _>(10).unwrap(), ns.iter().map(|n| n.to_string()).max().unwrap());
            let day: dbio_clickhouse::Date = r.get(11).unwrap();
            let _ = day;
            assert_eq!(r.get::<&str, _>(12).unwrap(), "ab");
            assert_eq!(r.get::<u64, _>(13).unwrap(), 7);
            assert_eq!(r.get::<u64, _>(14).unwrap(), 5);
            assert_eq!(r.get::<u64, _>(14).unwrap(), r.get::<u64, _>(20).unwrap());
            assert_eq!(r.get::<u64, _>(15).unwrap(), ns.iter().filter(|&&n| n > 10).count() as u64);
            assert_eq!(r.get::<u64, _>(16).unwrap(), ns.iter().filter(|&&n| n % 2 == 0).sum::<u64>());
            // No row met the condition: no value.
            assert_eq!(r.get::<Option<u64>, _>(17).unwrap(), None);
            assert!(r.is_null(18));
            seen += 1;
        }
        assert_eq!(seen, 3);
        drop(rows);
        // Kept in an AggregatingMergeTree, and an empty group's average.
        let t = table(
            &mut c,
            "k UInt8, n AggregateFunction(count), s AggregateFunction(sum, UInt64), a AggregateFunction(avg, Float64)",
        );
        c.execute(
            &format!(
                "INSERT INTO {t} SELECT 1, countState(), sumState(number), avgState(toFloat64(number)) FROM numbers(10)"
            ),
            &(),
        )
        .unwrap();
        c.execute(
            &format!(
                "INSERT INTO {t} SELECT 2, countState(), sumState(number), avgState(toFloat64(number)) FROM numbers(0)"
            ),
            &(),
        )
        .unwrap();
        let mut got = Vec::new();
        c.for_each(&format!("SELECT k, n, s, a FROM {t} ORDER BY k"), &(), |r| {
            got.push((r.get::<u8, _>(0)?, r.get::<u64, _>(1)?, r.get::<u64, _>(2)?, r.get::<f64, _>(3)?));
            Ok(())
        })
        .unwrap();
        assert_eq!(&got[..1], [(1, 10, 45, 4.5)]);
        assert!(got.len() == 1 || (got[1].1 == 0 && got[1].3.is_nan()), "{got:?}");
        drop_table(&mut c, &t);
        // A function whose state the driver does not read: a clear error
        // (which closes the connection, as any type it cannot read does).
        let e = c.query_scalar::<u64, _>("SELECT quantileState(0.5)(number) FROM numbers(10)", &()).unwrap_err();
        assert!(matches!(e, dbio_clickhouse::Error::Unsupported(_)), "{e:?}");
    }
}

#[test]
fn dynamic_columns() {
    for mut c in conns() {
        let t = table(&mut c, "id UInt32, d Dynamic, j JSON");
        c.execute(
            &format!(
                "INSERT INTO {t} VALUES (1, 'hi', '{{\"a\": 1, \"b\": {{\"c\": \"x\"}}}}'), (2, 42, '{{\"a\": 2.5}}'), (3, NULL, '{{}}'), (4, [1, 2, 3], '{{\"a\": [1, 2]}}'), (5, toDate('2024-03-01'), '{{\"b\": {{\"c\": \"y\"}}}}'), (6, true, '{{\"a\": 3}}')"
            ),
            &(),
        )
        .unwrap();
        let mut rows = c.query(&format!("SELECT id, d, dynamicType(d), j.a, j.b.c FROM {t} ORDER BY id"), &()).unwrap();
        let mut seen = Vec::new();
        while let Some(r) = rows.next().unwrap() {
            let id: u32 = r.get(0).unwrap();
            let v = r.value(1).unwrap();
            let ty: &str = r.get(2).unwrap();
            let got = match v.dynamic() {
                None => {
                    assert!(v.is_null());
                    assert_eq!(v.get::<Option<i64>>().unwrap(), None);
                    "NULL".to_string()
                }
                Some((name, x)) => {
                    assert_eq!(name, ty, "row {id}");
                    match name {
                        "String" => x.get::<String>().unwrap(),
                        "Int64" => x.get::<i64>().unwrap().to_string(),
                        "Bool" => x.get::<bool>().unwrap().to_string(),
                        "Date" => format!("{:?}", x.get::<dbio_clickhouse::Date>().unwrap()),
                        _ => format!("{:?}", x.get::<Vec<i64>>().unwrap()),
                    }
                }
            };
            // A JSON path read as its own Dynamic.
            let a = r.value(3).unwrap();
            let a = match a.dynamic() {
                None => "NULL".to_string(),
                Some(("Int64", x)) => x.get::<i64>().unwrap().to_string(),
                Some(("Float64", x)) => x.get::<f64>().unwrap().to_string(),
                Some((n, x)) => format!("{n}: {:?}", x.get::<Vec<Option<i64>>>().unwrap()),
            };
            let bc: Option<&str> = r.value(4).unwrap().get().unwrap();
            seen.push((id, got, a, bc.map(str::to_string)));
        }
        drop(rows);
        assert_eq!(seen.len(), 6);
        assert_eq!(seen[0], (1, "hi".into(), "1".into(), Some("x".into())));
        assert_eq!(seen[1], (2, "42".into(), "2.5".into(), None));
        assert_eq!(seen[2], (3, "NULL".into(), "NULL".into(), None));
        assert_eq!(seen[3].1, "[1, 2, 3]");
        assert_eq!(seen[3].2, "Array(Nullable(Int64)): [Some(1), Some(2)]");
        assert_eq!(seen[4].3.as_deref(), Some("y"));
        assert_eq!(seen[5].1, "true");
        // Read as it is, without asking its type.
        let s: String = c.query_scalar(&format!("SELECT d FROM {t} WHERE id = 1"), &()).unwrap();
        assert_eq!(s, "hi");
        // Many rows over several blocks, each naming its own types.
        let mut ints = 0u64;
        let mut strs = 0u64;
        let mut nulls = 0u64;
        c.for_each(
            "SELECT multiIf(number % 3 = 0, number::Dynamic, number % 3 = 1, toString(number)::Dynamic, NULL) FROM numbers(200000)",
            &(),
            |r| {
                match r.value(0)?.dynamic() {
                    Some(("UInt64", v)) => ints += v.get::<u64>()?,
                    Some(("String", v)) => {
                        strs += 1;
                        assert!(!v.get::<&str>()?.is_empty());
                    }
                    None => nulls += 1,
                    Some((n, _)) => panic!("{n}"),
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(ints, (0..200000u64).filter(|i| i % 3 == 0).sum::<u64>());
        assert_eq!(strs + nulls, 200000 - (0..200000u64).filter(|i| i % 3 == 0).count() as u64);
        // Inside an array and a map, with a type the server keeps in its
        // shared variant once a column has more types than it tracks.
        let a: Vec<Option<i64>> =
            c.query_scalar("SELECT [toInt64(1)::Dynamic, NULL, toInt64(5)::Dynamic]", &()).unwrap();
        assert_eq!(a, [Some(1), None, Some(5)]);
        let mut n = 0;
        c.for_each(
            "SELECT map('k', d) FROM (SELECT number::Dynamic(max_types = 1) AS d FROM numbers(3) UNION ALL SELECT 'x'::Dynamic(max_types = 1))",
            &(),
            |r| {
                let m: std::collections::BTreeMap<&str, dbio_clickhouse::Value<'_>> = r.get(0)?;
                let (ty, x) = m.get("k").unwrap().dynamic().unwrap();
                match ty {
                    "String" => assert_eq!(x.get::<&str>()?, "x"),
                    "UInt64" => assert!(x.get::<u64>()? < 3),
                    _ => panic!("{ty}"),
                }
                assert_eq!(m.len(), 1);
                n += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(n, 4);
        drop_table(&mut c, &t);
    }
}

/// The server's blocks in ZSTD, the driver's in LZ4.
#[test]
fn zstd_compression() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.compress_zstd();
    let mut c = Conn::connect_config(&cfg).unwrap();
    let m: String = c.query_scalar("SELECT getSetting('network_compression_method')", &()).unwrap();
    assert_eq!(m, "ZSTD");
    let n: u64 = c.query_scalar("SELECT sum(number) FROM numbers(1000000)", &()).unwrap();
    assert_eq!(n, 499999500000);
    let mut k = 0u64;
    c.for_each("SELECT number, toString(number) FROM numbers(300000)", &(), |r| {
        let (a, b): (u64, &str) = (r.get(0)?, r.get(1)?);
        assert_eq!(a.to_string(), b);
        k += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(k, 300000);
    let t = table(&mut c, "id UInt64, s String");
    let mut ins = c.insert(&format!("INSERT INTO {t} (id, s) VALUES")).unwrap();
    for i in 0..10000u64 {
        ins.append(&(i, "zstd")).unwrap();
    }
    ins.end().unwrap();
    let n: u64 = c.query_scalar(&format!("SELECT count() FROM {t} WHERE s = 'zstd'"), &()).unwrap();
    assert_eq!(n, 10000);
    drop_table(&mut c, &t);
    let url_cfg: Config = format!("{u}{}compress=zstd", if u.contains('?') { '&' } else { '?' }).parse().unwrap();
    let mut c = Conn::connect_config(&url_cfg).unwrap();
    let m: String = c.query_scalar("SELECT getSetting('network_compression_method')", &()).unwrap();
    assert_eq!(m, "ZSTD");
}

#[test]
fn json_read_natively() {
    let Some(u) = url() else { return };
    for compress in [false, true] {
        let mut cfg: Config = u.parse().unwrap();
        cfg.compress(compress).setting("output_format_native_write_json_as_string", "0");
        let mut c = Conn::connect_config(&cfg).unwrap();
        let t = table(&mut c, "id UInt32, j JSON(n UInt32, `s p` String, max_dynamic_paths = 2, SKIP z)");
        c.execute(
            &format!(
                "INSERT INTO {t} VALUES (1, '{{\"n\": 7, \"s p\": \"x\", \"a\": 1, \"b\": {{\"c\": \"y\"}}, \"z\": 9}}'), (2, '{{\"a\": [1, 2], \"d\": true}}'), (3, '{{}}'), (4, '{{\"e\": 2.5, \"f\": \"g\"}}')"
            ),
            &(),
        )
        .unwrap();
        let mut seen = Vec::new();
        c.for_each(&format!("SELECT id, j FROM {t} ORDER BY id"), &(), |r| {
            let id: u32 = r.get(0)?;
            let j = r.value(1)?.json().expect("an object");
            assert!(r.value(1)?.get::<&str>().is_err());
            let mut paths = Vec::new();
            for (p, v) in j.iter() {
                let text = match p {
                    "n" => v.get::<u32>()?.to_string(),
                    "s p" => v.get::<String>()?,
                    _ => match v.dynamic().unwrap() {
                        ("Int64", x) => x.get::<i64>()?.to_string(),
                        ("Float64", x) => x.get::<f64>()?.to_string(),
                        ("String", x) => x.get::<String>()?,
                        ("Bool", x) => x.get::<bool>()?.to_string(),
                        (ty, x) => format!("{ty} {:?}", x.get::<Vec<Option<i64>>>()?),
                    },
                };
                paths.push(format!("{p}={text}"));
            }
            assert_eq!(j.get("n").unwrap().get::<u32>()?, if id == 1 { 7 } else { 0 });
            assert!(j.get("z").is_none());
            seen.push(paths.join(" "));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            [
                "n=7 s p=x a=1 b.c=y",
                "n=0 s p= a=Array(Nullable(Int64)) [Some(1), Some(2)] d=true",
                "n=0 s p=",
                "n=0 s p= e=2.5 f=g",
            ]
        );
        // Many rows over several blocks, each naming its own paths, and
        // JSON inside an array.
        let mut total = 0u64;
        let mut rows = 0;
        c.for_each(
            "SELECT if(number % 2 = 0, toJSONString(map('k', number)), toJSONString(map('o', number)))::JSON FROM numbers(100000)",
            &(),
            |r| {
                let j = r.value(0)?.json().unwrap();
                let (p, v) = j.iter().next().unwrap();
                assert!(p == "k" || p == "o");
                total += v.dynamic().unwrap().1.get::<i64>()? as u64;
                rows += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!((rows, total), (100000, (0..100000u64).sum::<u64>()));
        let mut n = 0;
        c.for_each("SELECT ['{\"a\": 1}'::JSON, '{\"b\": \"x\"}'::JSON]", &(), |r| {
            let arr: dbio_clickhouse::Array<'_> = r.get(0)?;
            let a = arr.get(0).unwrap().json().unwrap();
            assert_eq!(a.get("a").unwrap().dynamic().unwrap().1.get::<i64>()?, 1);
            assert!(a.get("b").is_none());
            let b = arr.get(1).unwrap().json().unwrap();
            assert_eq!(b.get("b").unwrap().get::<&str>()?, "x");
            n += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 1);
        drop_table(&mut c, &t);
    }
}
