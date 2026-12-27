//! Tests against a running server. They are skipped unless ORACLE_URL is
//! set, e.g. `oracle://dbio:pass@127.0.0.1:1521/FREEPDB1`.

use dbio_oracle::{
    Config, Conn, Error, IntervalDs, IntervalYm, IsolationLevel, Number, PoolConfig, RefCursor, Timestamp, TimestampTz,
    ToSql, TxOptions,
};

fn url() -> Option<String> {
    std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty())
}

macro_rules! conn {
    () => {
        match url() {
            Some(u) => Conn::connect(&u).unwrap(),
            None => {
                eprintln!("ORACLE_URL not set; skipping");
                return;
            }
        }
    };
}

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(&format!("DROP TABLE IF EXISTS {name} PURGE"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {name} ({ddl})"), &()).unwrap();
    name
}

fn drop_table(c: &mut Conn, name: &str) {
    c.execute(&format!("DROP TABLE IF EXISTS {name} PURGE"), &()).unwrap();
}

#[test]
fn scalars_and_cache() {
    let mut c = conn!();
    assert!(c.server_version().0 >= 11);
    let v: i32 = c.query_scalar("SELECT 41 + 1 FROM dual", &()).unwrap();
    assert_eq!(v, 42);
    let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &(41i64,)).unwrap();
    assert_eq!(v, 42);
    // Again, now on the cached cursor.
    let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &(1i64,)).unwrap();
    assert_eq!(v, 2);
    // The same SQL with another parameter type is parsed again.
    let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &("4",)).unwrap();
    assert_eq!(v, 5);
    let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &(9i64,)).unwrap();
    assert_eq!(v, 10);
    let s: String = c.query_scalar("SELECT :a || '-' || :b FROM dual", &("a", 7i32)).unwrap();
    assert_eq!(s, "a-7");
    let s: String = c.query_scalar("SELECT N'héllo 日本' FROM dual", &()).unwrap();
    assert_eq!(s, "héllo 日本");
    let s: String = c.query_scalar("SELECT 'héllo 日本' FROM dual", &()).unwrap();
    assert_eq!(s, "héllo 日本");
    let none: Option<i64> = c.query_scalar("SELECT :1 FROM dual", &(None::<i64>,)).unwrap();
    assert_eq!(none, None);
    // Oracle's empty string is NULL.
    let none: Option<String> = c.query_scalar("SELECT '' FROM dual", &()).unwrap();
    assert_eq!(none, None);
    let r = c.query_scalar::<i64, _>("SELECT NULL FROM dual", &());
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    let r = c.query_scalar::<u8, _>("SELECT 1000 FROM dual", &());
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 FROM dual WHERE 1 = 0", &()), Err(Error::NoRows)));
    assert!(matches!(
        c.query_one::<(i32,), _>("SELECT level FROM dual CONNECT BY level <= 2", &()),
        Err(Error::TooManyRows)
    ));
    let (a, b, n): (i32, String, Option<f64>) =
        c.query_one("SELECT 1 AS a, 'x' AS b, NULL AS n FROM dual", &()).unwrap();
    assert_eq!((a, b.as_str(), n), (1, "x", None));
    c.ping().unwrap();
    c.clear_statement_cache();
    let v: i64 = c.query_scalar("SELECT :1 + 1 FROM dual", &(1i64,)).unwrap();
    assert_eq!(v, 2);
    c.close().unwrap();
}

#[test]
fn rows_and_fetches() {
    let mut c = conn!();
    for _ in 0..3 {
        let mut rows = c.query("SELECT level, 'row ' || level FROM dual CONNECT BY level <= 2000", &()).unwrap();
        assert_eq!(rows.columns().len(), 2);
        assert_eq!(rows.columns()[0].name(), "LEVEL");
        let mut n = 0i64;
        while let Some(row) = rows.next().unwrap() {
            n += 1;
            let v: i64 = row.get(0).unwrap();
            let s: &str = row.get(1).unwrap();
            assert_eq!(v, n);
            assert_eq!(s, format!("row {n}"));
            let s: &str = row.get("level").unwrap_or("");
            let _ = s;
        }
        assert_eq!(n, 2000);
    }
    // Dropped part-way: the connection is usable, and the query runs again.
    {
        let mut rows = c.query("SELECT level FROM dual CONNECT BY level <= 5000", &()).unwrap();
        for _ in 0..300 {
            rows.next().unwrap().unwrap();
        }
    }
    let v: i64 = c.query_scalar("SELECT COUNT(*) FROM (SELECT level FROM dual CONNECT BY level <= 5000)", &()).unwrap();
    assert_eq!(v, 5000);
    let n = c.query("SELECT level FROM dual CONNECT BY level <= 5000", &()).unwrap().finish().unwrap();
    assert_eq!(n, 5000);
    let mut sum = 0i64;
    let n = c
        .for_each("SELECT level FROM dual CONNECT BY level <= :1", &(100i32,), |r| {
            sum += r.get::<i64, _>(0)?;
            Ok(())
        })
        .unwrap();
    assert_eq!((n, sum), (100, 5050));
    // Repeated values the server leaves out of a row.
    let all: Vec<(String, i64, Option<String>)> = c
        .query_all(
            "SELECT 'same value', level, CASE WHEN level > 100 THEN 'x' END FROM dual CONNECT BY level <= 600",
            &(),
        )
        .unwrap();
    assert_eq!(all.len(), 600);
    for (i, (s, l, x)) in all.iter().enumerate() {
        assert_eq!(s, "same value");
        assert_eq!(*l, i as i64 + 1);
        assert_eq!(x.as_deref(), if *l > 100 { Some("x") } else { None });
    }
}

#[test]
fn types_round_trip() {
    let mut c = conn!();
    // Numbers.
    for v in [0i64, 1, -1, 42, -42, 100, 1_000_000, i64::MAX, i64::MIN + 1, 123456789012345678] {
        let got: i64 = c.query_scalar("SELECT :1 FROM dual", &(v,)).unwrap();
        assert_eq!(got, v);
        let got: String = c.query_scalar("SELECT TO_CHAR(:1) FROM dual", &(v,)).unwrap();
        assert_eq!(got, v.to_string());
    }
    let got: i128 = c.query_scalar("SELECT 12345678901234567890123456789012345678 FROM dual", &()).unwrap();
    assert_eq!(got, 12345678901234567890123456789012345678);
    for v in [0.5f64, -2.25, 1e-30, 6.02214076e23, std::f64::consts::PI] {
        let got: f64 = c.query_scalar("SELECT :1 FROM dual", &(v,)).unwrap();
        assert!((got - v).abs() <= v.abs() * 1e-15, "{got} {v}");
    }
    let n: Number = c.query_scalar("SELECT 123.4500 FROM dual", &()).unwrap();
    assert_eq!(n.to_string(), "123.45");
    let n: Number = c.query_scalar("SELECT -0.000123 FROM dual", &()).unwrap();
    assert_eq!(n.to_string(), "-0.000123");
    let n: Number = c.query_scalar("SELECT :1 FROM dual", &("99999.0001".parse::<Number>().unwrap(),)).unwrap();
    assert_eq!(n.to_string(), "99999.0001");
    let s: String = c.query_scalar("SELECT 1.5 FROM dual", &()).unwrap();
    assert_eq!(s, "1.5");
    let d: f64 = c.query_scalar("SELECT BINARY_DOUBLE_INFINITY FROM dual", &()).unwrap();
    assert!(d.is_infinite());
    let d: f64 = c.query_scalar("SELECT TO_BINARY_DOUBLE(2.5) FROM dual", &()).unwrap();
    assert_eq!(d, 2.5);
    let f: f32 = c.query_scalar("SELECT TO_BINARY_FLOAT(-1.25) FROM dual", &()).unwrap();
    assert_eq!(f, -1.25);
    let d: f64 = c.query_scalar("SELECT :1 FROM dual", &(f64::NAN,)).unwrap();
    assert!(d.is_nan());
    // Booleans.
    let b: bool = c.query_scalar("SELECT :1 FROM dual", &(true,)).unwrap();
    assert!(b);
    let b: bool = c.query_scalar("SELECT 0 FROM dual", &()).unwrap();
    assert!(!b);
    // Text and bytes.
    let long = "é".repeat(3000);
    let got: String = c.query_scalar("SELECT :1 FROM dual", &(long.as_str(),)).unwrap();
    assert_eq!(got, long);
    let got: String = c.query_scalar("SELECT CAST(:1 AS CHAR(5)) FROM dual", &("ab",)).unwrap();
    assert_eq!(got, "ab   ");
    let got: String = c.query_scalar("SELECT TO_NCHAR(:1) FROM dual", &("ünï",)).unwrap();
    assert_eq!(got, "ünï");
    let bytes: Vec<u8> = (0..=255u8).collect();
    let got: Vec<u8> = c.query_scalar("SELECT :1 FROM dual", &(bytes.as_slice(),)).unwrap();
    assert_eq!(got, bytes);
    let got: Vec<u8> = c.query_scalar("SELECT HEXTORAW('DEADBEEF') FROM dual", &()).unwrap();
    assert_eq!(got, [0xde, 0xad, 0xbe, 0xef]);
    // Dates and times.
    let ts = Timestamp::new(2024, 2, 29, 13, 45, 6, 0);
    let got: Timestamp = c.query_scalar("SELECT :1 FROM dual", &(ts,)).unwrap();
    assert_eq!(got, ts);
    let got: Timestamp = c.query_scalar("SELECT DATE '1999-12-31' FROM dual", &()).unwrap();
    assert_eq!(got, Timestamp::date(1999, 12, 31));
    let got: Timestamp = c.query_scalar("SELECT TIMESTAMP '2001-02-03 04:05:06.123456789' FROM dual", &()).unwrap();
    assert_eq!(got, Timestamp::new(2001, 2, 3, 4, 5, 6, 123456789));
    let ts = Timestamp::new(1, 1, 1, 0, 0, 0, 1);
    let got: Timestamp = c.query_scalar("SELECT :1 FROM dual", &(ts,)).unwrap();
    assert_eq!(got, ts);
    let ts = Timestamp::new(-4000, 6, 1, 0, 0, 0, 0);
    let got: Timestamp = c.query_scalar("SELECT :1 FROM dual", &(ts,)).unwrap();
    assert_eq!(got, ts);
    let s: String = c
        .query_scalar(
            "SELECT TO_CHAR(:1, 'YYYY-MM-DD HH24:MI:SS') FROM dual",
            &(Timestamp::new(2020, 5, 6, 7, 8, 9, 0),),
        )
        .unwrap();
    assert_eq!(s, "2020-05-06 07:08:09");
    let tz: TimestampTz = c.query_scalar("SELECT TIMESTAMP '2020-01-02 03:04:05.5 +05:30' FROM dual", &()).unwrap();
    assert_eq!(tz.local, Timestamp::new(2020, 1, 2, 3, 4, 5, 500_000_000));
    assert_eq!(tz.offset_minutes, 330);
    let tz: TimestampTz = c.query_scalar("SELECT TIMESTAMP '2020-01-02 03:04:05 -08:45' FROM dual", &()).unwrap();
    assert_eq!(tz.offset_minutes, -525);
    assert_eq!(tz.to_utc(), Timestamp::new(2020, 1, 2, 11, 49, 5, 0));
    let v = TimestampTz { local: Timestamp::new(2021, 7, 8, 9, 10, 11, 12000), offset_minutes: -210 };
    let got: TimestampTz = c.query_scalar("SELECT :1 FROM dual", &(v,)).unwrap();
    assert_eq!(got, v);
    let s: String = c.query_scalar("SELECT TO_CHAR(:1, 'YYYY-MM-DD HH24:MI:SS.FF3 TZH:TZM') FROM dual", &(v,)).unwrap();
    assert_eq!(s, "2021-07-08 09:10:11.000 -03:30");
    // A named region's value may come in its local time, which only the
    // server's time zone file can place.
    let r = c.query_scalar::<TimestampTz, _>("SELECT TIMESTAMP '2020-06-01 12:00:00 Europe/Paris' FROM dual", &());
    match r {
        Ok(tz) => assert_eq!(tz.to_utc(), Timestamp::new(2020, 6, 1, 10, 0, 0, 0)),
        Err(e) => assert!(matches!(e, Error::Conversion(_)), "{e:?}"),
    }
    let utc: Timestamp =
        c.query_scalar("SELECT SYS_EXTRACT_UTC(TIMESTAMP '2020-06-01 12:00:00 Europe/Paris') FROM dual", &()).unwrap();
    assert_eq!(utc, Timestamp::new(2020, 6, 1, 10, 0, 0, 0));
    let utc: Timestamp = c
        .query_scalar(
            "SELECT CAST(TIMESTAMP '2020-06-01 12:00:00 +02:00' AS TIMESTAMP WITH LOCAL TIME ZONE) FROM dual",
            &(),
        )
        .unwrap();
    assert_eq!(utc, Timestamp::new(2020, 6, 1, 10, 0, 0, 0));
    let now = std::time::SystemTime::now();
    let got: std::time::SystemTime = c.query_scalar("SELECT :1 FROM dual", &(now,)).unwrap();
    let d = got.duration_since(now).unwrap_or_else(|e| e.duration());
    assert!(d < std::time::Duration::from_micros(1), "{d:?}");
    let iv: IntervalDs = c.query_scalar("SELECT INTERVAL '3 04:05:06.7' DAY TO SECOND FROM dual", &()).unwrap();
    assert_eq!(iv, IntervalDs { days: 3, hours: 4, minutes: 5, seconds: 6, nanoseconds: 700_000_000 });
    let iv: IntervalDs = c.query_scalar("SELECT INTERVAL '-1 02:00:00' DAY TO SECOND FROM dual", &()).unwrap();
    assert_eq!(iv, IntervalDs { days: -1, hours: -2, minutes: 0, seconds: 0, nanoseconds: 0 });
    let d: std::time::Duration = c.query_scalar("SELECT INTERVAL '90' SECOND FROM dual", &()).unwrap();
    assert_eq!(d, std::time::Duration::from_secs(90));
    let iv: IntervalYm = c.query_scalar("SELECT INTERVAL '5-3' YEAR TO MONTH FROM dual", &()).unwrap();
    assert_eq!(iv, IntervalYm { years: 5, months: 3 });
    let s: String = c.query_scalar("SELECT INTERVAL '-5-3' YEAR TO MONTH FROM dual", &()).unwrap();
    assert_eq!(s, "-05-03");
    // ROWIDs.
    let r: String = c.query_scalar("SELECT ROWID FROM dual", &()).unwrap();
    assert_eq!(r.len(), 18);
    let r2: String = c.query_scalar("SELECT ROWIDTOCHAR(ROWID) FROM dual", &()).unwrap();
    assert_eq!(r, r2);
    // Many parameters of mixed types.
    let p: [&(dyn ToSql + Sync); 6] = [&1i32, &"two", &3.5f64, &None::<String>, &Timestamp::date(2000, 1, 1), &true];
    let s: String = c
        .query_scalar("SELECT :1 || '/' || :2 || '/' || :3 || '/' || NVL(:4, 'null') || '/' || TO_CHAR(:5, 'YYYY') || '/' || :6 FROM dual", &p[..])
        .unwrap();
    assert_eq!(s, "1/two/3.5/null/2000/1");
}

#[test]
fn lobs_and_longs() {
    let mut c = conn!();
    let t = table(&mut c, "id NUMBER PRIMARY KEY, c CLOB, n NCLOB, b BLOB, v VARCHAR2(4000)");
    let big = "abcdé".repeat(50_000);
    let bytes: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    c.execute(&format!("INSERT INTO {t} (id, c, n, b, v) VALUES (1, 'small', N'ñ', HEXTORAW('00FF'), 'v')"), &())
        .unwrap();
    c.execute(&format!("INSERT INTO {t} (id) VALUES (2)"), &()).unwrap();
    c.execute(&format!("INSERT INTO {t} (id, c, b) VALUES (3, :1, :2)"), &(big.as_str(), bytes.as_slice())).unwrap();
    for _ in 0..2 {
        type LobRow = (i64, Option<String>, Option<String>, Option<Vec<u8>>, Option<String>);
        let rows: Vec<LobRow> = c.query_all(&format!("SELECT id, c, n, b, v FROM {t} ORDER BY id"), &()).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], (1, Some("small".into()), Some("ñ".into()), Some(vec![0, 255]), Some("v".into())));
        assert_eq!(rows[1], (2, None, None, None, None));
        assert_eq!(rows[2].1.as_deref(), Some(big.as_str()));
        assert_eq!(rows[2].3.as_deref(), Some(bytes.as_slice()));
    }
    let n: i64 = c.query_scalar(&format!("SELECT DBMS_LOB.GETLENGTH(c) FROM {t} WHERE id = 3"), &()).unwrap();
    assert_eq!(n, 250_000);
    drop_table(&mut c, &t);
    let t = table(&mut c, "id NUMBER, l LONG");
    c.execute(&format!("INSERT INTO {t} VALUES (1, :1)"), &("x".repeat(70_000).as_str(),)).unwrap();
    let s: String = c.query_scalar(&format!("SELECT l FROM {t}"), &()).unwrap();
    assert_eq!(s.len(), 70_000);
    drop_table(&mut c, &t);
}

#[test]
fn dml_errors_and_transactions() {
    let mut c = conn!();
    let t = table(&mut c, "id NUMBER PRIMARY KEY, name VARCHAR2(100) NOT NULL");
    assert_eq!(c.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(1i32, "a")).unwrap(), 1);
    assert_eq!(c.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(2i32, "b")).unwrap(), 1);
    assert_eq!(c.affected_rows(), 1);
    // A unique violation, then the connection carries on.
    let e = c.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(1i32, "dup")).unwrap_err();
    assert_eq!(e.code(), Some(dbio_oracle::code::UNIQUE_VIOLATION), "{e}");
    let e = c.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(3i32, None::<&str>)).unwrap_err();
    assert_eq!(e.code(), Some(dbio_oracle::code::CANNOT_INSERT_NULL), "{e}");
    let e = c.query_scalar::<i64, _>("SELECT x FROM no_such_table_dbio", &()).unwrap_err();
    assert_eq!(e.code(), Some(dbio_oracle::code::TABLE_NOT_FOUND), "{e}");
    let e = c.execute("SELEKT 1 FROM dual", &()).unwrap_err();
    assert!(e.as_db().is_some(), "{e}");
    assert_eq!(c.execute(&format!("UPDATE {t} SET name = name || '!'"), &()).unwrap(), 2);
    // Autocommitted: another session sees it.
    let mut other = conn!();
    let n: i64 = other.query_scalar(&format!("SELECT COUNT(*) FROM {t} WHERE name LIKE '%!'"), &()).unwrap();
    assert_eq!(n, 2);

    // A transaction, rolled back.
    let mut tx = c.transaction().unwrap();
    assert!(tx.in_transaction());
    tx.execute(&format!("INSERT INTO {t} VALUES (10, 'tx')"), &()).unwrap();
    let n: i64 = other.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 2);
    tx.rollback().unwrap();
    assert!(!c.in_transaction());
    let n: i64 = c.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 2);
    // Committed, with a savepoint rolled back.
    let mut tx = c.transaction().unwrap();
    tx.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(11i32, "kept")).unwrap();
    {
        let mut sp = tx.savepoint().unwrap();
        sp.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(12i32, "gone")).unwrap();
        sp.rollback().unwrap();
    }
    {
        let mut sp = tx.savepoint().unwrap();
        sp.execute(&format!("INSERT INTO {t} VALUES (:1, :2)"), &(13i32, "kept too")).unwrap();
        sp.commit().unwrap();
    }
    tx.commit().unwrap();
    let ids: Vec<(i64,)> = other.query_all(&format!("SELECT id FROM {t} ORDER BY id"), &()).unwrap();
    assert_eq!(ids, [(1,), (2,), (11,), (13,)]);
    // Dropped: rolled back.
    {
        let mut tx = c
            .transaction_with(TxOptions { isolation: Some(IsolationLevel::Serializable), ..Default::default() })
            .unwrap();
        tx.execute(&format!("DELETE FROM {t}"), &()).unwrap();
    }
    let n: i64 = c.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 4);
    let r: Result<(), Error> = c.transaction_fn(|tx| {
        tx.execute(&format!("DELETE FROM {t}"), &())?;
        Err(Error::NoRows)
    });
    assert!(r.is_err());
    let n: i64 = c.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 4);
    // Read only.
    let mut tx = c.transaction_with(TxOptions { read_only: true, ..Default::default() }).unwrap();
    let e = tx.execute(&format!("DELETE FROM {t}"), &()).unwrap_err();
    assert!(e.as_db().is_some());
    tx.rollback().unwrap();
    // PL/SQL.
    c.execute(&format!("BEGIN UPDATE {t} SET name = :1 WHERE id = :2; END;"), &("plsql", 1i32)).unwrap();
    let s: String = c.query_scalar(&format!("SELECT name FROM {t} WHERE id = 1"), &()).unwrap();
    assert_eq!(s, "plsql");
    let e = c.execute("BEGIN RAISE_APPLICATION_ERROR(-20001, 'boom'); END;", &()).unwrap_err();
    assert_eq!(e.code(), Some(20001));
    assert!(e.to_string().contains("boom"), "{e}");
    // The cached cursor of a statement whose table changed is parsed again.
    let q = format!("SELECT * FROM {t} WHERE id = :1");
    let _: (i64, String) = c.query_one(&q, &(1i32,)).unwrap();
    c.execute(&format!("ALTER TABLE {t} ADD extra NUMBER DEFAULT 7"), &()).unwrap();
    let (_, _, x): (i64, String, i64) = c.query_one(&q, &(1i32,)).unwrap();
    assert_eq!(x, 7);
    drop_table(&mut c, &t);
}

#[test]
fn logon_and_config() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    config.password("wrong");
    let e = Conn::connect_config(&config).unwrap_err();
    assert_eq!(e.code(), Some(dbio_oracle::code::INVALID_LOGON), "{e}");
    let mut config: Config = u.parse().unwrap();
    config.service("NO_SUCH_SERVICE");
    let e = Conn::connect_config(&config).unwrap_err();
    assert!(matches!(e, Error::Db(_) | Error::Protocol(_) | Error::Auth(_)), "{e:?}");
    let mut config: Config = u.parse().unwrap();
    let mut c = Conn::connect_config(config.prefetch_rows(7).statement_cache_capacity(0)).unwrap();
    let n = c.query("SELECT level FROM dual CONNECT BY level <= 100", &()).unwrap().finish().unwrap();
    assert_eq!(n, 100);
    let v: i64 = c.query_scalar("SELECT :1 FROM dual", &(5i64,)).unwrap();
    assert_eq!(v, 5);
    let v: i64 = c.query_scalar("SELECT :1 FROM dual", &(6i64,)).unwrap();
    assert_eq!(v, 6);
    let e = Conn::connect("oracle://u:p@127.0.0.1:1/x").unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e:?}");
}

#[test]
fn statement_cache_eviction() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    let mut c = Conn::connect_config(config.statement_cache_capacity(4)).unwrap();
    for round in 0..3i64 {
        for i in 0..20 {
            let v: i64 = c.query_scalar(&format!("SELECT :1 + {i} FROM dual"), &(round,)).unwrap();
            assert_eq!(v, round + i);
        }
    }
    // The server's open cursors stay few.
    let n: i64 = c
        .query_scalar(
            "SELECT COUNT(*) FROM v$open_cursor WHERE sid = SYS_CONTEXT('USERENV', 'SID') AND sql_text LIKE 'SELECT :1 + %'",
            &(),
        )
        .unwrap_or(0);
    assert!(n <= 6, "{n} cursors open");
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_oracle::pool(&u, PoolConfig { max_size: 4, ..Default::default() }).unwrap();
    std::thread::scope(|s| {
        for t in 0..8 {
            let pool = &pool;
            s.spawn(move || {
                for i in 0..20 {
                    let mut c = pool.get().unwrap();
                    let v: i64 = c.query_scalar("SELECT :1 FROM dual", &(t * 100 + i,)).unwrap();
                    assert_eq!(v, t * 100 + i);
                }
            });
        }
    });
    // A connection given back in a transaction is not lent again.
    {
        let mut c = pool.get().unwrap();
        let tx = c.transaction().unwrap();
        std::mem::forget(tx);
    }
    let c = pool.get().unwrap();
    assert!(!c.in_transaction());
}

#[test]
fn lob_query_after_its_table_changes() {
    let mut c = conn!();
    let t = table(&mut c, "id NUMBER, c CLOB");
    c.execute(&format!("INSERT INTO {t} VALUES (1, 'first')"), &()).unwrap();
    let q = format!("SELECT * FROM {t} WHERE id = :1");
    for _ in 0..2 {
        let (_, s): (i64, String) = c.query_one(&q, &(1i32,)).unwrap();
        assert_eq!(s, "first");
    }
    c.execute(&format!("ALTER TABLE {t} ADD b BLOB DEFAULT HEXTORAW('AB')"), &()).unwrap();
    for _ in 0..2 {
        let (_, s, b): (i64, String, Vec<u8>) = c.query_one(&q, &(1i32,)).unwrap();
        assert_eq!((s.as_str(), b.as_slice()), ("first", &[0xab][..]));
    }
    c.execute(&format!("ALTER TABLE {t} DROP COLUMN b"), &()).unwrap();
    let (_, s): (i64, String) = c.query_one(&q, &(1i32,)).unwrap();
    assert_eq!(s, "first");
    drop_table(&mut c, &t);
}

/// The server parses a cached statement again when its table changes in any
/// way, its statistics are gathered or the shared pool lets go of it, and
/// then sends large objects in a form the cached defines do not tell: the
/// query must run afresh rather than misread them or wait for more.
#[test]
fn cached_lob_query_parsed_again_by_the_server() {
    let Some(u) = url() else { return };
    let sep = if u.contains('?') { '&' } else { '?' };
    // Over native encryption and checksums if the server asks, and plain.
    for u in [u.clone(), format!("{u}{sep}native_encryption=rejected&native_checksum=rejected")] {
        let mut cfg: Config = u.parse().unwrap();
        cfg.io_timeout(Some(std::time::Duration::from_secs(20)));
        let mut c = Conn::connect_config(&cfg).unwrap();
        let mut other = Conn::connect(&u).unwrap();
        let log = table(&mut other, "n NUMBER");
        let t = table(&mut other, "id NUMBER, c CLOB, n NCLOB, b BLOB, v VARCHAR2(20)");
        let big = "abcdé".repeat(20_000);
        let bytes: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        type LobRow = (i64, Option<String>, Option<String>, Option<Vec<u8>>, Option<String>);
        let mut want: Vec<LobRow> = vec![
            (1, Some("small".into()), Some("ñ".into()), Some(vec![0, 255]), Some("v".into())),
            (2, None, None, None, None),
        ];
        want.extend((3..20).map(|i| (i, Some(big.clone()), None, Some(bytes.clone()), Some(format!("v{i}")))));
        for (id, cl, n, b, v) in &want {
            let sql = format!("INSERT INTO {t} VALUES (:1, :2, :3, :4, :5)");
            other.execute(&sql, &(*id, cl.as_deref(), n.as_deref(), b.as_deref(), v.as_deref())).unwrap();
        }
        // Each query is parsed again while a reply is short (one row) and
        // while it is long (megabytes, called off part-way).
        let one = format!("SELECT id, c, n, b, v FROM {t} WHERE id = :1");
        let all = format!("SELECT id, c, n, b, v FROM {t} ORDER BY id");
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {log} VALUES (1)"), &()).unwrap();
        for k in 0..3 {
            for _ in 0..2 {
                assert_eq!(tx.query_one::<LobRow, _>(&one, &(1i64,)).unwrap(), want[0]);
                assert!(tx.query_all::<LobRow, _>(&all, &()).unwrap() == want);
            }
            other.execute(&format!("ALTER TABLE {t} ADD x{k} NUMBER"), &()).unwrap();
        }
        // The transaction goes on through it all.
        assert!(tx.in_transaction());
        tx.commit().unwrap();
        let n: i64 = other.query_scalar(&format!("SELECT COUNT(*) FROM {log}"), &()).unwrap();
        assert_eq!(n, 1);
        drop(c);
        drop_table(&mut other, &t);
        drop_table(&mut other, &log);
    }
}

/// A cached query whose table was made again with a column of another type.
#[test]
fn cached_query_after_a_column_changes_type() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.io_timeout(Some(std::time::Duration::from_secs(20)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut other = conn!();
    let t = table(&mut other, "id NUMBER");
    let text = ["VARCHAR2(20)", "CLOB", "CHAR(3)", "NCLOB", "NUMBER", "LONG", "VARCHAR2(20)", "LONG", "CLOB", "NUMBER"];
    let raw = ["RAW(20)", "BLOB", "LONG RAW", "BLOB", "RAW(20)", "LONG RAW", "RAW(20)"];
    let q = format!("SELECT * FROM {t}");
    let mut make = |ty: &str, v: &str| {
        drop_table(&mut other, &t);
        other.execute(&format!("CREATE TABLE {t} (id NUMBER, a {ty}, z VARCHAR2(5))"), &()).unwrap();
        for (id, v) in [(1, v), (2, "NULL"), (3, v)] {
            other.execute(&format!("INSERT INTO {t} VALUES ({id}, {v}, 'end')"), &()).unwrap();
        }
    };
    for ty in text {
        make(ty, "'123'");
        for _ in 0..3 {
            let rows: Vec<(i64, Option<String>, String)> = c.query_all(&q, &()).unwrap();
            let v = Some("123".to_string());
            assert_eq!(rows, [(1, v.clone(), "end".into()), (2, None, "end".into()), (3, v, "end".into())], "{ty}");
        }
    }
    c.clear_statement_cache();
    for ty in raw {
        make(ty, "HEXTORAW('00FF')");
        for _ in 0..3 {
            let rows: Vec<(i64, Option<Vec<u8>>, String)> = c.query_all(&q, &()).unwrap();
            let v = Some(vec![0, 255]);
            assert_eq!(rows, [(1, v.clone(), "end".into()), (2, None, "end".into()), (3, v, "end".into())], "{ty}");
        }
    }
    drop(c);
    drop_table(&mut conn!(), &t);
}

/// Cached queries that run while a column of theirs goes and comes back. The
/// server may be parsing one again when it finds the column gone, and its
/// process crashed when the cursor left by that was run and fetched from.
#[test]
fn cached_queries_while_a_column_goes_and_comes_back() {
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    let Some(u) = url() else { return };
    let mut c = conn!();
    let t = table(&mut c, "id NUMBER, note CLOB, v VARCHAR2(40)");
    c.execute(&format!("INSERT INTO {t} VALUES (1, 'n', 'v')"), &()).unwrap();
    c.execute("ALTER SESSION SET ddl_lock_timeout = 10", &()).unwrap();
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        for k in 0..6 {
            let (u, t, done) = (&u, &t, &done);
            s.spawn(move || {
                let mut c = Conn::connect(u).unwrap();
                let q = format!("SELECT {} FROM {t} WHERE id = :1", ["id, note, v", "id, 'n' || id AS note, v"][k % 2]);
                while !done.load(Relaxed) {
                    // A change of the column, which keeps its cursor.
                    match c.execute(&format!("UPDATE {t} SET v = :1 WHERE id = :2"), &("w", k as i64 + 2)) {
                        Ok(_) | Err(Error::Db(_)) => {}
                        Err(e) => {
                            done.store(true, Relaxed);
                            panic!("update: {e}");
                        }
                    }
                    match c.query_one::<(i64, String, Option<String>), _>(&q, &(1i64,)) {
                        Ok(row) => assert_eq!(row.0, 1),
                        // The column is gone, or the table changed under
                        // the query.
                        Err(Error::Db(_)) => {}
                        Err(e) => {
                            done.store(true, Relaxed);
                            panic!("{e}");
                        }
                    }
                }
            });
        }
        for ty in ["CLOB", "VARCHAR2(40)"].into_iter().cycle().take(20) {
            if done.load(Relaxed) {
                break;
            }
            for sql in [
                format!("ALTER TABLE {t} ADD v2 {ty}"),
                format!("UPDATE {t} SET v2 = v"),
                format!("ALTER TABLE {t} DROP COLUMN v"),
                format!("ALTER TABLE {t} RENAME COLUMN v2 TO v"),
            ] {
                if let Err(e) = c.execute(&sql, &()) {
                    done.store(true, Relaxed);
                    panic!("{sql}: {e}");
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        done.store(true, Relaxed);
    });
    drop_table(&mut c, &t);
}

#[test]
fn io_timeout_bounds_a_silent_server() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.io_timeout(Some(std::time::Duration::from_millis(300)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let t = std::time::Instant::now();
    let r = c.execute("BEGIN DBMS_SESSION.SLEEP(5); END;", &());
    assert!(matches!(r, Err(Error::Io(_))), "{r:?}");
    assert!(t.elapsed() < std::time::Duration::from_secs(3));
    assert!(c.is_closed());
    assert!(matches!(c.execute("SELECT 1 FROM dual", &()), Err(Error::Closed)));
}

/// TLS to a listener that does not speak it fails with an error, within the
/// connect timeout.
#[cfg(feature = "tls")]
#[test]
fn tls_to_a_plain_listener_fails_cleanly() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.tls(dbio_oracle::Tls::Insecure).connect_timeout(std::time::Duration::from_secs(2));
    let t = std::time::Instant::now();
    let r = Conn::connect_config(&cfg);
    assert!(r.is_err());
    assert!(t.elapsed() < std::time::Duration::from_secs(5));
}

#[test]
fn out_binds() {
    use dbio_oracle::Out;
    let mut c = conn!();
    // OUT of several types, IN OUT, and IN binds between them.
    let sql = "BEGIN :1 := UPPER(:2); :3 := :3 * 2; :4 := :5 + 0.5; :6 := NULL; \
               :7 := HEXTORAW('DEADBEEF'); :8 := TIMESTAMP '2024-02-29 13:14:15.5'; :9 := RPAD('x', 5000, 'y'); END;";
    let p = (
        Out::<String>::new(),
        "abc",
        21i64,
        Out::<f64>::new(),
        1.25f64,
        Out::<String>::new(),
        Out::<Vec<u8>>::new(),
        Out::<Timestamp>::new(),
        Out::<String>::new(),
    );
    for _ in 0..3 {
        let row = c.call(sql, &p).unwrap();
        assert_eq!(row.len(), 7);
        assert_eq!(row.get::<String, _>(0).unwrap(), "ABC");
        assert_eq!(row.get::<i64, _>(1).unwrap(), 42);
        assert_eq!(row.get::<f64, _>(2).unwrap(), 1.75);
        assert!(row.is_null(3));
        assert_eq!(row.get::<Option<String>, _>(3).unwrap(), None);
        assert_eq!(row.get::<Vec<u8>, _>(4).unwrap(), vec![0xde, 0xad, 0xbe, 0xef]);
        let ts: Timestamp = row.get(5).unwrap();
        assert_eq!((ts.year, ts.month, ts.day, ts.hour, ts.minute, ts.second), (2024, 2, 29, 13, 14, 15));
        let long: String = row.get(6).unwrap();
        assert_eq!(long.len(), 5000);
        assert!(long.starts_with("xy"));
    }
    // A block with only IN binds gives an empty row; plain statements still work.
    let row = c.call("DECLARE x NUMBER; BEGIN x := :1; END;", &(1i32,)).unwrap();
    assert!(row.is_empty());
    let n: i64 = c.query_scalar("SELECT 7 FROM dual", &()).unwrap();
    assert_eq!(n, 7);
    // An error in the block is returned, and the connection goes on.
    let Err(e) = c.call("BEGIN :1 := 1 / 0; END;", &(Out::<i64>::new(),)) else { panic!("no error") };
    assert_eq!(e.code(), Some(1476));
    let row = c.call("BEGIN :1 := :1 || 'z'; END;", &("y",)).unwrap();
    assert_eq!(row.get::<&str, _>(0).unwrap(), "yz");
    // A stored procedure with OUT parameters.
    c.execute(
        "CREATE OR REPLACE PROCEDURE dbio_out_proc(a IN NUMBER, b OUT NUMBER, s IN OUT VARCHAR2) AS \
         BEGIN b := a * 10; s := s || '!'; END;",
        &(),
    )
    .unwrap();
    let row = c.call("BEGIN dbio_out_proc(:1, :2, :3); END;", &(4i32, Out::<i64>::new(), "hi")).unwrap();
    assert_eq!(row.get::<i64, _>(0).unwrap(), 40);
    assert_eq!(row.get::<&str, _>(1).unwrap(), "hi!");
    c.execute("DROP PROCEDURE dbio_out_proc", &()).unwrap();
}

#[test]
fn ref_cursors_and_implicit_results() {
    use dbio_oracle::Out;
    let mut c = conn!();
    let t = table(&mut c, "id NUMBER PRIMARY KEY, note CLOB, name VARCHAR2(20)");
    c.execute(
        &format!("INSERT INTO {t} SELECT level, TO_CLOB(RPAD('n', 3000, 'n')) || RPAD('m', 2000, 'm') || level, 'r' || level FROM dual CONNECT BY level <= 700"),
        &(),
    )
    .unwrap();
    let open =
        format!("BEGIN OPEN :1 FOR SELECT id, note, name FROM {t} WHERE id <= :2 ORDER BY id; :3 := :2 * 2; END;");
    for round in 0..3 {
        let (cur, n): (RefCursor, i64) = {
            let row = c.call(&open, &(Out::<RefCursor>::new(), 600i64, Out::<i64>::new())).unwrap();
            (row.get(0).unwrap(), row.get(1).unwrap())
        };
        assert_eq!(n, 1200);
        let mut rows = c.cursor_rows(cur).unwrap();
        assert_eq!(rows.columns().len(), 3);
        assert_eq!(rows.columns()[1].type_name(), "CLOB");
        let mut k = 0;
        while let Some(r) = rows.next().unwrap() {
            k += 1;
            let id: i64 = r.get(0).unwrap();
            let note: &str = r.get(1).unwrap();
            let name: &str = r.get(2).unwrap();
            assert_eq!(id, k);
            assert_eq!(note.len(), 5000 + id.to_string().len());
            assert_eq!(name, format!("r{id}"));
        }
        assert_eq!(k, 600, "round {round}");
        drop(rows);
        // Read once only, and only until the next statement.
        assert!(matches!(c.cursor_rows(cur), Err(Error::CursorGone)));
    }
    // Rows dropped part-way, then the connection goes on.
    let cur: RefCursor = c.call(&open, &(Out::<RefCursor>::new(), 600i64, Out::<i64>::new())).unwrap().get(0).unwrap();
    {
        let mut rows = c.cursor_rows(cur).unwrap();
        assert!(rows.next().unwrap().is_some());
    }
    assert_eq!(c.query_scalar::<i64, _>("SELECT 3 FROM dual", &()).unwrap(), 3);
    // A cursor from before the last statement is gone.
    let cur: RefCursor = c.call(&open, &(Out::<RefCursor>::new(), 1i64, Out::<i64>::new())).unwrap().get(0).unwrap();
    c.execute("BEGIN NULL; END;", &()).unwrap();
    assert!(matches!(c.cursor_rows(cur), Err(Error::CursorGone)));
    // Cursors not read are closed: far more than OPEN_CURSORS allows.
    for _ in 0..1000 {
        c.call(&open, &(Out::<RefCursor>::new(), 1i64, Out::<i64>::new())).unwrap();
    }
    // An OUT cursor the block leaves unopened.
    let e = c.call("DECLARE x NUMBER; BEGIN x := 1; END;", &()).unwrap();
    assert!(e.is_empty());
    match c.call("BEGIN IF 1 = 0 THEN OPEN :1 FOR SELECT 1 FROM dual; END IF; END;", &(Out::<RefCursor>::new(),)) {
        Ok(row) => assert_eq!(row.get::<Option<RefCursor>, _>(0).unwrap(), None),
        Err(e) => assert!(e.as_db().is_some(), "{e}"),
    }

    // Implicit results.
    let block = format!(
        "DECLARE c1 SYS_REFCURSOR; c2 SYS_REFCURSOR; BEGIN \
         OPEN c1 FOR SELECT id FROM {t} WHERE id <= 3 ORDER BY id; DBMS_SQL.RETURN_RESULT(c1); \
         OPEN c2 FOR SELECT name, id FROM {t} WHERE id BETWEEN 10 AND 11 ORDER BY id; DBMS_SQL.RETURN_RESULT(c2); END;"
    );
    for _ in 0..3 {
        c.execute(&block, &()).unwrap();
        let mut it = c.implicit_results();
        assert_eq!(it.len(), 2);
        let (a, b) = (it.next().unwrap(), it.next().unwrap());
        let ids: Vec<(i64,)> = {
            let mut v = Vec::new();
            let mut rows = c.cursor_rows(a).unwrap();
            while let Some(r) = rows.next().unwrap() {
                v.push((r.get(0).unwrap(),));
            }
            v
        };
        assert_eq!(ids, vec![(1,), (2,), (3,)]);
        let mut rows = c.cursor_rows(b).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!((r.get::<&str, _>(0).unwrap(), r.get::<i64, _>(1).unwrap()), ("r10", 10));
        let r = rows.next().unwrap().unwrap();
        assert_eq!(r.get::<i64, _>(1).unwrap(), 11);
        assert!(rows.next().unwrap().is_none());
    }
    // Implicit results not read are closed with the next statement.
    for _ in 0..1000 {
        c.execute(&block, &()).unwrap();
    }
    assert_eq!(c.query_scalar::<i64, _>(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap(), 700);
    drop_table(&mut c, &t);
}

#[test]
fn array_dml_and_batch_errors() {
    let mut c = conn!();
    let mut other = conn!();
    let t = table(&mut c, "id NUMBER PRIMARY KEY, name VARCHAR2(10), note CLOB");
    let ins = format!("INSERT INTO {t} (id, name) VALUES (:1, :2)");
    let count = |c: &mut Conn| c.query_scalar::<i64, _>(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap();

    // Many rows in one request, committed.
    let rows: Vec<(i64, String)> = (1..=5000).map(|i| (i, format!("n{i}"))).collect();
    assert_eq!(c.execute_many(&ins, &rows).unwrap(), 5000);
    assert_eq!(count(&mut other), 5000);
    let s: String = c.query_scalar(&format!("SELECT name FROM {t} WHERE id = 4321"), &()).unwrap();
    assert_eq!(s, "n4321");
    // More rows than one request carries.
    let rows: Vec<(i64, Option<&str>)> = (10_001..=80_000).map(|i| (i, None)).collect();
    assert_eq!(c.execute_many(&ins, &rows).unwrap(), 70_000);
    assert_eq!(c.execute(&format!("DELETE FROM {t} WHERE id > 10000"), &()).unwrap(), 70_000);
    // Rows whose bind types differ go in requests of their own.
    let mixed: Vec<Vec<&(dyn ToSql + Sync)>> =
        vec![vec![&6001i64, &"a"], vec![&6002i64, &Option::<i64>::None], vec![&6003i64, &"c"], vec![&6004i64, &7i64]];
    assert_eq!(c.execute_many(&ins, &mixed).unwrap(), 4);
    let s: String = c.query_scalar(&format!("SELECT name FROM {t} WHERE id = 6004"), &()).unwrap();
    assert_eq!(s, "7");
    // An UPDATE: rows affected across all rows; LONG values in rows.
    let upd = format!("UPDATE {t} SET note = :1 WHERE id = :2");
    let big = "x".repeat(40_000);
    let ups = [(big.as_str(), 1i64), ("small", 2), (big.as_str(), 99_999)];
    assert_eq!(c.execute_many(&upd, &ups).unwrap(), 2);
    let n: i64 = c.query_scalar(&format!("SELECT LENGTH(note) FROM {t} WHERE id = 1"), &()).unwrap();
    assert_eq!(n, 40_000);
    // No rows.
    assert_eq!(c.execute_many::<(i64, &str)>(&ins, &[]).unwrap(), 0);

    // Outside a transaction a failure undoes the whole call.
    let before = count(&mut c);
    let e = c.execute_many(&ins, &[(7001i64, "a"), (1, "dup"), (7002, "b")]).unwrap_err();
    assert_eq!(e.code(), Some(1));
    assert_eq!(count(&mut c), before);
    assert_eq!(count(&mut other), before);
    assert!(!c.in_transaction());
    // Even across requests of different bind types.
    let mixed: Vec<Vec<&(dyn ToSql + Sync)>> = vec![vec![&7003i64, &"a"], vec![&7004i64, &1i64], vec![&2i64, &"dup"]];
    assert!(c.execute_many(&ins, &mixed).is_err());
    assert_eq!(count(&mut other), before);
    // Inside one, the rows before the failure stay, until the rollback.
    {
        let mut tx = c.transaction().unwrap();
        let e = tx.execute_many(&ins, &[(7001i64, "a"), (1, "dup")]).unwrap_err();
        assert_eq!(e.code(), Some(1));
        let n: i64 = tx.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap();
        assert_eq!(n, before + 1);
        tx.rollback().unwrap();
    }
    assert_eq!(count(&mut c), before);

    // Batch errors: every row runs; the failures come back in order.
    let rows = [(8001i64, "a"), (2, "dup"), (8002, "b"), (8003, "much too long name"), (8004, "d")];
    for round in 0..3 {
        let base = 8000 + round * 10;
        let rows: Vec<(i64, &str)> =
            rows.iter().map(|&(id, s)| (if id > 8000 { id - 8000 + base } else { id }, s)).collect();
        let (n, errs) = c.execute_many_with_errors(&ins, &rows).unwrap();
        assert_eq!(n, 3);
        assert_eq!(errs.len(), 2);
        assert_eq!((errs[0].row, errs[0].error.code), (1, 1));
        assert_eq!((errs[1].row, errs[1].error.code), (3, 12899));
        assert!(errs[1].error.message.contains("ORA-12899"), "{}", errs[1].error.message);
    }
    assert_eq!(count(&mut other), before + 9);
    // None failing.
    let (n, errs) = c.execute_many_with_errors(&ins, &[(9001i64, "z")]).unwrap();
    assert_eq!((n, errs.len()), (1, 0));
    // A PL/SQL block, many times.
    let blk = format!("BEGIN INSERT INTO {t} (id, name) VALUES (:1, :2); END;");
    assert_eq!(c.execute_many(&blk, &[(9101i64, "p"), (9102, "q")]).unwrap(), 2);
    assert_eq!(count(&mut other), before + 12);
    // A query is refused.
    assert!(matches!(c.execute_many("SELECT :1 FROM dual", &[(1i32,)]), Err(Error::Unsupported(_))));
    // The connection goes on.
    assert_eq!(c.query_scalar::<i64, _>("SELECT 3 FROM dual", &()).unwrap(), 3);
    drop_table(&mut c, &t);
}

#[test]
fn vectors() {
    use dbio_oracle::{Vector, VectorRef};
    let mut c = conn!();
    if c.server_version().0 < 23 {
        return;
    }
    let t = table(
        &mut c,
        "id NUMBER, v VECTOR(3, FLOAT32), w VECTOR(*, INT8), d VECTOR(*, FLOAT64), big VECTOR(*, FLOAT32)",
    );
    let ins = format!("INSERT INTO {t} VALUES (:1, :2, :3, :4, :5)");
    let big: Vec<f32> = (0..2000).map(|i| i as f32 * 0.5).collect();
    c.execute(
        &ins,
        &(1i32, Vector([1.5f32, 2.0, -3.25]), Vector(vec![1i8, -2, 127]), Vector(&[1e100f64, 0.1][..]), Vector(&big)),
    )
    .unwrap();
    c.execute(
        &ins,
        &(2i32, None::<Vector<[f32; 3]>>, None::<Vector<Vec<i8>>>, None::<Vector<Vec<f64>>>, None::<Vector>),
    )
    .unwrap();
    // A wrong number of dimensions is the server's error.
    assert!(
        c.execute(&ins, &(3i32, Vector([1f32]), None::<Vector>, None::<Vector>, None::<Vector>))
            .unwrap_err()
            .as_db()
            .is_some()
    );
    assert!(
        c.execute(&ins, &(3i32, Vector([f32::NAN, 1., 2.]), None::<Vector>, None::<Vector>, None::<Vector>)).is_err()
    );
    let q = format!("SELECT v, w, d, big FROM {t} ORDER BY id");
    for _ in 0..3 {
        let mut rows = c.query(&q, &()).unwrap();
        assert_eq!(rows.columns()[0].type_name(), "VECTOR");
        let r = rows.next().unwrap().unwrap();
        assert_eq!(r.get::<Vector, _>(0).unwrap(), Vector(vec![1.5, 2.0, -3.25]));
        assert_eq!(r.get::<Vector<Vec<i8>>, _>(1).unwrap().0, vec![1, -2, 127]);
        assert_eq!(r.get::<Vector<Vec<f64>>, _>(2).unwrap().0, vec![1e100, 0.1]);
        let b: VectorRef<'_> = r.get(3).unwrap();
        assert_eq!(b.len(), 2000);
        assert!(b.iter::<f32>().eq(big.iter().copied()));
        let text: &str = r.get(0).unwrap();
        assert!(text.starts_with('['), "{text}");
        let r = rows.next().unwrap().unwrap();
        assert!(r.is_null(0));
        assert_eq!(r.get::<Option<Vector>, _>(0).unwrap(), None);
        assert!(rows.next().unwrap().is_none());
    }
    // Similarity search, with the vector as a bind.
    let id: i64 = c
        .query_scalar(
            &format!("SELECT id FROM {t} WHERE v IS NOT NULL ORDER BY VECTOR_DISTANCE(v, TO_VECTOR(:1), COSINE) FETCH FIRST 1 ROWS ONLY"),
            &(Vector([1.5f32, 2.0, -3.0]),),
        )
        .unwrap();
    assert_eq!(id, 1);
    drop_table(&mut c, &t);
}

#[test]
fn native_json() {
    let mut c = conn!();
    if c.server_version().0 < 21 {
        return;
    }
    let t = table(&mut c, "id NUMBER, doc JSON");
    let ins = format!("INSERT INTO {t} VALUES (:1, :2)");
    let docs = [
        r#"{"a":1,"b":[true,null,"xé",false],"c":{"d":1.5,"e":-12345678901234567890.123}}"#,
        "[]",
        "{}",
        "42",
        "\"str\"",
        r#"{"z":"q\"uote\\\n\t\u0001"}"#,
    ];
    for (i, d) in docs.iter().enumerate() {
        c.execute(&ins, &(i as i64, *d)).unwrap();
    }
    // Large: more than one chunk, many field names (two-byte ids), deep.
    let mut big = String::from("{");
    for i in 0..3000 {
        if i > 0 {
            big.push(',');
        }
        big.push_str(&format!("\"field_{i}\":[{i},\"value {i} {}\"]", "x".repeat(i % 50)));
    }
    big.push('}');
    c.execute(&ins, &(100i64, big.as_str())).unwrap();
    let deep = format!("{}1{}", "[".repeat(200), "]".repeat(200));
    c.execute(&ins, &(101i64, deep.as_str())).unwrap();
    c.execute(&ins, &(102i64, None::<&str>)).unwrap();
    let q = format!("SELECT id, doc, JSON_SERIALIZE(doc RETURNING CLOB) FROM {t} ORDER BY id");
    for _ in 0..2 {
        let mut rows = c.query(&q, &()).unwrap();
        assert_eq!(rows.columns()[1].type_name(), "JSON");
        let mut n = 0;
        while let Some(r) = rows.next().unwrap() {
            n += 1;
            let id: i64 = r.get(0).unwrap();
            let ours: Option<&str> = r.get(1).unwrap();
            let theirs: Option<String> = r.get(2).unwrap();
            assert_eq!(ours, theirs.as_deref(), "document {id}");
        }
        assert_eq!(n, docs.len() + 3);
    }
    // Scalars of every type, through a query of its own.
    let s: String = c
        .query_scalar(
            "SELECT JSON_OBJECT('d' VALUE DATE '2024-02-29', 't' VALUE TIMESTAMP '2024-02-29 13:14:15.25', \
             'b' VALUE HEXTORAW('DEAD'), 'f' VALUE TO_BINARY_DOUBLE(1.5), 'g' VALUE TO_BINARY_FLOAT(2.5), \
             'tz' VALUE TIMESTAMP '2024-02-29 13:14:15 +05:30', 'ym' VALUE INTERVAL '1-2' YEAR TO MONTH, \
             'ds' VALUE INTERVAL '3 04:05:06.5' DAY TO SECOND RETURNING JSON) FROM dual",
            &(),
        )
        .unwrap();
    assert_eq!(
        s,
        r#"{"d":"2024-02-29T00:00:00","t":"2024-02-29T13:14:15.25","b":"DEAD","f":1.5,"g":2.5,"tz":"2024-02-29T13:14:15+05:30","ym":"P1Y2M","ds":"P3DT4H5M6.5S"}"#
    );
    // Through a REF CURSOR too.
    let cur: dbio_oracle::RefCursor = c
        .call(
            &format!("BEGIN OPEN :1 FOR SELECT doc FROM {t} WHERE id = 0; END;"),
            &(dbio_oracle::Out::<dbio_oracle::RefCursor>::new(),),
        )
        .unwrap()
        .get(0)
        .unwrap();
    let mut rows = c.cursor_rows(cur).unwrap();
    assert_eq!(rows.next().unwrap().unwrap().get::<&str, _>(0).unwrap(), docs[0]);
    drop(rows);
    drop_table(&mut c, &t);
}

#[test]
fn lob_streaming() {
    let mut c = conn!();
    let t = table(&mut c, "id NUMBER, b BLOB, t CLOB, n NCLOB");
    c.execute(&format!("INSERT INTO {t} VALUES (1, HEXTORAW('0102030405'), 'héllo wörld €', N'ñandú €')"), &())
        .unwrap();
    c.execute(&format!("INSERT INTO {t} VALUES (2, EMPTY_BLOB(), EMPTY_CLOB(), EMPTY_CLOB())"), &()).unwrap();
    c.execute(&format!("INSERT INTO {t} VALUES (3, NULL, NULL, NULL)"), &()).unwrap();

    // Reads: whole, part, past the end.
    let mut out = Vec::new();
    {
        let mut lob = c.lob(&format!("SELECT b FROM {t} WHERE id = 1"), &()).unwrap().unwrap();
        assert_eq!(lob.len().unwrap(), 5);
        assert!(lob.chunk_size().unwrap() > 0);
        assert_eq!(lob.read(0, 100, &mut out).unwrap(), 5);
        assert_eq!(out, [1, 2, 3, 4, 5]);
        out.clear();
        assert_eq!(lob.read(1, 3, &mut out).unwrap(), 3);
        assert_eq!(out, [2, 3, 4]);
        out.clear();
        assert_eq!(lob.read(100, 3, &mut out).unwrap(), 0);
        assert!(out.is_empty());
        assert_eq!(lob.read(0, 0, &mut out).unwrap(), 0);
    }
    for (col, want) in [("t", "héllo wörld €"), ("n", "ñandú €")] {
        let mut lob = c.lob(&format!("SELECT {col} FROM {t} WHERE id = 1"), &()).unwrap().unwrap();
        assert_eq!(lob.len().unwrap(), want.chars().count() as u64, "{col}");
        out.clear();
        lob.read(0, 1000, &mut out).unwrap();
        assert_eq!(std::str::from_utf8(&out).unwrap(), want, "{col}");
        out.clear();
        assert_eq!(lob.read(1, 3, &mut out).unwrap(), 3, "{col}");
        let part: String = want.chars().skip(1).take(3).collect();
        assert_eq!(std::str::from_utf8(&out).unwrap(), part, "{col}");
    }
    // Empty and NULL LOBs, no row, a column that is not a LOB.
    {
        let mut lob = c.lob(&format!("SELECT t FROM {t} WHERE id = 2"), &()).unwrap().unwrap();
        assert_eq!(lob.len().unwrap(), 0);
        out.clear();
        assert_eq!(lob.read(0, 10, &mut out).unwrap(), 0);
    }
    assert!(c.lob(&format!("SELECT b FROM {t} WHERE id = 3"), &()).unwrap().is_none());
    assert!(c.lob(&format!("SELECT b FROM {t} WHERE id = 99"), &()).unwrap().is_none());
    assert!(matches!(c.lob(&format!("SELECT id FROM {t}"), &()), Err(Error::Unsupported(_))));
    // The connection is fine after.
    assert_eq!(c.query_scalar::<i64, _>(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap(), 3);

    // Writes in pieces larger than one packet, then trims.
    let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let text = "ünïcode € ".repeat(9000);
    let nchars = text.chars().count() as u64;
    {
        let mut tx = c.transaction().unwrap();
        {
            let mut lob = tx.lob(&format!("SELECT b FROM {t} WHERE id = 2 FOR UPDATE"), &()).unwrap().unwrap();
            let chunk = lob.chunk_size().unwrap() as usize * 4;
            for (i, part) in big.chunks(chunk).enumerate() {
                lob.write((i * chunk) as u64, part).unwrap();
            }
            assert_eq!(lob.len().unwrap(), big.len() as u64);
        }
        for col in ["t", "n"] {
            let mut lob = tx.lob(&format!("SELECT {col} FROM {t} WHERE id = 2 FOR UPDATE"), &()).unwrap().unwrap();
            lob.write_str(0, &text).unwrap();
            lob.write_str(nchars, "end").unwrap();
            assert_eq!(lob.len().unwrap(), nchars + 3, "{col}");
            lob.trim(nchars).unwrap();
            assert_eq!(lob.len().unwrap(), nchars, "{col}");
        }
        tx.commit().unwrap();
    }
    // Read back in pieces, and as whole values.
    {
        let mut lob = c.lob(&format!("SELECT b FROM {t} WHERE id = 2"), &()).unwrap().unwrap();
        out.clear();
        let mut off = 0;
        loop {
            let n = lob.read(off, 65_536, &mut out).unwrap();
            if n == 0 {
                break;
            }
            off += n;
        }
        assert!(out == big);
    }
    for col in ["t", "n"] {
        let mut lob = c.lob(&format!("SELECT {col} FROM {t} WHERE id = 2"), &()).unwrap().unwrap();
        out.clear();
        let mut off = 0;
        loop {
            let n = lob.read(off, 7_000, &mut out).unwrap();
            if n == 0 {
                break;
            }
            off += n;
        }
        assert!(std::str::from_utf8(&out).unwrap() == text, "{col}");
        let whole: String = c.query_scalar(&format!("SELECT {col} FROM {t} WHERE id = 2"), &()).unwrap();
        assert!(whole == text, "{col}");
    }
    let whole: Vec<u8> = c.query_scalar(&format!("SELECT b FROM {t} WHERE id = 2"), &()).unwrap();
    assert!(whole == big);
    // A write without the row locked fails, and the connection goes on.
    {
        let mut lob = c.lob(&format!("SELECT b FROM {t} WHERE id = 1"), &()).unwrap().unwrap();
        assert!(matches!(lob.write(0, b"x"), Err(Error::Db(_))));
    }
    assert_eq!(c.query_scalar::<i64, _>("SELECT 7 FROM dual", &()).unwrap(), 7);
    drop_table(&mut c, &t);
}
