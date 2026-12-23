//! Tests against a running Trino. They are skipped unless TRINO_URL is set,
//! e.g. `http://dbio@127.0.0.1:8080/memory/default`.

use dbio_trino::{
    Config, Conn, Date, Decimal, Error, Json, PoolConfig, QueryState, Timestamp, TimestampTz, ToSql, Value,
};

fn url() -> Option<String> {
    std::env::var("TRINO_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Option<Conn> {
    let u = url().or_else(|| {
        eprintln!("TRINO_URL not set; skipping");
        None
    })?;
    Some(Conn::connect(&u).unwrap())
}

/// A table name of the test's own.
fn table(name: &str) -> String {
    format!("dbio_{name}_{}", std::process::id())
}

#[test]
fn connects_and_pings() {
    let Some(mut c) = conn() else { return };
    c.ping().unwrap();
    let v = c.server_version().unwrap();
    assert!(v.chars().next().is_some_and(|c| c.is_ascii_digit()), "{v}");
    let one: i32 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
    assert!(!c.query_id().is_empty());
    assert!(c.check_conn());
    c.close().unwrap();
}

#[test]
fn reads_every_type() {
    let Some(mut c) = conn() else { return };
    let mut rows = c
        .query(
            "SELECT true, TINYINT '-5', SMALLINT '300', 70000, BIGINT '9223372036854775807', REAL '1.5', \
             DOUBLE '2.25', DECIMAL '12345678901234567890.123', 'tab\there \"q\" é', X'00ff', \
             DATE '2024-02-29', TIMESTAMP '2024-01-02 03:04:05.123456789', \
             TIMESTAMP '2001-08-22 03:04:05.321 America/Los_Angeles', ARRAY[1, 2], MAP(ARRAY['a'], ARRAY[1]), \
             CAST(ROW(1, 'x') AS ROW(a INTEGER, b VARCHAR)), nan(), infinity(), NULL, JSON '{\"k\":[1]}', \
             UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59'",
            &(),
        )
        .unwrap();
    let names: Vec<&str> = rows.columns().iter().map(|c| c.type_name()).collect();
    assert_eq!(names[0], "boolean");
    assert_eq!(names[7], "decimal(23, 3)");
    let r = rows.next().unwrap().unwrap();
    assert!(r.get::<bool, _>(0).unwrap());
    assert_eq!(r.get::<i8, _>(1).unwrap(), -5);
    assert_eq!(r.get::<i16, _>(2).unwrap(), 300);
    assert_eq!(r.get::<i32, _>(3).unwrap(), 70000);
    assert_eq!(r.get::<i64, _>(4).unwrap(), i64::MAX);
    assert_eq!(r.get::<f32, _>(5).unwrap(), 1.5);
    assert_eq!(r.get::<f64, _>(6).unwrap(), 2.25);
    assert_eq!(r.get::<&str, _>(7).unwrap(), "12345678901234567890.123");
    assert_eq!(r.get::<&str, _>(8).unwrap(), "tab\there \"q\" é");
    assert_eq!(r.get::<&[u8], _>(9).unwrap(), [0, 255]);
    assert_eq!(r.get::<Date, _>(10).unwrap(), Date::new(2024, 2, 29).unwrap());
    let t: Timestamp = r.get(11).unwrap();
    assert_eq!((t.second, t.nanosecond), (5, 123_456_789));
    let tz: TimestampTz = r.get(12).unwrap();
    assert_eq!((tz.timestamp.hour, tz.zone), (3, "America/Los_Angeles"));
    assert_eq!(r.value(13).unwrap(), Value::Json("[1,2]"));
    assert_eq!(r.get::<&str, _>(14).unwrap(), "{\"a\":1}");
    assert_eq!(r.value(15).unwrap(), Value::Json("[1,\"x\"]"));
    assert!(r.get::<f64, _>(16).unwrap().is_nan());
    assert_eq!(r.get::<f64, _>(17).unwrap(), f64::INFINITY);
    assert!(r.is_null(18));
    assert_eq!(r.get::<Option<i32>, _>(18).unwrap(), None);
    assert_eq!(r.get::<&str, _>(19).unwrap(), "{\"k\":[1]}");
    assert_eq!(r.get::<&str, _>(20).unwrap(), "12151fd2-7586-11e9-8f9e-2a86e4085a59");
    assert!(r.get::<i32, _>(8).is_err());
    assert!(r.get::<i32, _>("nope").is_err());
    assert!(rows.next().unwrap().is_none());
}

#[test]
fn binds_parameters() {
    let Some(mut c) = conn() else { return };
    let (a, b, s, d): (i64, f64, String, String) = c
        .query_one("SELECT ? + 1, ? * 2, ?, CAST(? AS VARCHAR)", &(41i64, 1.25f64, "it's", Decimal("-12.50")))
        .unwrap();
    assert_eq!((a, b, s.as_str(), d.as_str()), (42, 2.5, "it's", "-12.50"));
    let n: Option<i32> = c.query_scalar("SELECT ?", &(None::<i32>,)).unwrap();
    assert_eq!(n, None);
    let v: i64 = c.query_scalar("SELECT ?", &(i64::MIN,)).unwrap();
    assert_eq!(v, i64::MIN);
    let bytes: Vec<u8> = c.query_scalar("SELECT ?", &(&[1u8, 2, 3][..],)).unwrap();
    assert_eq!(bytes, [1, 2, 3]);
    let d: Date = c.query_scalar("SELECT ?", &(Date::new(2020, 1, 31).unwrap(),)).unwrap();
    assert_eq!(d.day, 31);
    let params: [&(dyn ToSql + Sync); 2] = [&1i32, &"two"];
    let (x, y): (i32, String) = c.query_one("SELECT ?, ?", &params).unwrap();
    assert_eq!((x, y.as_str()), (1, "two"));
    // A placeholder inside a string is not one.
    let q: String = c.query_scalar("SELECT '?' || ?", &("!",)).unwrap();
    assert_eq!(q, "?!");
}

#[test]
fn writes_and_reads_a_table() {
    let Some(mut c) = conn() else { return };
    let t = table("rw");
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    assert_eq!(c.execute(&format!("CREATE TABLE {t} (id INTEGER, name VARCHAR, amount DOUBLE)"), &()).unwrap(), None);
    assert_eq!(c.update_type(), "CREATE TABLE");
    let n = c.execute(&format!("INSERT INTO {t} VALUES (?, ?, ?), (2, 'b', NULL)"), &(1, "a", 1.5)).unwrap();
    assert_eq!(n, Some(2));
    let all: Vec<(i32, String, Option<f64>)> = c.query_all(&format!("SELECT * FROM {t} ORDER BY id"), &()).unwrap();
    assert_eq!(all, [(1, "a".into(), Some(1.5)), (2, "b".into(), None)]);
    let mut seen = 0;
    let n = c
        .for_each(&format!("SELECT name FROM {t}"), &(), |r| {
            seen += r.get::<&str, _>("name")?.len();
            Ok(())
        })
        .unwrap();
    assert_eq!((n, seen), (2, 2));
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn rows_span_pages_and_drops_cancel() {
    let Some(mut c) = conn() else { return };
    let mut rows = c
        .query(
            "SELECT x, 'row ' || CAST(x AS VARCHAR) FROM (SELECT a * 1000 + b AS x \
             FROM UNNEST(sequence(0, 199)) AS s(a) CROSS JOIN UNNEST(sequence(1, 1000)) AS t(b))",
            &(),
        )
        .unwrap();
    let mut n = 0i64;
    let mut sum = 0i64;
    while let Some(r) = rows.next().unwrap() {
        sum += r.get::<i64, _>(0).unwrap();
        n += 1;
    }
    assert_eq!((n, sum), (200_000, 200_000 * 200_001 / 2));
    // Dropped part-way: cancelled, and the client goes on.
    let mut rows = c
        .query("SELECT a FROM UNNEST(sequence(0, 9999)) AS s(a) CROSS JOIN UNNEST(sequence(1, 1000)) AS t(b)", &())
        .unwrap();
    assert!(rows.next().unwrap().is_some());
    let id = rows.query_id().to_owned();
    let v: i32 = c.query_scalar("SELECT 7", &()).unwrap();
    assert_eq!(v, 7);
    let (state, code): (String, Option<String>) = c
        .query_one("SELECT state, error_code FROM system.runtime.queries WHERE query_id = ?", &(id.as_str(),))
        .unwrap();
    assert_eq!((state.as_str(), code.as_deref()), ("FAILED", Some("USER_CANCELED")));
}

#[test]
fn errors_keep_the_client() {
    let Some(mut c) = conn() else { return };
    let e = c.query("SELECT * FROM no_such_table_here", &()).err().unwrap();
    assert_eq!(e.name(), Some("TABLE_NOT_FOUND"));
    let db = e.as_db().unwrap();
    assert_eq!((db.line, db.error_type.as_str()), (1, "USER_ERROR"));
    assert!(!e.is_fatal());
    let e = c.query_scalar::<i32, _>("SELECT 1/0", &()).err().unwrap();
    assert_eq!(e.name(), Some("DIVISION_BY_ZERO"));
    let e = c.query_scalar::<i32, _>("SELEC 1", &()).err().unwrap();
    assert_eq!(e.name(), Some("SYNTAX_ERROR"));
    assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 WHERE false", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_opt::<(i32,), _>("SELECT * FROM (VALUES 1, 2)", &()), Err(Error::TooManyRows)));
    assert!(c.query_one::<(i32,), _>("SELECT ?", &(1, 2)).is_err());
    let v: i32 = c.query_scalar("SELECT 3", &()).unwrap();
    assert_eq!(v, 3);
}

#[test]
fn sessions_follow_the_coordinator() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    config.session("query_max_run_time", "1h");
    let mut c = Conn::connect_config(&config).unwrap();
    assert_eq!(c.session_property("query_max_run_time"), Some("1h"));
    c.execute("USE system.runtime", &()).unwrap();
    assert_eq!((c.catalog(), c.schema()), ("system", "runtime"));
    let n: i64 = c.query_scalar("SELECT count(*) FROM nodes", &()).unwrap();
    assert!(n >= 1);
    c.execute("SET SESSION join_distribution_type = 'BROADCAST'", &()).unwrap();
    assert_eq!(c.session_property("join_distribution_type"), Some("BROADCAST"));
    let v: String =
        c.query_scalar("SELECT value FROM (SHOW SESSION LIKE 'join_distribution_type')", &()).unwrap_or_default();
    let _ = v;
    c.execute("PREPARE dbio_p FROM SELECT ? * 2", &()).unwrap();
    let x: i32 = c.query_scalar("EXECUTE dbio_p USING 21", &()).unwrap();
    assert_eq!(x, 42);
    c.execute("DEALLOCATE PREPARE dbio_p", &()).unwrap();
    assert!(c.query_scalar::<i32, _>("EXECUTE dbio_p USING 21", &()).is_err());
    c.execute("START TRANSACTION", &()).unwrap();
    let one: i32 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
    c.execute("COMMIT", &()).unwrap();
}

#[test]
fn pools() {
    let Some(u) = url() else { return };
    let pool = dbio_trino::pool(&u, PoolConfig::default()).unwrap();
    for i in 0..5i64 {
        let mut c = pool.get().unwrap();
        let v: i64 = c.query_scalar("SELECT ?", &(i,)).unwrap();
        assert_eq!(v, i);
    }
}

#[test]
fn closed_clients_say_so() {
    let Some(u) = url() else { return };
    let c = Conn::connect(&u).unwrap();
    c.close().unwrap();
    let mut config: Config = u.parse().unwrap();
    config.host("127.0.0.1", 1).connect_timeout(Some(std::time::Duration::from_secs(2)));
    assert!(Conn::connect_config(&config).is_err());
}

#[test]
fn reports_progress_and_stats() {
    let Some(mut c) = conn() else { return };
    let mut seen = 0;
    let mut last = QueryState::Queued;
    c.execute_with("SELECT count(*) FROM UNNEST(sequence(1, 9000))", &(), |s| {
        seen += 1;
        last = s.state;
    })
    .unwrap();
    assert!(seen >= 1);
    assert_eq!(last, QueryState::Finished);
    let s = c.stats();
    assert_eq!(s.state, QueryState::Finished);
    assert!(s.elapsed_time_ms > 0 || s.wall_time_ms > 0 || s.completed_splits > 0, "{s:?}");
    assert!(s.completed_splits <= s.total_splits, "{s:?}");

    let mut rows = c.query("SELECT x FROM UNNEST(sequence(1, 3)) AS t(x)", &()).unwrap();
    let mut n = 0;
    while rows.next().unwrap().is_some() {
        n += 1;
    }
    assert_eq!(n, 3);
    assert_eq!(rows.stats().state, QueryState::Finished);
    assert!(rows.stats().processed_rows >= 3 || rows.stats().completed_splits > 0, "{:?}", rows.stats());
}

#[test]
fn reads_arrays_maps_and_rows_as_json() {
    let Some(mut c) = conn() else { return };
    let mut rows = c
        .query(
            "SELECT ARRAY[1, 2], MAP(ARRAY['a'], ARRAY[1.5]), CAST(ROW(1, 'x') AS ROW(a INTEGER, b VARCHAR)), \
             ARRAY[ARRAY['p\"q'], NULL], 7",
            &(),
        )
        .unwrap();
    let r = rows.next().unwrap().unwrap();
    let a: Json = r.get(0).unwrap();
    assert!(a.is_array());
    let xs: Vec<i64> = a.iter().filter_map(|v| v.as_i64()).collect();
    assert_eq!(xs, [1, 2]);
    let m: Json = r.get(1).unwrap();
    assert!(m.is_object());
    let v = m.get("a").unwrap();
    // A decimal comes as a string.
    assert!(v.as_str().as_deref() == Some("1.5") || v.as_f64() == Some(1.5), "{}", v.raw());
    let row: Json = r.get(2).unwrap();
    assert_eq!(row.at(0).and_then(|v| v.as_i64()), Some(1));
    assert_eq!(row.at(1).and_then(|v| v.as_str()).as_deref(), Some("x"));
    let nested: Json = r.get(3).unwrap();
    assert_eq!(nested.at(0).and_then(|v| v.at(0)).and_then(|v| v.as_str()).as_deref(), Some("p\"q"));
    assert!(nested.at(1).unwrap().is_null());
    assert!(r.get::<Json, _>(4).is_err());
}

#[test]
fn spooling_falls_back_when_the_coordinator_has_none() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.spooling(true);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut rows = c.query("SELECT x FROM UNNEST(sequence(1, 5000)) AS t(x)", &()).unwrap();
    let mut sum = 0i64;
    while let Some(r) = rows.next().unwrap() {
        sum += r.get::<i64, _>(0).unwrap();
    }
    assert_eq!(sum, 5000 * 5001 / 2);
}

/// A coordinator with spooling set up (TRINO_SPOOL_URL, skipped without):
/// every encoding, segments inline and in storage, compressed and not.
#[test]
fn spooled_segments_in_every_encoding() {
    let Some(u) = std::env::var("TRINO_SPOOL_URL").ok().filter(|u| !u.is_empty()) else { return };
    let mut want = None;
    for enc in ["json", "json+zstd", "json+lz4", "true"] {
        let mut cfg: Config = u.parse().unwrap();
        if enc == "true" {
            cfg.spooling(true);
        } else {
            cfg.spooling_encoding(enc).unwrap();
        }
        let mut c = Conn::connect_config(&cfg).unwrap();
        // 60175 rows: inline segments first, then ones in storage.
        let (mut n, mut sum, mut text) = (0u64, 0i64, 0usize);
        {
            let sql = "SELECT orderkey, linenumber, comment FROM tpch.tiny.lineitem ORDER BY orderkey, linenumber";
            let mut rows = c.query(sql, &()).unwrap();
            while let Some(r) = rows.next().unwrap() {
                n += 1;
                sum += r.get::<i64, _>(0).unwrap() * 10 + r.get::<i64, _>(1).unwrap();
                text += r.get::<&str, _>(2).unwrap().len();
            }
        }
        let got = (n, sum, text);
        assert_eq!(n, 60175, "{enc}");
        assert_eq!(*want.get_or_insert(got), got, "{enc}");
        // A small result after a large one, on the same connection.
        assert_eq!(c.query_scalar::<i64, _>("SELECT 41 + 1", &()).unwrap(), 42);
    }
}

#[test]
fn poll_stream() {
    use dbio_trino::{Op, PollOptions};
    use std::time::Duration;
    let Some(mut c) = conn() else { return };
    let t = table("poll");
    c.execute(&format!("CREATE TABLE {t} (ts timestamp(3), k varchar, gone boolean)"), &()).unwrap();
    let ts = |i: i64| format!("2024-01-01 00:00:{:02}.000", i / 2);
    let mut values = String::new();
    for i in 0..8i64 {
        if i > 0 {
            values.push_str(", ");
        }
        values.push_str(&format!("(TIMESTAMP '{}', 'k{i}', {})", ts(i), i == 5));
    }
    c.execute(&format!("INSERT INTO {t} VALUES {values}"), &()).unwrap();
    let mut o = PollOptions::new(&t, "ts");
    o.tiebreak("k").deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut last = None;
    for i in 0..8i64 {
        let ch = s.next().unwrap();
        assert_eq!(ch.table().table, t);
        assert_eq!(ch.op(), if i == 5 { Op::Delete } else { Op::Insert });
        assert_eq!(ch.get::<&str, _>("k").unwrap(), format!("k{i}"));
        let mut text = String::new();
        ch.write_position(&mut text).unwrap();
        assert_eq!(text, format!("[\"{}\",\"k{i}\"]", ts(i)));
        assert_eq!(ch.position().to_string(), text);
        last = Some(ch.position());
    }
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    s.conn().execute(&format!("INSERT INTO {t} VALUES (TIMESTAMP '2024-01-02 00:00:00', 'k9', false)"), &()).unwrap();
    let ch = s.next_timeout(Duration::from_secs(10)).unwrap().unwrap();
    assert_eq!(ch.position().to_string(), "[\"2024-01-02 00:00:00.000\",\"k9\"]");
    let c = s.into_conn();

    // Resumes after a saved position, with the columns asked for.
    let mut o = PollOptions::new(&t, "ts");
    o.tiebreak("k").columns(&["k"]).after(last.unwrap()).replacing().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let ch = s.next().unwrap();
    assert_eq!(ch.op(), Op::Replace);
    assert_eq!(ch.columns().len(), 2);
    assert_eq!(ch.get::<&str, _>("k").unwrap(), "k9");
    let c = s.into_conn();

    // From now, with a unique cursor and a filter.
    let mut o = PollOptions::new(&t, "ts");
    o.filter("k <> 'k11'").interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    s.conn()
        .execute(
            &format!(
                "INSERT INTO {t} VALUES (TIMESTAMP '2024-01-03 00:00:00', 'k10', false), \
                 (TIMESTAMP '2024-01-04 00:00:00', 'k11', false)"
            ),
            &(),
        )
        .unwrap();
    assert_eq!(s.next().unwrap().get::<&str, _>("k").unwrap(), "k10");
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s.into_conn();
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    assert!(matches!(c.poll_stream(&PollOptions::new("", "ts")), Err(Error::Usage(_))));
}
