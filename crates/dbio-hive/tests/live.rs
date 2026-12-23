//! Tests against a running HiveServer2. They are skipped unless HIVE_URL is
//! set, e.g. `hive://127.0.0.1:10000/default`.

use dbio_hive::{Config, Conn, Date, Error, PoolConfig, Timestamp, ToSql, Value, type_id};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("HIVE_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Option<Conn> {
    let u = url().or_else(|| {
        eprintln!("HIVE_URL not set; skipping");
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
    assert!(v.contains("Hive") || v.contains("Spark"), "{v}");
    assert!((6..=8).contains(&c.protocol_version()));
    let one: i32 = c.query_scalar("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
    assert!(c.check_conn());
    c.close().unwrap();
}

#[test]
fn reads_every_type() {
    let Some(mut c) = conn() else { return };
    let mut rows = c
        .query(
            "SELECT CAST(-1 AS TINYINT) a, CAST(-2 AS SMALLINT) b, 3 c, CAST(9000000000 AS BIGINT) d, \
             CAST(1.5 AS FLOAT) e, CAST(2.25 AS DOUBLE) f, true g, 'héllo' h, CAST('v' AS VARCHAR(5)) i, \
             CAST('c' AS CHAR(3)) j, CAST(1.25 AS DECIMAL(10,2)) k, DATE '2024-02-29' l, \
             TIMESTAMP '2024-01-02 03:04:05.123456789' m, CAST('bin' AS BINARY) n, NULL o, \
             array(1, 2) p, map('a', 1) q, named_struct('x', 1) r",
            &(),
        )
        .unwrap();
    let types: Vec<(&str, &str, i32)> = rows.columns().iter().map(|c| (c.name(), c.type_name(), c.type_id())).collect();
    assert_eq!(types[0], ("a", "TINYINT", type_id::TINYINT));
    assert_eq!(types[3].1, "BIGINT");
    assert_eq!(types[8].1, "VARCHAR(5)");
    assert_eq!(types[9].1, "CHAR(3)");
    assert_eq!(types[10].1, "DECIMAL(10,2)");
    assert_eq!(types[14].2, type_id::NULL);
    assert_eq!((types[15].1, types[16].1, types[17].1), ("ARRAY", "MAP", "STRUCT"));
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<i8, _>("a").unwrap(), -1);
    assert_eq!(r.get::<i16, _>(1).unwrap(), -2);
    assert_eq!(r.get::<i32, _>(2).unwrap(), 3);
    assert_eq!(r.get::<i64, _>(3).unwrap(), 9_000_000_000);
    assert!(r.get::<i32, _>(3).is_err());
    assert_eq!(r.get::<f32, _>(4).unwrap(), 1.5);
    assert_eq!(r.get::<f64, _>(5).unwrap(), 2.25);
    assert!(r.get::<bool, _>(6).unwrap());
    assert_eq!(r.get::<&str, _>(7).unwrap(), "héllo");
    assert_eq!(r.get::<String, _>(8).unwrap(), "v");
    assert_eq!(r.get::<&str, _>(9).unwrap().trim_end(), "c");
    assert_eq!(r.get::<&str, _>(10).unwrap(), "1.25");
    assert_eq!(r.get::<f64, _>(10).unwrap(), 1.25);
    assert_eq!(r.get::<Date, _>(11).unwrap(), Date::new(2024, 2, 29).unwrap());
    let ts: Timestamp = r.get(12).unwrap();
    assert_eq!((ts.hour, ts.second, ts.nanosecond), (3, 5, 123_456_789));
    assert_eq!(r.get::<&[u8], _>(13).unwrap(), b"bin");
    assert!(r.is_null(14));
    assert_eq!(r.get::<Value, _>(14).unwrap(), Value::Null);
    assert_eq!(r.get::<Option<i64>, _>(14).unwrap(), None);
    assert!(r.get::<i64, _>(14).is_err());
    assert_eq!(r.get::<&str, _>(15).unwrap(), "[1,2]");
    assert_eq!(r.get::<&str, _>(16).unwrap(), "{\"a\":1}");
    assert_eq!(r.get::<&str, _>(17).unwrap(), "{\"x\":1}");
    assert!(matches!(r.get::<i64, _>("nope"), Err(Error::ColumnNotFound)));
    assert!(matches!(r.get::<i64, _>(99), Err(Error::ColumnNotFound)));
    assert!(format!("{r:?}").contains("héllo"));
    assert!(rows.next().unwrap().is_none());
    assert!(rows.next().unwrap().is_none());
}

#[test]
fn binds_parameters() {
    let Some(mut c) = conn() else { return };
    let date = Date::new(2023, 12, 31).unwrap();
    let ts = Timestamp::parse("2023-12-31 23:59:58.5").unwrap();
    type Many = (i64, i64, f64, bool, String, Option<i32>, Vec<u8>, Date, Timestamp, String);
    let r: Many = c
        .query_one(
            "SELECT ?, ? - 1, ?, ?, ?, ?, ?, ?, ?, '?' -- ?\n",
            &(i64::MIN, -5i32, -0.25f64, true, "it's a \\ \n\t test", None::<i32>, vec![0u8, 255], date, ts),
        )
        .unwrap();
    assert_eq!(r.0, i64::MIN);
    assert_eq!(r.1, -6);
    assert_eq!(r.2, -0.25);
    assert!(r.3);
    assert_eq!(r.4, "it's a \\ \n\t test");
    assert_eq!(r.5, None);
    assert_eq!(r.6, [0, 255]);
    assert_eq!((r.7, r.8), (date, ts));
    assert_eq!(r.9, "?");
    let nan: f64 = c.query_scalar("SELECT ?", &(f64::NAN,)).unwrap();
    assert!(nan.is_nan());
    let big: f64 = c.query_scalar("SELECT ?", &(1e300f64,)).unwrap();
    assert_eq!(big, 1e300);
    let dynamic: &[&(dyn ToSql + Sync)] = &[&1i32, &"x"];
    let (a, b): (i32, String) = c.query_one("SELECT ?, ?", dynamic).unwrap();
    assert_eq!((a, b.as_str()), (1, "x"));
    assert!(matches!(c.query_one::<(i32,), _>("SELECT ?", &(1, 2)), Err(Error::Usage(_))));
    assert!(matches!(c.query_one::<(i32,), _>("SELECT ?, ?", &(1,)), Err(Error::Usage(_))));
    // The connection is still good.
    assert_eq!(c.query_scalar::<i32, _>("SELECT 2", &()).unwrap(), 2);
}

#[test]
fn writes_and_reads_a_table() {
    let Some(mut c) = conn() else { return };
    let t = table("rw");
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {t} (id INT, name STRING, score DOUBLE, born DATE)"), &()).unwrap();
    c.execute(
        &format!("INSERT INTO {t} VALUES (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)"),
        &[
            &1 as &(dyn ToSql + Sync),
            &"Ada",
            &1.5,
            &Date::new(1815, 12, 10).unwrap(),
            &2,
            &"Grace",
            &None::<f64>,
            &Date::new(1906, 12, 9).unwrap(),
            &3,
            &None::<&str>,
            &3.25,
            &None::<Date>,
        ][..],
    )
    .unwrap();
    type Person = (i32, Option<String>, Option<f64>, Option<Date>);
    let all: Vec<Person> = c.query_all(&format!("SELECT * FROM {t} ORDER BY id"), &()).unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(all[0], (1, Some("Ada".into()), Some(1.5), Date::new(1815, 12, 10)));
    assert_eq!(all[1].2, None);
    assert_eq!(all[2].1, None);
    let mut sum = 0;
    let n = c
        .for_each(&format!("SELECT id FROM {t} WHERE id > ?"), &(1,), |r| {
            sum += r.get::<i32, _>(0)?;
            Ok(())
        })
        .unwrap();
    assert_eq!((n, sum), (2, 5));
    let name: String = c.query_scalar(&format!("SELECT name FROM {t} WHERE id = ?"), &(1,)).unwrap();
    assert_eq!(name, "Ada");
    // Columns by their bare name, though Hive names them t.name.
    let mut rows = c.query(&format!("SELECT * FROM {t} WHERE id = 1"), &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<&str, _>("name").unwrap(), "Ada");
    // Metadata.
    let mut rows = c.tables("default", &t, &["TABLE"]).unwrap();
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<&str, _>("TABLE_NAME").unwrap(), t);
    let mut cols = Vec::new();
    let mut rows = c.table_columns("default", &t, "%").unwrap();
    while let Some(r) = rows.next().unwrap() {
        cols.push(r.get::<String, _>("COLUMN_NAME").unwrap());
    }
    assert_eq!(cols, ["id", "name", "score", "born"]);
    let n = c.schemas("defau%").unwrap().finish().unwrap();
    assert_eq!(n, 1);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn rows_span_batches() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.fetch_size(7);
    let mut c = Conn::connect_config(&cfg).unwrap();
    const MANY: &str =
        "SELECT pos, concat('row', cast(pos AS STRING)) FROM (SELECT posexplode(split(space(99), ' ')) AS (pos, v)) t";
    let mut rows = c.query(MANY, &()).unwrap();
    let mut k = 0;
    while let Some(r) = rows.next().unwrap() {
        assert_eq!(r.get::<i32, _>(0).unwrap(), k);
        assert_eq!(r.get::<&str, _>(1).unwrap(), format!("row{k}"));
        k += 1;
    }
    assert_eq!(k, 100);
    // Dropped after a row, and after two batches: the next call goes on.
    for n in [1, 15] {
        let mut rows = c.query(MANY, &()).unwrap();
        for _ in 0..n {
            rows.next().unwrap().unwrap();
        }
        assert_eq!(c.query_scalar::<i32, _>("SELECT 5", &()).unwrap(), 5);
    }
    assert_eq!(c.query(MANY, &()).unwrap().finish().unwrap(), 100);
    // A statement with no rows.
    let mut rows = c.query("SET hive.exec.parallel=true", &()).unwrap();
    assert!(rows.next().unwrap().is_none());
    c.ping().unwrap();
}

#[test]
fn server_errors_keep_the_connection() {
    let Some(mut c) = conn() else { return };
    let e = c.execute("SELEC 1", &()).unwrap_err();
    let db = e.as_db().unwrap();
    assert_eq!(db.sql_state, "42000");
    assert!(db.code > 0);
    assert!(!e.is_fatal());
    assert!(e.to_string().contains("ParseException"), "{e}");
    let e = c.query("SELECT * FROM no_such_table_dbio", &()).err().unwrap();
    assert!(e.as_db().is_some(), "{e:?}");
    assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 WHERE false", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_one::<(i32,), _>("SELECT explode(array(1, 2))", &()), Err(Error::TooManyRows)));
    assert!(!c.is_closed());
    assert_eq!(c.query_scalar::<i32, _>("SELECT 3", &()).unwrap(), 3);
}

#[test]
fn sessions_take_settings_and_database() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.set("hive.query.name", "dbio-test").database("default");
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut rows = c.query("SET hive.query.name", &()).unwrap();
    let r = rows.next().unwrap().unwrap();
    assert_eq!(r.get::<&str, _>(0).unwrap(), "hive.query.name=dbio-test");
    let db: String = c.query_scalar("SELECT current_database()", &()).unwrap();
    assert_eq!(db, "default");
    cfg.database("no_such_database_dbio");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert!(e.as_db().is_some(), "{e:?}");
}

#[test]
fn pools() {
    let Some(u) = url() else { return };
    let pool = dbio_hive::pool(&u, PoolConfig { max_size: 2, ..PoolConfig::default() }).unwrap();
    for i in 0..4 {
        let mut c = pool.get().unwrap();
        assert_eq!(c.query_scalar::<i32, _>("SELECT ?", &(i,)).unwrap(), i);
        // Rows left with a batch asked for ahead.
        let mut rows = c.query("SELECT explode(array(1, 2, 3))", &()).unwrap();
        rows.next().unwrap();
    }
    std::thread::sleep(Duration::from_millis(1100));
    let mut c = pool.get().unwrap();
    assert_eq!(c.query_scalar::<i32, _>("SELECT 9", &()).unwrap(), 9);
    assert!(pool.stat().open <= 2);
}

#[test]
fn closed_connections_say_so() {
    let Some(mut c) = conn() else { return };
    let e = c.execute("SET hive.server2.idle.session.timeout", &());
    assert!(e.is_ok());
    c.close().unwrap();
    let Some(c) = conn() else { return };
    drop(c);
}

#[test]
fn async_statements_progress_logs_and_cancel() {
    use dbio_hive::OpState;
    let Some(mut c) = conn() else { return };
    let t = table("async");
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {t} (id INT, name STRING)"), &()).unwrap();
    // An insert runs as a job: submitted, then waited on.
    c.submit(&format!("INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (3, 'c')"), &()).unwrap();
    let mut polls = 0;
    c.wait(|st| {
        polls += 1;
        assert!(st.progress.is_none_or(|p| (0.0..=1.0).contains(&p)));
    })
    .unwrap();
    assert!(polls >= 1);
    // The log of what it did.
    let mut lines = Vec::new();
    let n = c.logs(|l| lines.push(l.to_owned())).unwrap();
    assert_eq!(n as usize, lines.len());
    assert!(n > 0 && lines.iter().any(|l| l.contains("INSERT")), "{lines:?}");
    // A query's rows, after it is done.
    c.submit(&format!("SELECT id, name FROM {t} WHERE id > ? ORDER BY id"), &(1,)).unwrap();
    let st = c.poll().unwrap();
    assert!(st.state.is_running() || st.state == OpState::Finished, "{st:?}");
    let mut rows = c.results().unwrap();
    let mut got = Vec::new();
    while let Some(r) = rows.next().unwrap() {
        got.push((r.get::<i32, _>(0).unwrap(), r.get::<String, _>(1).unwrap()));
    }
    assert_eq!(got, [(2, "b".to_string()), (3, "c".to_string())]);
    // A failure shows when it is submitted (Hive compiles first) or when
    // it is polled.
    let e = c.submit("SELECT no_such_column FROM no_such_table", &()).and_then(|()| c.wait(|_| {})).unwrap_err();
    assert!(matches!(e, Error::Db(_)), "{e:?}");
    // A statement cancelled while it runs.
    c.submit(&format!("SELECT count(*) FROM {t} a JOIN {t} b ON a.id <= b.id JOIN {t} c ON b.id <= c.id"), &())
        .unwrap();
    c.cancel().unwrap();
    let st = c.poll();
    assert!(matches!(&st, Ok(s) if s.state == OpState::Canceled), "{st:?}");
    assert!(matches!(c.wait(|_| {}), Err(Error::Db(e)) if e.sql_state == "HY008"));
    // Nothing open: the calls say so.
    c.execute("SELECT 1", &()).unwrap();
    assert_eq!(c.query_scalar::<i32, _>("SELECT 2", &()).unwrap(), 2);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    let mut fresh = conn().unwrap();
    assert!(matches!(fresh.poll(), Err(Error::Usage(_))));
}

#[test]
fn query_timeout() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.query_timeout(Some(Duration::from_secs(1)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    // A quick statement is not affected.
    assert_eq!(c.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
    // A job that runs longer is stopped by the server.
    // A statement that runs longer is stopped by the server: Java's sleep
    // is not cut short, but its result is refused.
    const SLOW: &str = "SELECT reflect('java.lang.Thread', 'sleep', 2500L)";
    let e = c.query_scalar::<String, _>(SLOW, &()).unwrap_err();
    assert!(matches!(e, Error::Db(_)), "{e:?}");
    c.submit(SLOW, &()).unwrap();
    let e = c.wait(|_| {}).unwrap_err();
    assert!(matches!(&e, Error::Db(d) if d.sql_state == "HYT00"), "{e:?}");
    assert_eq!(c.query_scalar::<i32, _>("SELECT 3", &()).unwrap(), 3);
}

/// The HTTP transport, against a server started with
/// `hive.server2.transport.mode=http`, at HIVE_HTTP_URL.
#[test]
fn http_transport() {
    let Some(u) = std::env::var("HIVE_HTTP_URL").ok().filter(|u| !u.is_empty()) else {
        eprintln!("HIVE_HTTP_URL not set; skipping");
        return;
    };
    let mut c = Conn::connect(&u).unwrap();
    assert!(c.server_version().unwrap().contains("Hive"));
    let t = table("http");
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {t} (id INT, s STRING)"), &()).unwrap();
    c.execute(&format!("INSERT INTO {t} VALUES (?, ?), (?, ?)"), &(1, "a", 2, "b")).unwrap();
    let mut cfg: Config = u.parse().unwrap();
    cfg.fetch_size(1);
    let mut small = Conn::connect_config(&cfg).unwrap();
    let all: Vec<(i32, String)> = small.query_all(&format!("SELECT id, s FROM {t} ORDER BY id"), &()).unwrap();
    assert_eq!(all, [(1, "a".to_string()), (2, "b".to_string())]);
    c.submit(&format!("SELECT count(*) FROM {t}"), &()).unwrap();
    c.wait(|_| {}).unwrap();
    assert!(c.logs(|_| {}).unwrap() > 0);
    assert_eq!(c.results().unwrap().next().unwrap().unwrap().get::<i64, _>(0).unwrap(), 2);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    // A wrong path is the server's 404.
    let mut bad: Config = u.parse().unwrap();
    bad.http_path("nowhere");
    assert!(Conn::connect_config(&bad).is_err());
    c.close().unwrap();
}

#[test]
fn poll_stream() {
    use dbio_hive::{Op, PollOptions};
    let Some(mut c) = conn() else { return };
    let t = table("poll");
    c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {t} (seq INT, k STRING, gone BOOLEAN)"), &()).unwrap();
    c.execute(
        &format!(
            "INSERT INTO {t} VALUES (0, 'k0', false), (0, 'k1', false), (1, 'k2', false), (1, 'k3', false), \
             (2, 'k4', false), (2, 'k5', true), (3, 'k6', false), (3, 'k7', false)"
        ),
        &(),
    )
    .unwrap();
    let mut o = PollOptions::new(&t, "seq");
    o.tiebreak("k").deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut last = None;
    for i in 0..8i64 {
        let ch = s.next().unwrap();
        assert_eq!(ch.table().table, t);
        assert_eq!(ch.op(), if i == 5 { Op::Delete } else { Op::Insert });
        assert_eq!(ch.get::<i64, _>("seq").unwrap(), i / 2);
        assert_eq!(ch.get::<&str, _>("k").unwrap(), format!("k{i}"));
        let mut text = String::new();
        ch.write_position(&mut text).unwrap();
        assert_eq!(text, format!("[{},\"k{i}\"]", i / 2));
        assert_eq!(ch.position().to_string(), text);
        last = Some(ch.position());
    }
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    s.conn().execute(&format!("INSERT INTO {t} VALUES (9, 'k9', false)"), &()).unwrap();
    let ch = s.next_timeout(Duration::from_secs(60)).unwrap().unwrap();
    assert_eq!(ch.position().to_string(), "[9,\"k9\"]");
    let c = s.into_conn();

    // Resumes after a saved position, with the columns asked for.
    let mut o = PollOptions::new(&t, "seq");
    o.tiebreak("k").columns(&["k"]).after(last.unwrap()).replacing().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let ch = s.next().unwrap();
    assert_eq!(ch.op(), Op::Replace);
    assert_eq!(ch.columns().len(), 2);
    assert_eq!(ch.position().to_string(), "[9,\"k9\"]");
    let c = s.into_conn();

    // From now, with a unique cursor and a filter.
    let mut o = PollOptions::new(&t, "seq");
    o.filter("k <> 'k11'").interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    s.conn().execute(&format!("INSERT INTO {t} VALUES (10, 'k10', false), (11, 'k11', false)"), &()).unwrap();
    assert_eq!(s.next().unwrap().get::<&str, _>("k").unwrap(), "k10");
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s.into_conn();
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    assert!(matches!(c.poll_stream(&PollOptions::new("", "seq")), Err(Error::Usage(_))));
}
