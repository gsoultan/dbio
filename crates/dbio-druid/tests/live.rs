//! Against a live Druid: DRUID_URL, such as `druid://127.0.0.1:8888`.
//! Skipped without it.

use dbio_druid::{Conn, Error, Timestamp, Value};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("DRUID_URL").ok()
}

/// The quickstart server has few task slots: one multi-stage job at a
/// time, or they wait on each other.
static TASKS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn tasks() -> std::sync::MutexGuard<'static, ()> {
    TASKS.lock().unwrap_or_else(|e| e.into_inner())
}

fn conn() -> Option<Conn> {
    Some(Conn::connect(&url()?).unwrap())
}

/// Loads a small datasource with SQL-based ingestion and waits until it can
/// be queried.
fn ingest(c: &mut Conn) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let ds = format!("dbio_{nanos}");
    let rows = [
        r#"{"ts":"2026-01-01T00:00:00Z","name":"alpha","n":1,"score":1.5,"tags":["a","b"]}"#,
        r#"{"ts":"2026-01-01T01:00:00Z","name":"beta","n":2,"score":2.5,"tags":["b"]}"#,
        r#"{"ts":"2026-01-02T00:00:00Z","name":"o'neil \"q\"","n":3,"score":-1,"tags":[]}"#,
    ];
    let data = rows.join("\n").replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
    let input = format!(r#"{{"type":"inline","data":"{data}"}}"#);
    let sql = format!(
        r#"REPLACE INTO "{ds}" OVERWRITE ALL
SELECT TIME_PARSE("ts") AS __time, "name", "n", "score", "tags"
FROM TABLE(EXTERN(?, '{{"type":"json"}}', '[{{"name":"ts","type":"string"}},{{"name":"name","type":"string"}},{{"name":"n","type":"long"}},{{"name":"score","type":"double"}},{{"name":"tags","type":"ARRAY<STRING>"}}]'))
PARTITIONED BY DAY"#
    );
    let id = c.submit_sql_task(&sql, &(input.as_str(),)).unwrap();
    let task = c.wait_task(&id, Duration::from_secs(240)).unwrap();
    assert_eq!(task.status, "SUCCESS");
    for _ in 0..240 {
        if let Ok(3) = c.query_scalar::<i64, _>(&format!(r#"SELECT COUNT(*) FROM "{ds}""#), &()) {
            return ds;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("the datasource never loaded");
}

#[test]
fn query_and_ingest() {
    let Some(mut c) = conn() else { return };
    let guard = tasks();
    let ds = ingest(&mut c);
    drop(guard);
    let sql = format!(
        r#"SELECT __time, name, n, score, tags, n > 1, CAST(NULL AS VARCHAR), TIME_FLOOR(__time, 'P1D')
        FROM "{ds}" WHERE name <> ? AND n >= ? ORDER BY __time"#
    );
    let mut rows = c.query(&sql, &("nobody", 1)).unwrap();
    let cols: Vec<_> = rows.columns().iter().map(|c| (c.name().to_owned(), c.sql_type().to_owned())).collect();
    assert_eq!(cols[0], ("__time".into(), "TIMESTAMP".into()));
    assert_eq!(cols[2].1, "BIGINT");
    assert_eq!(rows.columns()[4].type_name(), "ARRAY<STRING>");
    let mut n = 0;
    while let Some(r) = rows.next().unwrap() {
        if n == 0 {
            let t: Timestamp = r.get(0).unwrap();
            assert_eq!(t.to_string(), "2026-01-01T00:00:00.000Z");
            assert_eq!(r.get::<&str, _>("name").unwrap(), "alpha");
            assert_eq!(r.get::<i64, _>(2).unwrap(), 1);
            assert_eq!(r.get::<f64, _>(3).unwrap(), 1.5);
            assert_eq!(r.value(4).unwrap(), Value::Json(r#"["a","b"]"#));
            assert!(!r.get::<bool, _>(5).unwrap());
            assert_eq!(r.get::<Option<&str>, _>(6).unwrap(), None);
            assert_eq!(r.get::<Timestamp, _>(7).unwrap(), t);
        }
        if n == 2 {
            assert_eq!(r.get::<&str, _>(1).unwrap(), "o'neil \"q\"");
            assert_eq!(r.get::<f64, _>(3).unwrap(), -1.0);
            assert!(r.get::<bool, _>(5).unwrap());
        }
        n += 1;
    }
    assert_eq!(n, 3);

    let at = Timestamp::from_utc(2026, 1, 1, 1, 0, 0, 0).unwrap();
    let (name, n, when): (String, i32, Timestamp) =
        c.query_one(&format!(r#"SELECT name, n, __time FROM "{ds}" WHERE __time = ?"#), &(at,)).unwrap();
    assert_eq!((name.as_str(), n, when), ("beta", 2, at));
    let total: i64 =
        c.query_scalar(&format!(r#"SELECT SUM(n) FROM "{ds}" WHERE ARRAY_CONTAINS(tags, ?)"#), &("b",)).unwrap();
    assert_eq!(total, 3);

    let native = format!(
        r#"{{"queryType":"timeseries","dataSource":"{ds}","granularity":"day","intervals":["2026-01-01/2026-01-03"],"aggregations":[{{"type":"longSum","name":"total","fieldName":"n"}}]}}"#
    );
    let res = c.native(&native).unwrap();
    assert!(res.contains(r#""total":3"#), "{res}");
    assert!(c.datasources().unwrap().contains(&ds));
    c.drop_datasource(&ds).unwrap();
}

#[test]
fn errors() {
    let Some(mut c) = conn() else { return };
    let e = c.query("SELEC 1", &()).err().unwrap();
    let d = e.as_db().unwrap();
    assert_eq!(d.status, 400);
    assert!(!d.message.is_empty(), "{e}");
    let e = c.query("SELECT * FROM dbio_no_such_table", &()).err().unwrap();
    assert!(e.to_string().contains("dbio_no_such_table"), "{e}");
    assert!(matches!(c.submit_sql_task("INSERT INTO nowhere SELEC 1", &()), Err(Error::Db(_))));
    assert!(matches!(c.query_scalar::<i64, _>("SELECT 1", &(f64::NAN,)), Err(Error::Conversion(_))));
    assert!(matches!(c.query_scalar::<i64, _>("SELECT 'x'", &()), Err(Error::Conversion(_))));
    // The client goes on working.
    assert_eq!(c.query_scalar::<i64, _>("SELECT ? + 1", &(41,)).unwrap(), 42);
    assert!(matches!(c.task_status("dbio_no_such_task"), Err(Error::Db(_)) | Ok(_)));
}

#[test]
fn system_tables_and_cancel() {
    let Some(mut c) = conn() else { return };
    let mut rows = c.query("SELECT server, server_type, max_size FROM sys.servers", &()).unwrap();
    let mut n = 0;
    while let Some(r) = rows.next().unwrap() {
        let (_server, _ty, _size): (&str, &str, i64) = (r.get(0).unwrap(), r.get(1).unwrap(), r.get(2).unwrap());
        n += 1;
    }
    assert!(n > 0);
    // Rows dropped early: the query is cancelled, the client goes on.
    let mut rows = c.query("SELECT * FROM sys.servers CROSS JOIN sys.servers s2", &()).unwrap();
    rows.next().unwrap();
    let v = c.server_version().unwrap();
    assert!(!v.is_empty());
    c.ping().unwrap();
    // Types and parameters.
    let (b, f, s, t, d): (bool, f64, String, Timestamp, Timestamp) = c
        .query_one(
            "SELECT ?, ? * 2, ? || 'b', ?, TIME_FLOOR(TIMESTAMP '2026-03-04 05:06:07', 'P1D')",
            &(true, 1.25, "a\"\n", Timestamp::from_millis(1_700_000_000_123)),
        )
        .unwrap();
    assert_eq!((b, f, s.as_str(), t.millis), (true, 2.5, "a\"\nb", 1_700_000_000_123));
    assert_eq!(d.to_string(), "2026-03-04T00:00:00.000Z");
    let arr: String = c.query_scalar("SELECT ARRAY_TO_STRING(?, '-')", &(["x", "y"],)).unwrap();
    assert_eq!(arr, "x-y");
    let none: Option<String> = c.query_scalar("SELECT ?", &(None::<&str>,)).unwrap();
    assert_eq!(none, None);
    assert_eq!(c.execute("SELECT 1 UNION ALL SELECT 2", &()).unwrap(), 2);
    c.close().unwrap();
}

#[test]
fn many_rows() {
    let Some(mut c) = conn() else { return };
    // Large enough to come chunked, across many reads.
    let list = |n: i64| (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
    let sql = format!(
        "SELECT a.x * 200 + b.y, 'row ' || CAST(a.x AS VARCHAR) FROM UNNEST(ARRAY[{}]) AS a(x) \
         CROSS JOIN UNNEST(ARRAY[{}]) AS b(y)",
        list(1000),
        list(200)
    );
    let mut sum = 0i64;
    let n = c
        .for_each(&sql, &(), |r| {
            sum += r.get::<i64, _>(0)?;
            let _: &str = r.get(1)?;
            Ok(())
        })
        .unwrap();
    assert_eq!(n, 200_000);
    assert_eq!(sum, (0..200_000i64).sum::<i64>());
    // Dropped early with far more to come: the connection is closed and
    // the query cancelled; the client goes on.
    let mut rows = c.query(&sql, &()).unwrap();
    rows.next().unwrap().unwrap();
    assert_eq!(c.query_scalar::<i64, _>("SELECT 5", &()).unwrap(), 5);
    let mut rows = c.query(&sql, &()).unwrap();
    rows.next().unwrap().unwrap();
    c.close().unwrap();
}

#[test]
fn pool() {
    let Some(url) = url() else { return };
    let pool = dbio_druid::pool(&url, dbio_druid::PoolConfig::default()).unwrap();
    for _ in 0..3 {
        let mut c = pool.get().unwrap();
        assert_eq!(c.query_scalar::<i64, _>("SELECT 7", &()).unwrap(), 7);
    }
}

#[test]
fn asynchronous_statements() {
    let Some(mut c) = conn() else { return };
    let _tasks = tasks();
    let st = c
        .submit("SELECT x, ARRAY[x, ?] AS a, 'n' || CAST(x AS VARCHAR) AS s FROM (VALUES (1), (2), (3)) AS t(x)", &(7,))
        .unwrap();
    let id = st.id.clone();
    assert!(id.starts_with("query-"), "{id}");
    assert!(matches!(
        st.state,
        dbio_druid::StatementState::Accepted
            | dbio_druid::StatementState::Running
            | dbio_druid::StatementState::Success
    ));
    let st = c.wait_statement(&id, Duration::from_secs(240)).unwrap();
    assert_eq!(st.state, dbio_druid::StatementState::Success);
    assert_eq!(st.rows, 3);
    assert!(st.pages >= 1 && st.duration_ms.is_some(), "{st:?}");
    let mut rows = c.results(&id).unwrap();
    assert_eq!(rows.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["x", "a", "s"]);
    let mut got = Vec::new();
    while let Some(r) = rows.next().unwrap() {
        let a: dbio_druid::Json = r.get(1).unwrap();
        got.push((r.get::<i64, _>(0).unwrap(), a.at(1).and_then(|v| v.as_i64()), r.get::<String, _>(2).unwrap()));
    }
    assert_eq!(got, [(1, Some(7), "n1".into()), (2, Some(7), "n2".into()), (3, Some(7), "n3".into())]);
    // One page, and dropped part-read: the client goes on.
    {
        let mut rows = c.results_page(&id, 0).unwrap();
        assert!(rows.next().unwrap().is_some());
    }
    assert_eq!(c.query_scalar::<i64, _>("SELECT 1", &()).unwrap(), 1);
    // A statement that fails, and a cancel.
    let id = c.submit("SELECT * FROM no_such_table_dbio", &()).map(|s| s.id.clone());
    match id {
        Err(Error::Db(e)) => assert!(!e.message.is_empty()),
        Ok(id) => assert!(matches!(c.wait_statement(&id, Duration::from_secs(120)), Err(Error::Db(_)))),
        Err(e) => panic!("{e}"),
    }
    let id = c.submit("SELECT COUNT(*) FROM (VALUES (1)) AS t(x)", &()).unwrap().id.clone();
    let _ = c.cancel_statement(&id);
    let _ = c.wait_statement(&id, Duration::from_secs(120));
    assert!(c.statement("query-no-such").is_err());
    assert!(c.results("query-no-such").is_err());
}

#[test]
fn per_client_context() {
    let Some(mut c) = conn() else { return };
    c.set_context("sqlTimeZone", "Asia/Jakarta").unwrap();
    let h: i64 = c.query_scalar("SELECT EXTRACT(HOUR FROM MILLIS_TO_TIMESTAMP(0))", &()).unwrap();
    assert_eq!(h, 7);
    c.remove_context("sqlTimeZone");
    let h: i64 = c.query_scalar("SELECT EXTRACT(HOUR FROM MILLIS_TO_TIMESTAMP(0))", &()).unwrap();
    assert_eq!(h, 0);
    c.set_context_json("sqlTimeZone", "\"Asia/Tokyo\"").unwrap();
    let h: i64 = c.query_scalar("SELECT EXTRACT(HOUR FROM MILLIS_TO_TIMESTAMP(0))", &()).unwrap();
    assert_eq!(h, 9);
    c.clear_context();
    assert!(c.set_context_json("x", "{broken").is_err());
    assert!(c.set_context_json("x", "1 2").is_err());
    assert!(c.set_context("sqlQueryId", "mine").is_err());
    // A timeout of 1 ms fails the query, then is taken back.
    c.set_context("timeout", "1").unwrap();
    let slow = "SELECT COUNT(*) FROM sys.segments CROSS JOIN sys.servers CROSS JOIN sys.tasks";
    let _ = c.query_scalar::<i64, _>(slow, &());
    c.clear_context();
    assert_eq!(c.query_scalar::<i64, _>("SELECT 1", &()).unwrap(), 1);
}

/// Loads rows of `{"t": ms, "k", "seq", "gone"}` into `ds`, replacing it or
/// appending, and waits until it holds `total` rows.
fn load(c: &mut Conn, ds: &str, rows: &[(i64, String, i64, bool)], replace: bool, total: i64) {
    let lines: Vec<String> = rows
        .iter()
        .map(|(t, k, seq, gone)| format!(r#"{{"t":{t},"k":"{k}","seq":{seq},"gone":{}}}"#, u8::from(*gone)))
        .collect();
    let data = lines.join("\n").replace('"', "\\\"").replace('\n', "\\n");
    let input = format!(r#"{{"type":"inline","data":"{data}"}}"#);
    let verb = if replace { format!(r#"REPLACE INTO "{ds}" OVERWRITE ALL"#) } else { format!(r#"INSERT INTO "{ds}""#) };
    let sql = format!(
        r#"{verb}
SELECT MILLIS_TO_TIMESTAMP("t") AS __time, "k", "seq", "gone"
FROM TABLE(EXTERN(?, '{{"type":"json"}}', '[{{"name":"t","type":"long"}},{{"name":"k","type":"string"}},{{"name":"seq","type":"long"}},{{"name":"gone","type":"long"}}]'))
PARTITIONED BY DAY"#
    );
    let id = c.submit_sql_task(&sql, &(input.as_str(),)).unwrap();
    let task = c.wait_task(&id, Duration::from_secs(240)).unwrap();
    assert_eq!(task.status, "SUCCESS");
    for _ in 0..240 {
        if c.query_scalar::<i64, _>(&format!(r#"SELECT COUNT(*) FROM "{ds}""#), &()).ok() == Some(total) {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("the datasource never loaded");
}

#[test]
fn poll_stream() {
    use dbio_druid::{Op, PollOptions};
    let Some(mut c) = conn() else { return };
    let _t = tasks();
    let ds = format!("dbio_poll_{}", std::process::id());
    const T0: i64 = 1_767_225_600_000; // 2026-01-01
    let rows: Vec<_> = (0..8i64).map(|i| (T0 + i / 2 * 1000, format!("k{i}"), i, i == 5)).collect();
    load(&mut c, &ds, &rows, true, 8);
    let mut o = PollOptions::new(&ds, "__time");
    o.tiebreak("k").columns(&["seq"]).deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut last = None;
    for i in 0..8i64 {
        let ch = s.next().unwrap();
        assert_eq!(ch.table().table, ds);
        assert_eq!(ch.op(), if i == 5 { Op::Delete } else { Op::Insert });
        assert_eq!(ch.get::<i64, _>("seq").unwrap(), i);
        assert_eq!(ch.get::<Timestamp, _>("__time").unwrap().millis, T0 + i / 2 * 1000);
        let mut text = String::new();
        ch.write_position(&mut text).unwrap();
        assert_eq!(text, format!("[{},\"k{i}\"]", T0 + i / 2 * 1000));
        assert_eq!(ch.position().to_string(), text);
        last = Some(ch.position());
    }
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    load(s.conn(), &ds, &[(T0 + 9000, "k9".into(), 9, false)], false, 9);
    let ch = s.next_timeout(Duration::from_secs(10)).unwrap().unwrap();
    assert_eq!(ch.position().to_string(), format!("[{},\"k9\"]", T0 + 9000));
    let c = s.into_conn();

    // Resumes after a saved position, with the columns asked for.
    let mut o = PollOptions::new(&ds, "__time");
    o.tiebreak("k").columns(&["seq"]).after(last.unwrap()).replacing().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let ch = s.next().unwrap();
    assert_eq!(ch.op(), Op::Replace);
    assert_eq!(ch.columns().len(), 3);
    assert_eq!(ch.get::<i64, _>("seq").unwrap(), 9);
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let c = s.into_conn();

    // From now, a unique cursor and a filter.
    let mut o = PollOptions::new(&ds, "seq");
    o.columns(&["k"]).filter("k <> 'k9'").interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut o = PollOptions::new(&ds, "seq");
    o.columns(&["k"]).filter("k <> 'k9'").from_beginning();
    let mut s2 = s.into_conn().poll_stream(&o).unwrap();
    for i in 0..8i64 {
        assert_eq!(s2.next().unwrap().get::<i64, _>("seq").unwrap(), i);
    }
    assert!(s2.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s2.into_conn();
    c.drop_datasource(&ds).unwrap();
    assert!(matches!(c.poll_stream(&PollOptions::new("", "seq")), Err(Error::Usage(_))));
}
