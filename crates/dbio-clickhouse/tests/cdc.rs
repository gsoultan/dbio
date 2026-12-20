//! Polling change data capture against a running server. Skipped unless
//! CLICKHOUSE_URL is set, as in `live.rs`.

use dbio_clickhouse::cdc::{Op, PollOptions, PollPosition};
use dbio_clickhouse::{Conn, Error, PollStream};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("CLICKHOUSE_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Conn {
    Conn::connect(&url().unwrap()).unwrap()
}

fn table(c: &mut Conn, what: &str, ddl: &str, engine: &str) -> String {
    let name = format!("dbio_cdc_{what}_{}", std::process::id());
    c.execute(&format!("DROP TABLE IF EXISTS {name}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {name} ({ddl}) ENGINE = {engine}"), &()).unwrap();
    name
}

/// Reads `n` changes: id, op, v and the last position's text.
fn read(s: &mut PollStream, n: usize) -> (Vec<(u64, Op, String)>, String) {
    let mut got = Vec::new();
    let mut pos = String::new();
    while got.len() < n {
        let c = s.next_timeout(Duration::from_secs(10)).unwrap().expect("a change in time");
        let id: u64 = c.get("id").unwrap();
        let v: &str = c.get("v").unwrap();
        got.push((id, c.op(), v.to_owned()));
        pos.clear();
        c.write_position(&mut pos).unwrap();
        assert_eq!(pos, c.position().to_string());
    }
    (got, pos)
}

fn insert(c: &mut Conn, t: &str, from: u64, to: u64) {
    // An explicit, growing time: rows of one insert share none.
    c.execute(
        &format!(
            "INSERT INTO {t} (ts, id, v) SELECT toDateTime64('2026-01-01 00:00:00', 6) + toIntervalMicrosecond(number), number, toString(number) \
             FROM numbers({from}, {})",
            to - from
        ),
        &(),
    )
    .unwrap();
}

#[test]
fn polls_new_rows_and_resumes() {
    let Some(_) = url() else { return };
    let mut c = conn();
    let t = table(&mut c, "rows", "ts DateTime64(6), id UInt64, v String", "MergeTree ORDER BY id");
    insert(&mut c, &t, 0, 25);

    let mut o = PollOptions::new(&t, &["ts", "id"]);
    o.from_beginning().batch(10).interval(Duration::from_millis(20)).key(&["id"]);
    let mut s = conn().poll_stream(&o).unwrap();
    let (got, pos) = read(&mut s, 25);
    assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), (0..25).collect::<Vec<_>>());
    assert!(got.iter().all(|g| g.1 == Op::Insert && g.2 == g.0.to_string()));
    assert_eq!(pos, r#"["2026-01-01 00:00:00.000024","24"]"#);
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());

    // New rows come; then a stream resumed after a position reads on.
    insert(&mut c, &t, 25, 30);
    let (got, _) = read(&mut s, 5);
    assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), (25..30).collect::<Vec<_>>());
    let mut o2 = PollOptions::new(&t, &["ts", "id"]);
    o2.after(pos.parse::<PollPosition>().unwrap()).columns(&["id", "v"]);
    let mut s2 = conn().poll_stream(&o2).unwrap();
    let (got, _) = read(&mut s2, 5);
    assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), (25..30).collect::<Vec<_>>());
    {
        let c = s2.next_timeout(Duration::ZERO).unwrap();
        assert!(c.is_none());
    }

    // From now: only what is inserted after opening.
    let mut s3 = conn().poll_stream(&PollOptions::new(&t, &["ts", "id"])).unwrap();
    assert!(s3.next_timeout(Duration::from_millis(50)).unwrap().is_none());
    insert(&mut c, &t, 30, 32);
    let (got, _) = read(&mut s3, 2);
    assert_eq!(got.iter().map(|g| g.0).collect::<Vec<_>>(), vec![30, 31]);
    {
        let ch = s3.next_timeout(Duration::from_millis(10)).unwrap();
        assert!(ch.is_none());
    }

    // Keys, columns, and the connection back.
    let ch = s.next_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(ch.columns().len(), 3);
    assert_eq!(ch.table().table, t);
    let key: Vec<(&str, u64)> = ch.key().map(|(k, v)| (k, v.get().unwrap())).collect();
    assert_eq!(key, [("id", 30)]);
    assert!(matches!(ch.get::<u64, _>(3), Err(Error::ColumnNotFound)));
    let mut back = s.into_conn().unwrap();
    assert_eq!(back.query_scalar::<u64, _>("SELECT 1", &()).unwrap(), 1);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn replacing_tables_replace_and_delete() {
    let Some(_) = url() else { return };
    let mut c = conn();
    let t = table(
        &mut c,
        "replacing",
        "ver UInt64, id UInt64, v String, is_deleted UInt8",
        "ReplacingMergeTree(ver, is_deleted) ORDER BY id",
    );
    // One insert each, and no merges: either would replace rows before the
    // poll reads them.
    c.execute(&format!("SYSTEM STOP MERGES {t}"), &()).unwrap();
    for row in ["(1, 1, 'a', 0)", "(2, 2, 'b', 0)", "(3, 1, 'a2', 0)", "(4, 2, 'b', 1)"] {
        c.execute(&format!("INSERT INTO {t} VALUES {row}"), &()).unwrap();
    }
    let mut o = PollOptions::new(&format!("dbio_test.{t}"), &["ver"]);
    o.from_beginning().replacing().deleted("is_deleted").key(&["id"]).setting("max_threads", "1");
    let mut s = conn().poll_stream(&o).unwrap();
    let (got, _) = read(&mut s, 4);
    assert_eq!(
        got,
        [
            (1, Op::Replace, "a".to_owned()),
            (2, Op::Replace, "b".to_owned()),
            (1, Op::Replace, "a2".to_owned()),
            (2, Op::Delete, "b".to_owned()),
        ]
    );
    assert_eq!(s.next_timeout(Duration::from_millis(50)).unwrap().map(|c| c.op()), None);

    let mut o = PollOptions::new(&t, &["ver"]);
    o.deleted("v");
    assert!(matches!(conn().poll_stream(&o).unwrap_err(), Error::Usage(_)));
    let mut o = PollOptions::new(&t, &["ver"]);
    o.key(&["nope"]);
    assert!(matches!(conn().poll_stream(&o).unwrap_err(), Error::Usage(_)));
    assert!(conn().poll_stream(&PollOptions::new("dbio_cdc_no_such_table", &["x"])).is_err());
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn lag_holds_back_recent_rows() {
    let Some(_) = url() else { return };
    let mut c = conn();
    let t = table(&mut c, "lag", "ts DateTime64(6) DEFAULT now64(6), id UInt64, v String", "MergeTree ORDER BY id");
    let mut o = PollOptions::new(&t, &["ts", "id"]);
    o.lag(Duration::from_millis(600)).interval(Duration::from_millis(50));
    let mut s = conn().poll_stream(&o).unwrap();
    c.execute(&format!("INSERT INTO {t} (id, v) VALUES (1, 'x')"), &()).unwrap();
    assert!(s.next_timeout(Duration::from_millis(200)).unwrap().is_none());
    let (got, _) = read(&mut s, 1);
    assert_eq!(got[0].0, 1);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}
