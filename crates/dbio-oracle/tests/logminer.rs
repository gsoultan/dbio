//! LogMiner against a running Oracle: skipped unless ORACLE_URL (the user
//! that makes changes) and ORACLE_LOGMINER_URL (a user with LogMiner's
//! privileges, on the same pluggable database) are set. ORACLE_CDB_URL, if
//! set, turns on supplemental logging in the root.

use dbio_core::cdc::Op;
use dbio_oracle::logminer::{Event, LogMinerOptions, LogMinerPosition};
use dbio_oracle::{Conn, LogMinerStream, Number, Timestamp};
use std::time::{Duration, Instant};

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|u| !u.is_empty())
}

/// One change, as the test compares it.
#[derive(Debug)]
struct Seen {
    op: Op,
    xid: String,
    id: Option<i64>,
    name_before: Option<Option<String>>,
    name_after: Option<Option<String>>,
    statement: String,
    position: Option<LogMinerPosition>,
}

fn next(s: &mut LogMinerStream) -> Seen {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        assert!(Instant::now() < deadline, "no event in time");
        let Some(ev) = s.next_timeout(Duration::from_secs(5)).unwrap() else { continue };
        let name = |i: Option<dbio_oracle::logminer::Image<'_>>| {
            i.map(|i| i.get("NAME").and_then(|v| if v.is_null() { None } else { v.as_str().map(|s| s.into_owned()) }))
        };
        return match ev {
            Event::Change(c) => Seen {
                op: c.op(),
                xid: c.xid().to_owned(),
                id: c.key("ID").and_then(|v| v.as_i64()),
                name_before: name(c.before()),
                name_after: name(c.after()),
                statement: String::new(),
                position: None,
            },
            Event::Ddl(d) => Seen {
                op: d.op,
                xid: d.xid.to_owned(),
                id: None,
                name_before: None,
                name_after: None,
                statement: d.statement.to_owned(),
                position: None,
            },
            Event::Commit(c) => Seen {
                op: Op::Ddl,
                xid: String::new(),
                id: None,
                name_before: None,
                name_after: None,
                statement: "COMMIT".into(),
                position: Some(c.position()),
            },
        };
    }
}

#[test]
fn mines_committed_changes() {
    let (Some(app_url), Some(mine_url)) = (env("ORACLE_URL"), env("ORACLE_LOGMINER_URL")) else {
        eprintln!("ORACLE_URL or ORACLE_LOGMINER_URL not set; skipping");
        return;
    };
    if let Some(u) = env("ORACLE_CDB_URL") {
        let mut root = Conn::connect(&u).unwrap();
        if let Err(e) = root.execute("ALTER DATABASE ADD SUPPLEMENTAL LOG DATA", &()) {
            assert!(e.to_string().contains("32588"), "{e}");
        }
    }
    let mut app = Conn::connect(&app_url).unwrap();
    let schema: String = app.query_scalar("SELECT USER FROM DUAL", &()).unwrap();
    let t = format!("DBIO_CDC_{}", std::process::id());
    let _ = app.execute(&format!("DROP TABLE {t} PURGE"), &());
    app.execute(
        &format!(
            "CREATE TABLE {t} (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), amount NUMBER(10,2), d DATE, \
             ts TIMESTAMP(6), r RAW(8), f BINARY_DOUBLE, n NVARCHAR2(20), c CLOB)"
        ),
        &(),
    )
    .unwrap();
    app.execute(&format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"), &()).unwrap();

    let open = |after: Option<LogMinerPosition>| {
        let mut o = LogMinerOptions::new();
        let full = format!("{schema}.{t}");
        o.tables(&[&full]).poll_interval(Duration::from_millis(200));
        if let Some(p) = after {
            o.after(p);
        }
        Conn::connect(&mine_url).unwrap().logminer_stream(&o).unwrap()
    };
    let mut s = open(None);

    let d = Timestamp::new(2026, 3, 4, 5, 6, 7, 0);
    let ts = Timestamp::new(2026, 3, 4, 5, 6, 7, 123_456_000);
    {
        let mut tx = app.transaction().unwrap();
        tx.execute(
            &format!(
                "INSERT INTO {t} (id, name, amount, d, ts, r, f, n, c) VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9)"
            ),
            &(
                1i64,
                "it's",
                "12.50".parse::<Number>().unwrap(),
                d,
                ts,
                &[0xcau8, 0xfe][..],
                1.25f64,
                "ünï",
                "small clob",
            ),
        )
        .unwrap();
        tx.execute(&format!("INSERT INTO {t} (id, name) VALUES (2, 'two')"), &()).unwrap();
        tx.commit().unwrap();
    }
    {
        let mut tx = app.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {t} (id, name) VALUES (99, 'gone')"), &()).unwrap();
        tx.rollback().unwrap();
    }
    {
        let mut tx = app.transaction().unwrap();
        tx.execute(&format!("UPDATE {t} SET name = NULL, amount = amount + 1 WHERE id = 1"), &()).unwrap();
        tx.execute("SAVEPOINT s", &()).unwrap();
        tx.execute(&format!("INSERT INTO {t} (id, name) VALUES (98, 'undone')"), &()).unwrap();
        tx.execute("ROLLBACK TO SAVEPOINT s", &()).unwrap();
        tx.execute(&format!("DELETE FROM {t} WHERE id = 2"), &()).unwrap();
        tx.commit().unwrap();
    }
    app.execute(&format!("TRUNCATE TABLE {t}"), &()).unwrap();

    // The first insert, read in full.
    let deadline = Instant::now() + Duration::from_secs(120);
    let first = loop {
        assert!(Instant::now() < deadline);
        if let Some(Event::Change(c)) = s.next_timeout(Duration::from_secs(5)).unwrap() {
            assert_eq!(c.op(), Op::Insert);
            assert_eq!((c.table().schema, c.table().table), (schema.as_str(), t.as_str()));
            let a = c.after().unwrap();
            assert_eq!(a.get("ID").unwrap().as_i64(), Some(1));
            assert_eq!(a.get("NAME").unwrap().as_str().unwrap(), "it's");
            assert_eq!(a.get("AMOUNT").unwrap().as_number().unwrap().to_string(), "12.5");
            assert_eq!(a.get("D").unwrap().as_timestamp(), Some(d));
            assert_eq!(a.get("TS").unwrap().as_timestamp(), Some(ts));
            assert_eq!(a.get("R").unwrap().as_bytes(), Some(vec![0xca, 0xfe]));
            assert_eq!(a.get("F").unwrap().as_f64(), Some(1.25));
            assert_eq!(a.get("N").unwrap().as_str().unwrap(), "ünï");
            if let Some(c) = a.get("C") {
                assert_eq!(c.as_str().unwrap(), "small clob");
            }
            assert_eq!(c.table_meta().unwrap().key, ["ID".to_string()]);
            break c.xid().to_owned();
        }
    };
    let ins2 = next(&mut s);
    assert_eq!((ins2.op, ins2.id, ins2.xid.as_str()), (Op::Insert, Some(2), first.as_str()), "{ins2:?}");
    let c1 = next(&mut s);
    let pos1 = c1.position.expect("the first commit");
    let upd = next(&mut s);
    assert_eq!(upd.op, Op::Update, "{upd:?}");
    assert_eq!(upd.name_before, Some(Some("it's".into())));
    assert_eq!(upd.name_after, Some(None));
    let del = next(&mut s);
    assert_eq!((del.op, del.id, del.name_before.clone()), (Op::Delete, Some(2), Some(Some("two".into()))), "{del:?}");
    let c2 = next(&mut s);
    assert!(c2.position.is_some(), "{c2:?}");
    let tr = loop {
        let e = next(&mut s);
        if e.op == Op::Truncate {
            break e;
        }
    };
    assert!(tr.statement.to_uppercase().contains("TRUNCATE"), "{tr:?}");

    app.execute(&format!("ALTER TABLE {t} ADD extra NUMBER"), &()).unwrap();
    app.execute(&format!("INSERT INTO {t} (id, extra) VALUES (3, 7)"), &()).unwrap();
    let ddl = loop {
        let e = next(&mut s);
        if e.op == Op::Ddl && !e.statement.is_empty() && e.statement != "COMMIT" {
            break e;
        }
    };
    assert!(ddl.statement.to_uppercase().contains("ADD EXTRA"), "{ddl:?}");
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        assert!(Instant::now() < deadline);
        if let Some(Event::Change(c)) = s.next_timeout(Duration::from_secs(5)).unwrap() {
            assert_eq!(c.after().unwrap().get("EXTRA").unwrap().as_i64(), Some(7));
            break;
        }
    }
    drop(s);

    // Resuming after the first transaction starts with the second.
    let mut again = open(Some(pos1.to_string().parse().unwrap()));
    let e = next(&mut again);
    assert_eq!((e.op, e.xid.as_str()), (Op::Update, upd.xid.as_str()), "{e:?}");
    drop(again);
    let _ = app.execute(&format!("DROP TABLE {t} PURGE"), &());
}

#[test]
fn bad_options_are_refused() {
    let Some(mine_url) = env("ORACLE_LOGMINER_URL") else { return };
    let mut o = LogMinerOptions::new();
    o.tables(&["NODOT"]);
    assert!(Conn::connect(&mine_url).unwrap().logminer_stream(&o).is_err());
    // Nothing new: a bounded wait returns in about its time.
    let mut s =
        Conn::connect(&mine_url).unwrap().logminer_stream(LogMinerOptions::new().tables(&["NOBODY.NOTHING"])).unwrap();
    let t = Instant::now();
    while s.next_timeout(Duration::from_millis(500)).unwrap().is_some() {}
    assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
}
