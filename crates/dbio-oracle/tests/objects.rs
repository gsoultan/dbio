//! Object and collection types against a running server. Skipped unless
//! ORACLE_URL is set, as in `live.rs`.

use dbio_oracle::object::{CollectionKind, Value};
use dbio_oracle::{Conn, Number};

fn conn() -> Option<Conn> {
    let url = std::env::var("ORACLE_URL").ok().filter(|u| !u.is_empty())?;
    Some(Conn::connect(&url).unwrap())
}

/// Creates the types, once for the tests here, which run in parallel.
fn setup(c: &mut Conn) {
    static DONE: std::sync::Mutex<bool> = std::sync::Mutex::new(false);
    let mut done = DONE.lock().unwrap_or_else(|e| e.into_inner());
    if *done {
        return;
    }
    *done = true;
    for sql in [
        "CREATE OR REPLACE TYPE dbio_addr AS OBJECT (street VARCHAR2(40), zip NUMBER(5), nstreet NVARCHAR2(20))",
        "CREATE OR REPLACE TYPE dbio_nums AS VARRAY(10) OF NUMBER",
        "CREATE OR REPLACE TYPE dbio_addrs AS TABLE OF dbio_addr",
        "CREATE OR REPLACE TYPE dbio_person AS OBJECT (
            name VARCHAR2(30), born DATE, seen TIMESTAMP(6), seen_tz TIMESTAMP(3) WITH TIME ZONE,
            f BINARY_FLOAT, d BINARY_DOUBLE, r RAW(8), home dbio_addr, nums dbio_nums, others dbio_addrs,
            notes CLOB, wait INTERVAL DAY(2) TO SECOND(3), ok BOOLEAN)",
    ] {
        if let Err(e) = c.execute(sql, &()) {
            // ORA-02303: a type in use is not replaced; it is the same.
            assert!(e.to_string().contains("ORA-02303"), "{e}");
        }
    }
}

#[test]
fn objects_and_collections() {
    let Some(mut c) = conn() else { return };
    setup(&mut c);
    let sql = "SELECT dbio_person('Ann', DATE '2024-02-29', TIMESTAMP '2024-02-29 10:11:12.5',
            TIMESTAMP '2024-02-29 10:11:12.125 +05:30', 1.5, -2.25, HEXTORAW('00FF'),
            dbio_addr('Main \"St\"', 12345, N'Grüße'), dbio_nums(1, NULL, 3.5),
            dbio_addrs(dbio_addr('a', 1, NULL), NULL), EMPTY_CLOB(), INTERVAL '1 02:03:04.5' DAY TO SECOND, TRUE),
        dbio_nums(), CAST(NULL AS dbio_person), 7 FROM dual";
    for round in 0..3 {
        let mut rows = c.query(sql, &()).unwrap();
        let row = rows.next().unwrap().unwrap();
        let p = row.object(0).unwrap().unwrap();
        assert_eq!(p.type_name(), "DBIO_PERSON");
        assert!(!p.is_collection());
        assert_eq!(p.get("name"), Some(&Value::Text("Ann".into())));
        let Some(Value::Timestamp(t)) = p.get("born") else { panic!() };
        assert_eq!((t.year, t.month, t.day), (2024, 2, 29));
        let Some(Value::Timestamp(t)) = p.get("seen") else { panic!() };
        assert_eq!((t.hour, t.second, t.nanosecond), (10, 12, 500_000_000));
        let Some(Value::TimestampTz(t)) = p.get("seen_tz") else { panic!("{:?}", p.get("seen_tz")) };
        assert_eq!((t.offset_minutes, t.local.nanosecond), (330, 125_000_000));
        assert_eq!(p.get("f"), Some(&Value::Float(1.5)));
        assert_eq!(p.get("d"), Some(&Value::Double(-2.25)));
        assert_eq!(p.get("r"), Some(&Value::Raw(vec![0, 255])));
        let Some(Value::Object(home)) = p.get("home") else { panic!() };
        assert_eq!(home.get("street"), Some(&Value::Text("Main \"St\"".into())));
        assert_eq!(home.get("zip"), Some(&Value::Number(Number::from_i128(12345))));
        assert_eq!(home.get("nstreet"), Some(&Value::Text("Grüße".into())));
        let Some(Value::Object(nums)) = p.get("nums") else { panic!() };
        assert_eq!(nums.object_type().collection(), Some(CollectionKind::Varray));
        assert_eq!(nums.elements().len(), 3);
        assert_eq!(nums.elements().get(1), Some(&Value::Null));
        let Some(Value::Object(others)) = p.get("others") else { panic!() };
        assert_eq!(others.object_type().collection(), Some(CollectionKind::Table));
        assert_eq!(others.elements().len(), 2);
        assert_eq!(others.elements().get(1), Some(&Value::Null));
        assert!(matches!(p.get("notes"), Some(Value::Lob(_))));
        assert!(matches!(p.get("wait"), Some(Value::IntervalDs(_))));
        assert_eq!(p.get("ok"), Some(&Value::Bool(true)));
        let text = p.to_string();
        assert!(text.starts_with(r#"{"NAME":"Ann","BORN":"2024-02-29"#), "{text}");
        assert!(text.contains(r#""NUMS":[1,null,3.5]"#), "{text}");
        assert!(text.contains(r#""OTHERS":[{"STREET":"a","ZIP":1,"NSTREET":null},null]"#), "{text}");
        let empty = row.object(1).unwrap().unwrap();
        assert!(empty.is_collection() && empty.elements().is_empty());
        assert!(row.object(2).unwrap().is_none());
        assert_eq!(row.get::<i64, _>(3).unwrap(), 7, "round {round}");
        assert!(row.object(3).is_err());
        assert_eq!(row.object_type_name(0), Some(("DBIO", "DBIO_PERSON")));
        drop(rows);
    }
}

#[test]
fn objects_from_a_table_with_binds() {
    let Some(mut c) = conn() else { return };
    setup(&mut c);
    let _ = c.execute("DROP TABLE dbio_obj_t PURGE", &());
    c.execute("CREATE TABLE dbio_obj_t (id NUMBER, a dbio_addr, n dbio_nums)", &()).unwrap();
    c.execute("INSERT INTO dbio_obj_t VALUES (1, dbio_addr('x', 1, NULL), dbio_nums(1, 2))", &()).unwrap();
    c.execute("INSERT INTO dbio_obj_t VALUES (2, NULL, NULL)", &()).unwrap();
    // A fresh connection: the types are looked up on the first query, which
    // runs again with its binds.
    let mut c = conn().unwrap();
    let mut seen = 0;
    let mut rows = c.query("SELECT id, a, n FROM dbio_obj_t WHERE id >= :1 ORDER BY id", &(1,)).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let id: i64 = row.get(0).unwrap();
        let a = row.object(1).unwrap();
        let n = row.object("N").unwrap();
        match id {
            1 => {
                assert_eq!(a.unwrap().to_string(), r#"{"STREET":"x","ZIP":1,"NSTREET":null}"#);
                assert_eq!(n.unwrap().to_string(), "[1,2]");
            }
            _ => assert!(a.is_none() && n.is_none()),
        }
        seen += 1;
    }
    assert_eq!(seen, 2);
    drop(rows);
    c.execute("DROP TABLE dbio_obj_t PURGE", &()).unwrap();
}

#[cfg(feature = "kinetio")]
#[test]
fn objects_on_kinetio() {
    let Some(mut c) = conn() else { return };
    setup(&mut c);
    let url = std::env::var("ORACLE_URL").unwrap();
    kinetio::block_on(async move {
        let mut c = dbio_oracle::kinetio::Conn::connect(&url).await.unwrap();
        for _ in 0..2 {
            let mut rows = c.query("SELECT dbio_nums(1, 2, :1) FROM dual", &(3,)).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            assert_eq!(row.object(0).unwrap().unwrap().to_string(), "[1,2,3]");
        }
    });
}
