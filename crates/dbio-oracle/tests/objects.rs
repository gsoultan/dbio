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

/// Objects and collections built here, bound as parameters, read back as
/// the server stored them.
#[test]
fn objects_as_binds() {
    use dbio_oracle::object::Object;
    use dbio_oracle::{Timestamp, TimestampTz};
    let Some(mut c) = conn() else { return };
    setup(&mut c);
    let _ = c.execute("DROP TABLE dbio_obj_b PURGE", &());
    c.execute(
        "CREATE TABLE dbio_obj_b (id NUMBER, p dbio_person, n dbio_nums, a dbio_addrs) \
         NESTED TABLE a STORE AS dbio_obj_b_a NESTED TABLE p.others STORE AS dbio_obj_b_po",
        &(),
    )
    .unwrap();
    let addr_t = c.object_type("dbio_addr").unwrap();
    let nums_t = c.object_type("DBIO_NUMS").unwrap();
    let addrs_t = c.object_type("dbio_addrs").unwrap();
    let person_t = c.object_type("dbio_person").unwrap();
    let n = |v: i128| Value::Number(Number::from_i128(v));
    let addr = |s: &str, z: i128| {
        Value::Object(Object::new(&addr_t, vec![Value::Text(s.into()), n(z), Value::Text("Straße".into())]).unwrap())
    };
    let nums =
        Object::collection(&nums_t, vec![n(1), Value::Null, "2.5".parse::<Number>().map(Value::Number).unwrap()])
            .unwrap();
    // A stored nested table takes no NULL elements; a VARRAY does. Past
    // 245 elements, the count takes the long form.
    let long = "x".repeat(40);
    let addrs =
        Object::collection(&addrs_t, (0..300).map(|i| addr(if i == 299 { &long } else { "a" }, i)).collect()).unwrap();
    let person = Object::new(
        &person_t,
        vec![
            Value::Text("Bo".into()),
            Value::Timestamp(Timestamp::date(2024, 2, 29)),
            Value::Timestamp(Timestamp::new(2024, 2, 29, 10, 11, 12, 500_000_000)),
            Value::TimestampTz(TimestampTz::from_utc(Timestamp::new(2024, 2, 29, 4, 41, 12, 125_000_000), 330)),
            Value::Float(1.5),
            Value::Double(-2.25),
            Value::Raw(vec![0, 255]),
            addr("home", 12345),
            Value::Object(nums.clone()),
            Value::Object(addrs.clone()),
            Value::Null,
            Value::Null,
            Value::Bool(true),
        ],
    )
    .unwrap();
    for id in 0..3 {
        c.execute("INSERT INTO dbio_obj_b VALUES (:1, :2, :3, :4)", &(id, &person, &nums, &addrs)).unwrap();
    }
    // NULL of each type, and an object with NULL attributes.
    let blank = Object::new(&person_t, vec![Value::Null; 13]).unwrap();
    c.execute("INSERT INTO dbio_obj_b VALUES (:1, :2, :3, :4)", &(10, &blank, nums_t.null(), addrs_t.null())).unwrap();
    c.execute("INSERT INTO dbio_obj_b VALUES (:1, :2, NULL, NULL)", &(11, person_t.null())).unwrap();

    let mut rows = c.query("SELECT id, p, n, a FROM dbio_obj_b ORDER BY id", &()).unwrap();
    let mut seen = 0;
    while let Some(row) = rows.next().unwrap() {
        let id: i64 = row.get(0).unwrap();
        match id {
            0..=2 => {
                let p = row.object(1).unwrap().unwrap();
                assert_eq!(p.get("name"), Some(&Value::Text("Bo".into())));
                let Some(Value::Timestamp(t)) = p.get("seen") else { panic!() };
                assert_eq!((t.hour, t.nanosecond), (10, 500_000_000));
                let Some(Value::TimestampTz(t)) = p.get("seen_tz") else { panic!() };
                assert_eq!((t.offset_minutes, t.local.hour, t.local.minute), (330, 10, 11));
                assert_eq!(p.get("f"), Some(&Value::Float(1.5)));
                assert_eq!(p.get("ok"), Some(&Value::Bool(true)));
                let Some(Value::Object(h)) = p.get("home") else { panic!() };
                assert_eq!(h.get("nstreet"), Some(&Value::Text("Straße".into())));
                assert_eq!(row.object(2).unwrap().unwrap().to_string(), "[1,null,2.5]");
                let a = row.object(3).unwrap().unwrap();
                assert_eq!(a.elements().len(), 300);
                // A nested table keeps no order.
                let long_ones = a
                    .elements()
                    .iter()
                    .filter(|e| matches!(e, Value::Object(o) if o.get("street") == Some(&Value::Text(long.clone()))));
                assert_eq!(long_ones.count(), 1);
                // What was read back is what was bound.
                for (i, (a, b)) in p.values().iter().zip(person.values()).enumerate() {
                    if i != 9 {
                        assert_eq!(a, b, "attribute {i}");
                    }
                }
            }
            10 => {
                let p = row.object(1).unwrap().unwrap();
                assert!(p.values().iter().all(|v| *v == Value::Null), "{p}");
                assert!(row.object(2).unwrap().is_none() && row.object(3).unwrap().is_none());
            }
            11 => assert!(row.object(1).unwrap().is_none()),
            _ => unreachable!(),
        }
        seen += 1;
    }
    assert_eq!(seen, 5);
    drop(rows);

    // An object read from a row is bound straight back.
    let back = {
        let mut rows = c.query("SELECT p FROM dbio_obj_b WHERE id = 0", &()).unwrap();
        rows.next().unwrap().unwrap().object(0).unwrap().unwrap()
    };
    c.execute("UPDATE dbio_obj_b SET p = :1 WHERE id = 11", &(&back,)).unwrap();
    let name: String = c.query_scalar("SELECT t.p.name FROM dbio_obj_b t WHERE id = 11", &()).unwrap();
    assert_eq!(name, "Bo");

    // SQL takes the collection and the object.
    let total: f64 = c
        .query_scalar(
            "SELECT (SELECT SUM(column_value) FROM TABLE(:1)) + TREAT(:2 AS dbio_addr).zip FROM dual",
            &(&nums, &Object::new(&addr_t, vec![Value::Null, n(10), Value::Null]).unwrap()),
        )
        .unwrap();
    assert_eq!(total, 13.5);

    // Values that do not suit the type are refused before anything is sent.
    let bad = Object::new(&addr_t, vec![n(1), n(2), Value::Null]).unwrap();
    assert!(c.execute("INSERT INTO dbio_obj_b (id, p) VALUES (99, NULL)", &()).is_ok());
    assert!(c.execute("UPDATE dbio_obj_b SET n = :1 WHERE id = 99", &(&bad,)).is_err());
    assert!(Object::new(&addr_t, vec![n(1)]).is_err());
    assert!(Object::collection(&addr_t, vec![]).is_err());
    assert!(Object::new(&nums_t, vec![]).is_err());
    assert_eq!(c.query_scalar::<i64, _>("SELECT COUNT(*) FROM dbio_obj_b", &()).unwrap(), 6, "still usable");
    c.execute("DROP TABLE dbio_obj_b PURGE", &()).unwrap();
}

/// A PL/SQL associative array (INDEX BY), bound into a block.
#[test]
fn associative_array_binds() {
    use dbio_oracle::object::Object;
    let Some(mut c) = conn() else { return };
    setup(&mut c);
    {
        static PKG: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _g = PKG.lock().unwrap_or_else(|e| e.into_inner());
        c.execute(
            "CREATE OR REPLACE PACKAGE dbio_pkg AS TYPE num_map IS TABLE OF NUMBER INDEX BY PLS_INTEGER; \
             FUNCTION total(m num_map) RETURN NUMBER; END;",
            &(),
        )
        .unwrap();
        c.execute(
            "CREATE OR REPLACE PACKAGE BODY dbio_pkg AS FUNCTION total(m num_map) RETURN NUMBER IS \
             s NUMBER := 0; i PLS_INTEGER := m.FIRST; BEGIN WHILE i IS NOT NULL LOOP \
             s := s + m(i) * i; i := m.NEXT(i); END LOOP; RETURN s; END; END;",
            &(),
        )
        .unwrap();
    }
    let t = match c.object_type("dbio_pkg.num_map") {
        Ok(t) => t,
        Err(e) => {
            // Package types are described from ALL_PLSQL_TYPES, which older
            // servers lack.
            eprintln!("no package type ({e}); skipping");
            return;
        }
    };
    let m = Object::index_by(
        &t,
        vec![(3, Value::Number(Number::from_i128(10))), (-1, Value::Number(Number::from_i128(5)))],
    )
    .unwrap();
    let row = c.call("BEGIN :1 := dbio_pkg.total(:2); END;", &(dbio_oracle::Out::<f64>::new(), &m)).unwrap();
    assert_eq!(row.get::<f64, _>(0).unwrap(), 25.0);
}
