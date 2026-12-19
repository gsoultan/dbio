//! Against a live server: ARANGO_URL, such as
//! `arangodb://root:secret@127.0.0.1:8529`. Skipped when it is not set.

use dbio_arangodb::{CollectionOptions, Config, Conn, EdgeDefinition, Json, QueryOptions, ToJson, Value, WriteOptions};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("ARANGO_URL").ok().filter(|u| !u.is_empty())
}

fn name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("dbio_{tag}_{nanos}")
}

/// A fresh database, its connection working in it.
fn fresh(url: &str, tag: &str) -> (Conn, String) {
    let mut c = Conn::connect(url).unwrap();
    let db = name(tag);
    c.create_database(&db).unwrap();
    c.use_database(&db).unwrap();
    (c, db)
}

fn drop_db(mut c: Conn, db: &str) {
    c.use_database("_system").unwrap();
    c.drop_database(db).unwrap();
    c.close().unwrap();
}

#[test]
fn documents() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "docs");
    assert!(c.version().unwrap().starts_with('3'));
    c.ping().unwrap();
    assert_eq!(c.database(), db);
    assert!(c.databases().unwrap().contains(&db));

    c.create_collection("books", &CollectionOptions::default()).unwrap();
    assert!(c.create_collection("books", &CollectionOptions::default()).unwrap_err().is_conflict());
    let names: Vec<String> = c.collections().unwrap().into_iter().map(|i| i.name).collect();
    assert_eq!(names, ["books"]);

    let ret = WriteOptions { return_new: true, wait_for_sync: true, ..Default::default() };
    let m =
        c.create_document("books", r#"{"_key":"rust","title":"o'neil \"q\" é 中文 😀","year":2018}"#, &ret).unwrap();
    assert_eq!((m.key, m.id), ("rust", "books/rust"));
    assert!(!m.rev.is_empty());
    assert!(m.new.contains("\"year\":2018"), "{}", m.new);
    let rev = m.rev.to_owned();
    let e = c.create_document("books", r#"{"_key":"rust"}"#, &WriteOptions::default()).unwrap_err();
    assert!(e.is_conflict(), "{e}");
    assert_eq!(e.as_db().unwrap().num, 1210);

    let d = c.read_document("books", "rust").unwrap();
    assert_eq!(d.rev, rev);
    assert!(d.json.starts_with('{') && d.json.contains(r#""year":2018"#), "{}", d.json);
    // The server writes what is not ASCII as escapes; a value reads unescaped.
    let title: String = c.query_scalar("RETURN DOCUMENT('books/rust').title", &()).unwrap();
    assert_eq!(title, "o'neil \"q\" é 中文 😀");
    let e = c.read_document("books", "missing").unwrap_err();
    assert!(e.is_not_found() && e.as_db().unwrap().num == 1202, "{e}");
    assert!(c.read_document("books", "a/b").is_err());
    assert!(c.read_document("books", "..").unwrap_err().is_not_found());

    let m = c.update_document("books", "rust", r#"{"year":2019}"#, &ret).unwrap();
    assert!(m.new.contains("\"year\":2019"));
    let stale = WriteOptions { if_match: &rev, ..Default::default() };
    let e = c.update_document("books", "rust", r#"{"year":1}"#, &stale).unwrap_err();
    assert!(e.is_precondition_failed(), "{e}");
    let rev2 = c.read_document("books", "rust").unwrap().rev.to_owned();
    let fresh = WriteOptions { if_match: &rev2, ..Default::default() };
    c.replace_document("books", "rust", r#"{"title":"new","year":2020}"#, &fresh).unwrap();
    assert!(!c.read_document("books", "rust").unwrap().json.contains("o'neil"));
    let m = c.create_document("books", r#"{"title":"auto"}"#, &WriteOptions::default()).unwrap();
    let auto = m.key.to_owned();
    c.remove_document("books", &auto, &WriteOptions::default()).unwrap();
    assert!(c.remove_document("books", &auto, &WriteOptions::default()).unwrap_err().is_not_found());
    assert_eq!(c.query_scalar::<i64, _>("RETURN LENGTH(books)", &()).unwrap(), 1);
    c.truncate_collection("books").unwrap();
    assert_eq!(c.query_scalar::<i64, _>("RETURN LENGTH(books)", &()).unwrap(), 0);

    let body = c.request("GET", "/_api/collection/books/count", "").unwrap();
    assert!(body.contains("\"count\":0"), "{body}");
    assert!(c.request("GET", "/_api/collection/nope", "").unwrap_err().is_not_found());
    assert!(c.request("BREW", "/", "").is_err());
    c.drop_collection("books").unwrap();
    assert!(c.drop_collection("books").unwrap_err().is_not_found());
    drop_db(c, &db);
}

#[test]
fn queries() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "aql");
    c.create_collection("n", &CollectionOptions::default()).unwrap();
    c.execute(
        "FOR i IN 1..250 INSERT {_key: TO_STRING(i), i, name: CONCAT('name-', i), even: i % 2 == 0, f: i / 4} INTO n",
        &(),
    )
    .unwrap();

    // Batches of 100: three round trips, read to the end.
    let opts = QueryOptions { batch_size: 100, count: true, ..Default::default() };
    let mut cur = c.query_with("FOR d IN n SORT d.i RETURN d", &(), &opts).unwrap();
    assert_eq!(cur.count(), Some(250));
    let mut n = 0;
    while let Some(r) = cur.next().unwrap() {
        n += 1;
        assert!(r.is_object());
        assert_eq!(r.get::<i64, _>("i").unwrap(), n);
        assert_eq!(r.get::<&str, _>("name").unwrap(), format!("name-{n}"));
        assert_eq!(r.get::<bool, _>("even").unwrap(), n % 2 == 0);
        assert_eq!(r.get::<f64, _>("f").unwrap(), n as f64 / 4.0);
        assert!(r.get::<i64, _>("nope").is_err());
        assert!(!r.is_null("i"));
    }
    assert_eq!(n, 250);
    assert!(!cur.has_more());
    assert!(cur.extra().contains("stats"), "{}", cur.extra());

    // A cursor left before its end is deleted before the next request.
    let opts = QueryOptions { batch_size: 10, ..Default::default() };
    let mut cur = c.query_with("FOR d IN n RETURN d.i", &(), &opts).unwrap();
    assert!(cur.next().unwrap().is_some());
    assert!(cur.has_more());
    let cursors: i64 = c.query_scalar("RETURN 1", &()).unwrap();
    assert_eq!(cursors, 1);
    let mut cur = c.query_with("FOR d IN n RETURN d.i", &(), &opts).unwrap();
    cur.next().unwrap();
    cur.close();
    assert_eq!(c.for_each("FOR d IN n FILTER d.i <= 30 RETURN d.i", &(), |_| Ok(())).unwrap(), 30);

    // Bind variables of each kind.
    let v: Vec<i64> = vec![3, 5, 7];
    let (s, n): (String, i64) = c
        .query_one(
            "RETURN {s: @s, n: LENGTH(@v) + @n + (@b ? 1 : 0) + (@z == null ? 1 : 0) + @o.k + @f}",
            &(
                ("s", "o'neil \"q\" é"),
                ("v", &v[..]),
                ("n", 10_i64),
                ("b", true),
                ("z", None::<i64>),
                ("o", Json(r#"{"k":2}"#)),
                ("f", 0.5_f64),
            ),
        )
        .map(|(s, n): (String, f64)| (s, n.floor() as i64))
        .unwrap();
    assert_eq!((s.as_str(), n), ("o'neil \"q\" é", 17));
    let dynamic: [(&str, &(dyn ToJson + Sync)); 2] = [("a", &1_i64), ("@c", &"n")];
    assert_eq!(c.query_scalar::<i64, _>("RETURN LENGTH(FOR d IN @@c FILTER d.i <= @a RETURN 1)", &dynamic).unwrap(), 1);
    assert!(c.query_scalar::<i64, _>("RETURN @nan", &(("nan", f64::NAN),)).is_err());

    // Values: a whole double reads as an integer; arrays and objects as JSON.
    {
        let mut cur = c.query("RETURN {a: 1, b: 2.5, c: 'x', d: null, e: {a: [1]}}", &()).unwrap();
        let r = cur.next().unwrap().unwrap();
        assert_eq!((r.len(), r.key(4)), (5, Some("e")));
        assert!(matches!(r.value(0).unwrap(), Value::Int(1)));
        assert!(matches!(r.value("b").unwrap(), Value::Double(2.5)));
        assert!(matches!(r.value(2).unwrap(), Value::Str("x")));
        assert!(r.is_null("d"));
        assert_eq!((r.get::<Option<i64>, _>(3).unwrap(), r.get::<&str, _>("e").unwrap()), (None, r#"{"a":[1]}"#));
    }
    assert_eq!(c.query_scalar::<i64, _>("RETURN 2.0", &()).unwrap(), 2);
    assert!(c.query_scalar::<i64, _>("RETURN 2.5", &()).is_err());
    assert_eq!(c.query_opt::<(i64,), _>("FOR i IN [] RETURN i", &()).unwrap(), None);
    assert!(matches!(c.query_one::<(i64,), _>("FOR i IN 1..2 RETURN i", &()), Err(dbio_arangodb::Error::TooManyRows)));
    let all: Vec<(i64,)> = c.query_all("FOR i IN 1..5 RETURN i", &()).unwrap();
    assert_eq!(all.len(), 5);

    // Errors keep the client.
    let e = c.query("FOR d IN nope RETURN d", &()).unwrap_err();
    assert_eq!(e.as_db().unwrap().num, 1203, "{e}");
    let e = c.query("RETURN @missing", &()).unwrap_err();
    assert_eq!(e.as_db().unwrap().status, 400);
    assert_eq!(c.query_scalar::<i64, _>("RETURN 1", &()).unwrap(), 1);

    // A streaming query, its batches made as they are read.
    let opts = QueryOptions { stream: true, batch_size: 50, ..Default::default() };
    assert_eq!(c.query_with("FOR d IN n RETURN d", &(), &opts).unwrap().finish().unwrap(), 250);
    drop_db(c, &db);
}

#[test]
fn graphs() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "graph");
    let edges = [EdgeDefinition { collection: "knows", from: &["people"], to: &["people"] }];
    c.create_graph("social", &edges, &["places"]).unwrap();
    let kinds: Vec<(String, bool)> =
        c.collections().unwrap().into_iter().map(|i| (i.name.clone(), i.is_edge())).collect();
    assert!(kinds.contains(&("knows".into(), true)) && kinds.contains(&("people".into(), false)), "{kinds:?}");
    c.execute("FOR k IN ['a', 'b'] INSERT {_key: k} INTO people", &()).unwrap();
    c.execute("INSERT {_from: 'people/a', _to: 'people/b'} INTO knows", &()).unwrap();
    let reached: String =
        c.query_scalar("FOR v IN 1..1 OUTBOUND 'people/a' GRAPH 'social' RETURN v._key", &()).unwrap();
    assert_eq!(reached, "b");
    c.drop_graph("social", true).unwrap();
    assert!(c.collections().unwrap().is_empty());
    c.create_collection("e", &CollectionOptions { edge: true, wait_for_sync: true }).unwrap();
    assert!(c.collections().unwrap()[0].is_edge());
    drop_db(c, &db);
}

#[test]
fn connections() {
    let Some(url) = url() else { return };
    let mut config: Config = url.parse().unwrap();
    config.read_timeout(Duration::from_secs(5));
    let mut c = Conn::connect_config(&config).unwrap();
    assert_eq!(c.database(), "_system");
    assert!(c.check_conn());
    assert!(c.use_database("a/b").is_err());

    // A wrong password, a missing database.
    let mut bad = config.clone();
    bad.user("root", "wrong");
    let e = Conn::connect_config(&bad).unwrap_err();
    assert_eq!(e.as_db().map(|d| d.status), Some(401), "{e}");
    let mut missing = config.clone();
    missing.database("dbio_no_such_db");
    assert!(Conn::connect_config(&missing).unwrap_err().is_not_found());

    // Nothing listening.
    let mut none = config.clone();
    none.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(2)));
    assert!(Conn::connect_config(&none).unwrap_err().is_fatal());

    // A query slower than the read timeout fails; the client opens another
    // connection for its next request.
    let mut slow = config.clone();
    slow.read_timeout(Duration::from_millis(300));
    let mut s = Conn::connect_config(&slow).unwrap();
    assert!(s.query_scalar::<i64, _>("RETURN SLEEP(1) || 1", &()).unwrap_err().is_fatal());
    assert_eq!(s.query_scalar::<i64, _>("RETURN 1", &()).unwrap(), 1);

    // A pool.
    let pool = dbio_arangodb::pool(&url, dbio_arangodb::PoolConfig::default()).unwrap();
    for _ in 0..3 {
        let mut p = pool.get().unwrap();
        assert_eq!(p.query_scalar::<i64, _>("RETURN 7", &()).unwrap(), 7);
    }
    c.close().unwrap();
}
