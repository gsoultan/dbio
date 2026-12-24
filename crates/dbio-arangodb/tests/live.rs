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

#[test]
fn many_documents_and_import() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "many");
    c.create_collection("items", &CollectionOptions::default()).unwrap();
    let w = WriteOptions::default();
    let made =
        c.create_documents("items", r#"[{"_key":"a","n":1},{"_key":"b","n":2},{"_key":"a","n":3}]"#, &w).unwrap();
    assert_eq!(made.errors, 1, "{}", made.json);
    assert!(made.json.contains("\"_key\":\"b\""));
    let up = c.update_documents("items", r#"[{"_key":"a","m":true},{"_key":"zz","m":true}]"#, &w).unwrap();
    assert_eq!(up.errors, 1);
    let rep = c.replace_documents("items", r#"[{"_key":"b","n":20}]"#, &w).unwrap();
    assert_eq!(rep.errors, 0);
    let n: i64 = c.query_scalar("RETURN DOCUMENT('items/b').n", &()).unwrap();
    assert_eq!(n, 20);
    let gone = c.remove_documents("items", r#"["a",{"_key":"b"},"nope"]"#, &w).unwrap();
    assert_eq!(gone.errors, 1);
    assert!(c.create_documents("items", "{}", &w).is_err());

    let lines = "{\"_key\":\"x\",\"v\":1}\n{\"_key\":\"y\",\"v\":2}\n\n{\"_key\":\"x\",\"v\":3}\n";
    let st = c.import("items", lines, &dbio_arangodb::ImportOptions::default()).unwrap();
    assert_eq!((st.created, st.errors, st.empty), (2, 1, 1));
    let opts = dbio_arangodb::ImportOptions { on_duplicate: dbio_arangodb::OnDuplicate::Update, ..Default::default() };
    let st = c.import("items", "{\"_key\":\"x\",\"w\":9}\n", &opts).unwrap();
    assert_eq!(st.updated, 1);
    let opts = dbio_arangodb::ImportOptions { overwrite: true, ..Default::default() };
    let st = c.import("items", "{\"_key\":\"only\"}\n", &opts).unwrap();
    assert_eq!(st.created, 1);
    let n: i64 = c.query_scalar("RETURN LENGTH(items)", &()).unwrap();
    assert_eq!(n, 1);
    drop_db(c, &db);
}

#[test]
fn transactions() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "trx");
    c.create_collection("acc", &CollectionOptions::default()).unwrap();
    let opts = dbio_arangodb::TransactionOptions { write: &["acc"], ..Default::default() };
    let id = c.begin_transaction(&opts).unwrap().to_owned();
    assert!(!id.is_empty());
    assert!(c.begin_transaction(&opts).is_err());
    c.create_document("acc", r#"{"_key":"k1","v":1}"#, &WriteOptions::default()).unwrap();
    c.execute("INSERT {_key: 'k2', v: 2} INTO acc", &()).unwrap();
    // Not seen outside the transaction.
    let mut other = Conn::connect_config(&{
        let mut cfg: Config = url.parse().unwrap();
        cfg.database(&db);
        cfg
    })
    .unwrap();
    assert_eq!(other.query_scalar::<i64, _>("RETURN LENGTH(acc)", &()).unwrap(), 0);
    c.commit().unwrap();
    assert!(c.transaction_id().is_empty());
    assert_eq!(other.query_scalar::<i64, _>("RETURN LENGTH(acc)", &()).unwrap(), 2);
    c.begin_transaction(&opts).unwrap();
    c.execute("INSERT {_key: 'k3'} INTO acc", &()).unwrap();
    c.abort().unwrap();
    assert!(c.commit().is_err());
    assert_eq!(other.query_scalar::<i64, _>("RETURN LENGTH(acc)", &()).unwrap(), 2);
    // A JavaScript transaction.
    let r = c
        .js_transaction(
            "function (p) { const db = require('@arangodb').db; db.acc.insert({_key: p.k}); return db.acc.count(); }",
            r#"{"k":"k9"}"#,
            &opts,
        )
        .unwrap();
    assert_eq!(r, "3");
    assert!(c.js_transaction("function () { throw 'no'; }", "", &opts).is_err());
    other.close().unwrap();
    drop_db(c, &db);
}

#[test]
fn views() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "views");
    c.create_collection("docs", &CollectionOptions::default()).unwrap();
    c.create_view("search", "arangosearch", r#"{"links":{"docs":{"includeAllFields":true}}}"#).unwrap();
    c.create_view("bare", "arangosearch", "").unwrap();
    let names: Vec<String> = c.views().unwrap().into_iter().map(|v| v.name).collect();
    assert!(names.contains(&"search".into()) && names.contains(&"bare".into()));
    assert!(c.view_properties("search").unwrap().contains("\"docs\""));
    c.update_view("bare", r#"{"cleanupIntervalStep":3}"#).unwrap();
    assert!(c.view_properties("bare").unwrap().contains("\"cleanupIntervalStep\":3"));
    c.replace_view("bare", r#"{"links":{"docs":{}}}"#).unwrap();
    c.execute("INSERT {text: 'hello world'} INTO docs", &()).unwrap();
    let mut found = 0;
    for _ in 0..50 {
        found = c
            .query_scalar::<i64, _>("RETURN LENGTH(FOR d IN search SEARCH ANALYZER(d.text == 'hello world', 'identity') OPTIONS {waitForSync: true} RETURN d)", &())
            .unwrap();
        if found == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(found, 1);
    assert!(c.create_view("x", "arangosearch", "[1]").is_err());
    c.drop_view("bare").unwrap();
    c.drop_view("search").unwrap();
    assert!(c.views().unwrap().is_empty());
    drop_db(c, &db);
}

#[test]
fn coordinator_failover() {
    let Some(url) = url() else { return };
    // A first coordinator that is not there, then the real one.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = dead.local_addr().unwrap().port();
    drop(dead);
    let rest = url.split_once("://").unwrap().1;
    let (auth, hostpath) = rest.rsplit_once('@').map_or(("", rest), |(a, h)| (a, h));
    let target = hostpath.split('/').next().unwrap();
    let both = format!("arangodb://{auth}@127.0.0.1:{port},{target}/_system");
    let mut cfg: Config = both.parse().unwrap();
    cfg.connect_timeout(Some(Duration::from_secs(2)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.query_scalar::<i64, _>("RETURN 1", &()).unwrap(), 1);
    c.close().unwrap();
}

#[test]
fn poll_stream() {
    use dbio_arangodb::{Op, PollOptions, PollPosition};
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "poll");
    c.create_collection("ev", &CollectionOptions::default()).unwrap();
    c.execute("FOR i IN 0..2 INSERT {_key: CONCAT('old', i), seq: i} INTO ev", &()).unwrap();
    let open = |o: &PollOptions| {
        let mut s = Conn::connect(&url).unwrap();
        s.use_database(&db).unwrap();
        s.poll_stream(o).unwrap()
    };
    let mut o = PollOptions::new("ev", "seq");
    o.interval(Duration::from_millis(20)).batch(2).deleted("gone");
    let mut now = open(&o);
    let mut all = open(o.clone().from_beginning());
    assert!(now.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    // Ties on the cursor, more than a batch of them; the last a soft delete.
    c.execute(
        "FOR x IN [[5,'n0'],[5,'n1'],[5,'n2'],[6,'n3'],[7,'n4']] INSERT {_key: x[1], seq: x[0], gone: x[1] == 'n4'} INTO ev",
        &(),
    )
    .unwrap();
    let mut seen = Vec::new();
    for _ in 0..5 {
        let ch = now.next_timeout(Duration::from_secs(5)).unwrap().expect("a change");
        assert_eq!(ch.table().table, "ev");
        assert!(ch.json().contains("\"seq\""));
        let mut p = String::new();
        ch.write_position(&mut p).unwrap();
        assert_eq!(p, ch.position().to_string());
        seen.push((p, ch.op()));
    }
    assert_eq!(
        seen,
        [
            (r#"[5,"n0"]"#.to_string(), Op::Insert),
            (r#"[5,"n1"]"#.to_string(), Op::Insert),
            (r#"[5,"n2"]"#.to_string(), Op::Insert),
            (r#"[6,"n3"]"#.to_string(), Op::Insert),
            (r#"[7,"n4"]"#.to_string(), Op::Delete),
        ]
    );
    assert!(now.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut n = 0;
    while all.next_timeout(Duration::from_millis(300)).unwrap().is_some() {
        n += 1;
    }
    assert_eq!(n, 8);
    let p: PollPosition = r#"[5,"n2"]"#.parse().unwrap();
    let mut again = open(o.clone().after(p).replacing());
    let ch = again.next().unwrap();
    assert_eq!((ch.position().to_string(), ch.op()), (r#"[6,"n3"]"#.to_string(), Op::Replace));
    // A filter, and a bad attribute name.
    let mut f = o.clone();
    f.from_beginning().filter("d.seq >= 6");
    assert_eq!(open(&f).next().unwrap().position().to_string(), r#"[6,"n3"]"#);
    let mut s = Conn::connect(&url).unwrap();
    s.use_database(&db).unwrap();
    assert!(s.poll_stream(&PollOptions::new("ev", "seq; REMOVE")).is_err());
    drop((now, all, again));
    drop_db(c, &db);
}

#[test]
fn velocypack_reads_as_json_does() {
    let Some(url) = url() else { return };
    let (mut c, db) = fresh(&url, "vpack");
    let mut config: Config = url.parse().unwrap();
    config.database(&db).format(dbio_arangodb::Format::VelocyPack);
    let mut v = Conn::connect_config(&config).unwrap();
    assert_eq!(v.version().unwrap(), c.version().unwrap());
    c.create_collection("t", &CollectionOptions::default()).unwrap();
    let doc = r#"{"_key":"k","s":"h\"i é \n","n":{"x":[1.5,null,true,"é"]},"big":18446744073709551615,"neg":-5,"d":3.0,"f":0.1,"e":[],"o":{}}"#;
    let m = v.create_document("t", doc, &WriteOptions { return_new: true, ..Default::default() }).unwrap();
    assert_eq!((m.key, m.id), ("k", "t/k"));
    assert!(m.new.contains(r#""s":"h\"i é \n""#), "{}", m.new);
    let rev = m.rev.to_owned();
    assert_eq!(v.read_document("t", "k").unwrap().rev, rev);
    let aql = "FOR d IN t RETURN MERGE(UNSET(d, '_rev'), {third: 1/3, many: 1..3, now: DATE_NOW() > 0, long: CONCAT(d.s, '0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789')})";
    let mut a = c.query(aql, &()).unwrap();
    let ra = a.next().unwrap().unwrap();
    let keys: Vec<String> = (0..ra.len()).map(|i| ra.key(i).unwrap().to_owned()).collect();
    let vals: Vec<String> = (0..ra.len()).map(|i| format!("{:?}", ra.value(i).unwrap())).collect();
    let mut b = v.query(aql, &()).unwrap();
    let rb = b.next().unwrap().unwrap();
    assert_eq!(rb.len(), keys.len());
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(rb.key(i).unwrap(), k);
        let (want, got) = (&vals[i], format!("{:?}", rb.value(i).unwrap()));
        // Nested values are the same JSON, give or take how a number or a
        // non-ASCII letter is written.
        let want = want.replace(".0,", ",").replace("\\\\u00E9", "é");
        assert_eq!(got.replace(".0,", ","), want, "{k}");
    }
    assert_eq!(rb.get::<&str, _>("s").unwrap(), "h\"i é \n");
    assert_eq!(rb.get::<i64, _>("d").unwrap(), 3);
    assert!(rb.json().starts_with(r#"{"_key":"k","#) || rb.json().contains(r#""_key":"k""#));
    // Batches by the cursor, and an error.
    let mut n = 0;
    let mut cur = v
        .query_with(
            "FOR i IN 1..2500 RETURN {i, s: TO_STRING(i)}",
            &(),
            &QueryOptions { batch_size: 1000, count: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(cur.count(), Some(2500));
    while let Some(r) = cur.next().unwrap() {
        n += r.get::<i64, _>("i").unwrap();
        assert_eq!(r.get::<String, _>("s").unwrap(), r.get::<i64, _>("i").unwrap().to_string());
    }
    assert_eq!(n, 2500 * 2501 / 2);
    assert!(cur.extra().contains("stats"));
    let e = v.read_document("t", "missing").unwrap_err();
    assert!(e.is_not_found(), "{e}");
    assert!(v.request("GET", "/_api/version", "").unwrap().contains("\"version\""));
    v.close().unwrap();
    drop_db(c, &db);
}
