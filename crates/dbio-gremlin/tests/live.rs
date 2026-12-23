//! Tests against a running Gremlin Server with a TinkerGraph bound to `g`.
//! They are skipped unless GREMLIN_URL is set, e.g.
//! `gremlin://127.0.0.1:8182/gremlin`. Each test uses labels of its own.

use dbio_gremlin::{
    ByteBuffer, Bytes, Config, Conn, Edge, Error, List, Map, Path, PoolConfig, Props, RawJson, Uuid, Value, Vertex,
    status,
};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn url() -> Option<String> {
    std::env::var("GREMLIN_URL").ok().filter(|u| !u.is_empty())
}

fn conn() -> Option<Conn> {
    let u = url().or_else(|| {
        eprintln!("GREMLIN_URL not set; skipping");
        None
    })?;
    Some(Conn::connect(&u).unwrap())
}

/// A label of the test's own.
fn label(name: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    format!("{name}{}_{}", std::process::id() % 100_000, N.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

#[test]
fn connects_and_pings() {
    let Some(mut c) = conn() else { return };
    c.ping().unwrap();
    assert_eq!(c.query_one::<i64, _>("1 + 1", &()).unwrap(), 2);
    c.ping().unwrap();
    assert!(c.check_conn());
    c.close().unwrap();
}

#[test]
fn scalars_round_trip() {
    let Some(mut c) = conn() else { return };
    macro_rules! same {
        ($t:ty, $v:expr) => {{
            let v: $t = $v;
            let got: $t = c.query_one("x", &(("x", v.clone()),)).unwrap();
            assert_eq!(got, v, stringify!($t));
        }};
    }
    same!(bool, true);
    same!(i8, -7);
    same!(i16, -300);
    same!(i32, i32::MIN);
    same!(i64, i64::MAX);
    same!(u32, u32::MAX);
    same!(u64, u64::MAX);
    same!(f64, 1.5e300);
    same!(f64, 3.0);
    same!(f32, -2.25);
    same!(String, "a \"quoted\" \\ line\nwith ünïcödé, 日本, and 🦀".to_owned());
    same!(String, String::new());
    same!(Option<i64>, None);
    // A list a script returns is sent item by item: wrapped, it is one.
    let l: Vec<i64> = c.query_one("[x]", &(("x", vec![1i64, 2, 3]),)).unwrap();
    assert_eq!(l, [1, 2, 3]);
    let l: Vec<String> = c.query_one("[x]", &(("x", ["a", "b"]),)).unwrap();
    assert_eq!(l, ["a", "b"]);
    assert_eq!(c.execute("x", &(("x", [1, 2, 3, 4]),)).unwrap(), 4);
    let nan: f64 = c.query_one("x", &(("x", f64::NAN),)).unwrap();
    assert!(nan.is_nan());
    let inf: f64 = c.query_one("x", &(("x", f64::NEG_INFINITY),)).unwrap();
    assert_eq!(inf, f64::NEG_INFINITY);
    let t = UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
    same!(SystemTime, t);
    let b: Bytes = c.query_one("x", &(("x", ByteBuffer(&[0, 1, 2, 250, 255])),)).unwrap();
    assert_eq!(b.0, [0, 1, 2, 250, 255]);
    let u: String = c.query_one("x.toString()", &(("x", Uuid("41d2e28a-20a4-4ab0-b379-d810dede3786")),)).unwrap();
    assert_eq!(u, "41d2e28a-20a4-4ab0-b379-d810dede3786");
    let big: String = c.query_one("(x * 10).toString()", &(("x", u64::MAX),)).unwrap();
    assert_eq!(big, "184467440737095516150");
    let m: BTreeMap<String, i64> = c.query_one("[[a: 1, b: 2]]", &()).unwrap();
    assert_eq!(m, BTreeMap::from([("a".into(), 1), ("b".into(), 2)]));
    let m: BTreeMap<String, String> = c.query_one("[x]", &(("x", Props(&[("k", &"v"), ("é", &"ü")])),)).unwrap();
    assert_eq!(m, BTreeMap::from([("k".into(), "v".into()), ("é".into(), "ü".into())]));
    let d: f64 = c.query_one("0.1G", &()).unwrap();
    assert_eq!(d, 0.1);
    assert_eq!(c.query_one::<Option<i64>, _>("null", &()).unwrap(), None);
    assert!(c.query_opt::<i64, _>("[]", &()).unwrap().is_none());
}

#[test]
fn values_are_lent() {
    let Some(mut c) = conn() else { return };
    let mut r = c.submit("['x\\ty', 'plain', [1, 'two', [three: 3]], 2.5d]", &()).unwrap();
    let v = r.next().unwrap().unwrap();
    assert_eq!(v.get::<&str>().unwrap(), "x\ty");
    let v = r.next().unwrap().unwrap();
    assert_eq!(v.get::<&str>().unwrap(), "plain");
    {
        let l: List = r.next_as().unwrap().unwrap();
        let mut it = l.iter();
        assert_eq!(it.next().unwrap().unwrap().get::<i64>().unwrap(), 1);
        assert_eq!(it.next().unwrap().unwrap().get::<&str>().unwrap(), "two");
        let m: Map = it.next().unwrap().unwrap().get().unwrap();
        assert_eq!(m.get::<i64>("three").unwrap(), 3);
    }
    assert!(matches!(r.next().unwrap(), Some(Value::Float(2.5))));
    assert!(r.next().unwrap().is_none());
    assert!(r.next().unwrap().is_none());
}

#[test]
fn graph_elements() {
    let Some(mut c) = conn() else { return };
    let l = label("person");
    let e = label("knows");
    let script = "a = g.addV(l).property('name', 'ada').property('age', 36).next(); \
                  b = g.addV(l).property('name', 'bob').property('nick', 'b1').property('nick', 'b2').next(); \
                  g.V(a).addE(e).to(b).property('weight', 0.5d).property('since', 2020).iterate(); a.id()";
    let a: i64 = c.query_one(script, &(("l", l.as_str()), ("e", e.as_str()))).unwrap();

    let mut r = c.submit("g.V().hasLabel(l).order().by('name')", &(("l", l.as_str()),)).unwrap();
    let v: Vertex = r.next_as().unwrap().unwrap();
    assert_eq!(v.label(), l);
    assert_eq!(v.id().unwrap().get::<i64>().unwrap(), a);
    assert_eq!(v.value::<&str>("name").unwrap(), "ada");
    assert_eq!(v.value::<i32>("age").unwrap(), 36);
    assert_eq!(v.value::<Option<i32>>("missing").unwrap(), None);
    let v: Vertex = r.next_as().unwrap().unwrap();
    let nicks: Vec<&str> = v
        .properties()
        .filter_map(|p| p.ok())
        .filter(|p| p.label() == "nick")
        .map(|p| p.value().unwrap().get().unwrap())
        .collect();
    assert_eq!(nicks, ["b1", "b2"]);
    assert!(r.next().unwrap().is_none());

    let mut r = c.submit("g.E().hasLabel(e)", &(("e", e.as_str()),)).unwrap();
    let ed: Edge = r.next_as().unwrap().unwrap();
    assert_eq!(ed.label(), e);
    assert_eq!(ed.out_v().unwrap().get::<i64>().unwrap(), a);
    assert_eq!((ed.out_v_label(), ed.in_v_label()), (l.as_str(), l.as_str()));
    assert_eq!(ed.value::<f64>("weight").unwrap(), 0.5);
    assert_eq!(ed.value::<i32>("since").unwrap(), 2020);

    // An element's id goes back as a binding as it came.
    let mut r = c.submit("g.V(a).outE().inV().path()", &(("a", a),)).unwrap();
    let p: Path = r.next_as().unwrap().unwrap();
    let objs: Vec<Value> = p.objects().unwrap().iter().map(|v| v.unwrap()).collect();
    assert_eq!(objs.len(), 3);
    assert!(matches!(objs[0], Value::Vertex(_)));
    assert!(matches!(objs[1], Value::Edge(_)));
    let b = match objs[2] {
        Value::Vertex(b) => b,
        v => panic!("{v:?}"),
    };
    let id = b.id_json().as_str().to_owned();
    let name: String = c.query_one("g.V(vid).values('name')", &(("vid", RawJson::new(&id).unwrap()),)).unwrap();
    assert_eq!(name, "bob");

    let mut r = c.submit("g.V(a).valueMap()", &(("a", a),)).unwrap();
    let m: Map = r.next_as().unwrap().unwrap();
    assert_eq!(m.get::<Vec<i64>>("age").unwrap(), [36]);
    let names: Vec<String> = c.query_all("g.V().hasLabel(l).values('name')", &(("l", l.as_str()),)).unwrap();
    assert_eq!(names.len(), 2);
    c.execute("g.V().hasLabel(l).drop()", &(("l", l.as_str()),)).unwrap();
}

#[test]
fn results_come_in_batches() {
    let Some(mut c) = conn() else { return };
    // The server sends 64 results a message by default.
    let n = c.execute("(1..1000)", &()).unwrap();
    assert_eq!(n, 1000);
    let mut sum = 0;
    let n = c
        .for_each("(1..1000)", &(), |v| {
            sum += v.get::<i64>()?;
            Ok(())
        })
        .unwrap();
    assert_eq!((n, sum), (1000, 500_500));
    let all: Vec<i64> = c.query_all("(1..1000)", &()).unwrap();
    assert_eq!(all.len(), 1000);
    assert_eq!(all[999], 1000);

    // Results let go of part-way are read off before the next script.
    let mut r = c.submit("(1..1000)", &()).unwrap();
    assert_eq!(r.next_as::<i64>().unwrap(), Some(1));
    assert_eq!(c.query_one::<i64, _>("7", &()).unwrap(), 7);
    let mut r = c.submit("(1..1000)", &()).unwrap();
    for _ in 0..100 {
        r.next().unwrap().unwrap();
    }
    c.ping().unwrap();
    assert_eq!(c.query_one::<i64, _>("8", &()).unwrap(), 8);

    // An error from the closure ends the calls, and the connection goes on.
    let mut seen = 0;
    let e = c
        .for_each("(1..1000)", &(), |_| {
            seen += 1;
            if seen == 10 { Err(Error::Usage("stop")) } else { Ok(()) }
        })
        .unwrap_err();
    assert!(matches!(e, Error::Usage("stop")));
    assert_eq!(c.query_one::<i64, _>("9", &()).unwrap(), 9);
}

#[test]
fn no_and_too_many_results() {
    let Some(mut c) = conn() else { return };
    assert!(matches!(c.query_one::<i64, _>("[]", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_one::<i64, _>("[1, 2]", &()), Err(Error::TooManyRows)));
    assert_eq!(c.execute("g.V().hasLabel('nothing_here').drop()", &()).unwrap(), 0);
    assert_eq!(c.query_one::<i64, _>("3", &()).unwrap(), 3);
}

#[test]
fn server_errors_keep_the_connection() {
    let Some(mut c) = conn() else { return };
    let e = c.execute("this is not groovy (", &()).unwrap_err();
    let s = e.as_server().unwrap_or_else(|| panic!("{e:?}"));
    assert_eq!(s.code, status::SCRIPT_EVALUATION_ERROR);
    assert!(!s.message.is_empty());
    let e = c.execute("throw new IllegalStateException('boom')", &()).unwrap_err();
    let s = e.as_server().unwrap();
    assert!(s.message.contains("boom"), "{s:?}");
    assert!(s.exceptions.iter().any(|x| x.contains("IllegalStateException")), "{s:?}");
    assert!(!c.is_closed());
    assert_eq!(c.query_one::<i64, _>("4", &()).unwrap(), 4);
}

#[test]
fn evaluation_timeout() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.evaluation_timeout(Some(Duration::from_millis(200)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let e = c.execute("Thread.sleep(3000); 1", &()).unwrap_err();
    assert_eq!(e.code(), Some(status::SERVER_TIMEOUT), "{e:?}");
    assert_eq!(c.query_one::<i64, _>("5", &()).unwrap(), 5);
}

#[test]
fn io_timeout_closes() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.io_timeout(Some(Duration::from_millis(300)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let e = c.execute("Thread.sleep(1500); 1", &()).unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e:?}");
    assert!(c.is_closed());
    assert!(matches!(c.ping(), Err(Error::Closed)));
}

#[test]
fn connect_failures() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.path("/nothing-here");
    assert!(matches!(Conn::connect_config(&cfg), Err(Error::Upgrade(_)) | Err(Error::Io(_))));
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", 1).connect_timeout(Some(Duration::from_secs(2)));
    assert!(matches!(Conn::connect_config(&cfg), Err(Error::Io(_))));
}

#[test]
fn traversal_source_alias() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.traversal_source("g");
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.query_one::<i64, _>("g.inject(6)", &()).unwrap(), 6);
    cfg.traversal_source("no_such_source");
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(c.execute("g.inject(1)", &()).unwrap_err().as_server().is_some());
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let p = dbio_gremlin::pool(&u, PoolConfig::default()).unwrap();
    std::thread::scope(|s| {
        for t in 0..4 {
            let p = &p;
            s.spawn(move || {
                for i in 0..20i64 {
                    let mut c = p.get().unwrap();
                    let v: i64 = c.query_one("x + 1", &(("x", i * t),)).unwrap();
                    assert_eq!(v, i * t + 1);
                }
            });
        }
    });
}

#[test]
fn bytecode_traversals() {
    use dbio_gremlin::{Bytecode, Enum, P};
    let Some(mut c) = conn() else { return };
    let l = label("bc");
    let mut t = Bytecode::new();
    for (name, age) in [("ada", 36), ("bob", 25), ("cy", 41)] {
        t.clear().step("addV", &[&l.as_str()]).step("property", &[&"name", &name]).step("property", &[&"age", &age]);
        assert_eq!(c.traverse_execute(&t).unwrap(), 1);
    }
    // has(label, 'age', gt(30)).order().by('name', desc).values('name')
    t.clear()
        .step("V", &[])
        .step("has", &[&l.as_str(), &"age", &P::gt(&30)])
        .step("order", &[])
        .step("by", &[&"name", &Enum::order("desc")])
        .step("values", &[&"name"]);
    assert_eq!(c.traverse_all::<String>(&t).unwrap(), ["cy", "ada"]);
    // Text predicates, ranges and and/or.
    t.clear().step("V", &[]).step("has", &[&l.as_str(), &"name", &P::starting_with(&"b")]).step("values", &[&"age"]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 25);
    let (lo, hi) = (P::gte(&30), P::lt(&40));
    t.clear().step("V", &[]).step("has", &[&l.as_str(), &"age", &P::and(&lo, &hi)]).step("count", &[]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 1);
    t.clear().step("V", &[]).step("has", &[&l.as_str(), &"name", &P::within(&["ada", "cy", "zed"])]).step("count", &[]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 2);
    t.clear().step("V", &[]).step("has", &[&l.as_str(), &"age", &P::between(&20, &37)]).step("count", &[]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 2);
    // An anonymous traversal as an argument, and T tokens.
    let mut adult = Bytecode::new();
    adult.step("has", &[&"age", &P::gt(&30)]);
    t.clear()
        .step("V", &[])
        .step("hasLabel", &[&l.as_str()])
        .step("where", &[&adult])
        .step("group", &[])
        .step("by", &[&Enum::t("label")])
        .step("by", &[&"name"]);
    let n = c
        .traverse_for_each(&t, |v| {
            let m: Map = v.get()?;
            assert_eq!(m.len(), 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(n, 1);
    // A source instruction.
    t.clear().source("withSideEffect", &[&"k", &7]).step("inject", &[&1]).step("select", &[&"k"]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 7);
    // Results read one by one, through an anonymous traversal.
    t.clear().step("V", &[]).step("hasLabel", &[&l.as_str()]).step("values", &[&"age"]).step(
        "map",
        &[&{
            let mut b = Bytecode::new();
            b.step("constant", &[&"x"]);
            b
        }],
    );
    let mut r = c.traverse(&t).unwrap();
    let mut n = 0;
    while let Some(v) = r.next().unwrap() {
        assert_eq!(v.get::<&str>().unwrap(), "x");
        n += 1;
    }
    assert_eq!(n, 3);
    // A step the server does not know: its error, and the connection lives.
    t.clear().step("V", &[]).step("noSuchStep", &[]);
    let e = c.traverse_execute(&t).unwrap_err();
    assert!(matches!(e, Error::Server(_)), "{e:?}");
    // An empty traversal is refused before anything is sent.
    t.clear();
    assert!(matches!(c.traverse_execute(&t), Err(Error::Usage(_))));
    assert_eq!(c.query_one::<i64, _>("1", &()).unwrap(), 1);
    c.execute("g.V().hasLabel(l).drop()", &(("l", l.as_str()),)).unwrap();
}

#[test]
fn sessions_keep_variables() {
    let Some(mut c) = conn() else { return };
    assert!(!c.in_session());
    // Without a session, a script's variables are gone after it.
    c.execute("x = 41", &()).unwrap();
    assert!(c.query_one::<i64, _>("x + 1", &()).is_err());
    c.begin_session(true).unwrap();
    assert!(matches!(c.begin_session(true), Err(Error::Usage(_))));
    assert!(c.in_session());
    c.execute("x = 41", &()).unwrap();
    assert_eq!(c.query_one::<i64, _>("x + 1", &()).unwrap(), 42);
    // Bytecode runs in the session too.
    let mut t = dbio_gremlin::Bytecode::new();
    t.step("inject", &[&5]);
    assert_eq!(c.traverse_one::<i64>(&t).unwrap(), 5);
    c.end_session().unwrap();
    assert!(!c.in_session());
    assert!(c.query_one::<i64, _>("x + 1", &()).is_err());
    // A session with nothing sent ends without a round trip; commit needs one.
    c.begin_session(false).unwrap();
    c.end_session().unwrap();
    assert!(matches!(c.commit(), Err(Error::Usage(_))));
    assert_eq!(c.query_one::<i64, _>("2", &()).unwrap(), 2);
}

/// Commit and rollback need a graph with transactions: a server started
/// with conf/gremlin-server-transaction.yaml, at GREMLIN_TX_URL.
#[test]
fn transactions_commit_and_roll_back() {
    let Some(u) = std::env::var("GREMLIN_TX_URL").ok().filter(|u| !u.is_empty()) else {
        eprintln!("GREMLIN_TX_URL not set; skipping");
        return;
    };
    let mut c = Conn::connect(&u).unwrap();
    let mut other = Conn::connect(&u).unwrap();
    let l = label("tx");
    let count = "g.V().hasLabel(l).count()";
    c.begin_session(false).unwrap();
    c.execute("g.addV(l)", &(("l", l.as_str()),)).unwrap();
    // Not seen outside the session before the commit.
    assert_eq!(other.query_one::<i64, _>(count, &(("l", l.as_str()),)).unwrap(), 0);
    c.commit().unwrap();
    assert_eq!(other.query_one::<i64, _>(count, &(("l", l.as_str()),)).unwrap(), 1);
    // Bytecode in the transaction, rolled back.
    let mut t = dbio_gremlin::Bytecode::new();
    t.step("addV", &[&l.as_str()]);
    c.traverse_execute(&t).unwrap();
    assert_eq!(c.query_one::<i64, _>(count, &(("l", l.as_str()),)).unwrap(), 2);
    c.rollback().unwrap();
    assert_eq!(c.query_one::<i64, _>(count, &(("l", l.as_str()),)).unwrap(), 1);
    // What is left open when the session ends is rolled back.
    c.execute("g.addV(l)", &(("l", l.as_str()),)).unwrap();
    c.end_session().unwrap();
    assert_eq!(other.query_one::<i64, _>(count, &(("l", l.as_str()),)).unwrap(), 1);
    // A session that manages its transactions commits each request.
    c.begin_session(true).unwrap();
    c.execute("g.addV(l)", &(("l", l.as_str()),)).unwrap();
    assert_eq!(other.query_one::<i64, _>(count, &(("l", l.as_str()),)).unwrap(), 2);
    c.end_session().unwrap();
    other.execute("g.V().hasLabel(l).drop()", &(("l", l.as_str()),)).unwrap();
}

#[test]
fn upgrade_is_signed() {
    let Some(u) = url() else { return };
    let mut config: Config = u.parse().unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let s = seen.clone();
    config.sign_upgrade(move |host, path| {
        *s.lock().unwrap() = format!("{host}{path}");
        vec![("X-Test".into(), "1".into())]
    });
    // A Gremlin Server takes the extra headers, and Neptune's signature.
    config.aws_sigv4("us-east-1", "neptune-db", "AKIDEXAMPLE", "secret", Some("token"));
    let mut c = Conn::connect_config(&config).unwrap();
    assert_eq!(c.query_one::<i64, _>("3", &()).unwrap(), 3);
    assert!(seen.lock().unwrap().ends_with(":8182/gremlin"), "{}", seen.lock().unwrap());
    // A header that cannot be written is refused.
    config.sign_upgrade(|_, _| vec![("Bad Name".into(), "x".into())]);
    assert!(matches!(Conn::connect_config(&config), Err(Error::Config(_))));
}

#[test]
fn pooled_sessions_are_not_reused() {
    let Some(u) = url() else { return };
    let pool = dbio_gremlin::pool(&u, PoolConfig::default()).unwrap();
    {
        let mut c = pool.get().unwrap();
        c.begin_session(true).unwrap();
        c.execute("y = 1", &()).unwrap();
    }
    let mut c = pool.get().unwrap();
    assert!(!c.in_session());
    assert!(c.query_one::<i64, _>("y", &()).is_err());
}

#[test]
fn poll_stream() {
    use dbio_gremlin::{Op, PollOptions};
    let Some(mut c) = conn() else { return };
    let l = label("pollev");
    let add = "g.addV(l).property('seq', s).property('k', k).property('gone', d)";
    for i in 0..8i64 {
        c.execute(add, &(("l", l.as_str()), ("s", i / 2), ("k", format!("k{i}").as_str()), ("d", i == 5))).unwrap();
    }
    let mut o = PollOptions::vertices(&l, "seq");
    o.tiebreak("k").deleted("gone").from_beginning().batch(3).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut last = None;
    for i in 0..8i64 {
        let ch = s.next().unwrap();
        assert_eq!(ch.table().table, l);
        assert_eq!(ch.op(), if i == 5 { Op::Delete } else { Op::Insert });
        let Value::Vertex(v) = ch.element() else { panic!("{:?}", ch.element()) };
        assert_eq!(v.value::<i64>("seq").unwrap(), i / 2);
        assert_eq!(v.value::<&str>("k").unwrap(), format!("k{i}"));
        let mut text = String::new();
        ch.write_position(&mut text).unwrap();
        assert_eq!(text, format!("[{},\"k{i}\"]", i / 2));
        assert_eq!(ch.position().to_string(), text);
        last = Some(ch.position());
    }
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    s.conn().execute(add, &(("l", l.as_str()), ("s", 9i64), ("k", "k9"), ("d", false))).unwrap();
    let ch = s.next_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(ch.position().to_string(), "[9,\"k9\"]");
    let c = s.into_conn();

    // Resumes after a saved position.
    let mut o = PollOptions::vertices(&l, "seq");
    o.tiebreak("k").after(last.unwrap()).replacing().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let ch = s.next().unwrap();
    assert_eq!(ch.op(), Op::Replace);
    assert_eq!(ch.position().to_string(), "[9,\"k9\"]");
    let c = s.into_conn();

    // From now: only what comes after, ordered by element id by default.
    let mut o = PollOptions::vertices(&l, "seq");
    o.interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    s.conn().execute(add, &(("l", l.as_str()), ("s", 10i64), ("k", "k10"), ("d", false))).unwrap();
    let Value::Vertex(v) = s.next().unwrap().element() else { panic!() };
    assert_eq!(v.value::<&str>("k").unwrap(), "k10");
    let c = s.into_conn();

    // A filter, and edges.
    let mut o = PollOptions::vertices(&l, "seq");
    let mut f = dbio_gremlin::Bytecode::new();
    f.step("has", &[&"k", &"k3"]);
    o.filter(f).from_beginning().interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    assert_eq!(s.next().unwrap().position().to_string().split(',').next(), Some("[1"));
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    let mut c = s.into_conn();
    let e = label("polled");
    c.execute(
        "g.V().hasLabel(l).as('a').V().hasLabel(l).has('seq', 0).addE(e).from('a').property('seq', 1)",
        &(("l", l.as_str()), ("e", e.as_str())),
    )
    .unwrap();
    let mut o = PollOptions::edges(&e, "seq");
    o.from_beginning().batch(4).interval(Duration::from_millis(20));
    let mut s = c.poll_stream(&o).unwrap();
    let mut n = 0;
    while let Some(ch) = s.next_timeout(Duration::from_millis(200)).unwrap() {
        assert!(matches!(ch.element(), Value::Edge(_)));
        n += 1;
    }
    assert_eq!(n, 10 * 2);
    let mut c = s.into_conn();
    c.execute("g.V().hasLabel(l).drop()", &(("l", l.as_str()),)).unwrap();

    assert!(matches!(c.poll_stream(&PollOptions::vertices("", "seq")), Err(Error::Usage(_))));
}
