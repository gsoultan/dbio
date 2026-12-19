//! Apache Cassandra commit-log CDC against a running node. Skipped unless
//! CASSANDRA_URL and CASSANDRA_CDC_DIR are set: a node with
//! `cdc_enabled: true` whose `cdc_raw` directory is readable here, e.g.
//! `CASSANDRA_URL=cassandra://cassandra:cassandra@127.0.0.1:9042/dbio_test`.

use dbio_cassandra::cdc::{CommitLogOptions, CommitLogPosition, LogChange, LogEvent, LogKind, Op};
use dbio_cassandra::{BatchKind, CommitLogStream, Conn, CqlDuration, Date, Udt, Uuid};
use std::collections::BTreeMap;
use std::net::IpAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn setup() -> Option<(Conn, String)> {
    let url = std::env::var("CASSANDRA_URL").ok().filter(|u| !u.is_empty());
    let dir = std::env::var("CASSANDRA_CDC_DIR").ok().filter(|u| !u.is_empty());
    match (url, dir) {
        (Some(u), Some(d)) => Some((Conn::connect(&u).unwrap(), d)),
        _ => {
            eprintln!("CASSANDRA_URL or CASSANDRA_CDC_DIR not set; skipping");
            None
        }
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// A range deletion's bound: inclusive, and c1.
type Bound = Option<(bool, i32)>;

/// A change, owned, to compare.
#[derive(Clone, Debug, PartialEq)]
struct Seen {
    table: String,
    op: Op,
    kind: LogKind,
    key: Vec<String>,
    written: BTreeMap<String, String>,
    removed: Vec<String>,
    range: Option<(Bound, Bound)>,
}

fn show(c: &LogChange<'_>, name: &str, raw: &[u8]) -> String {
    match name {
        "v" | "st" | "c2" => c.get::<String>(name).unwrap(),
        "n" => c.get::<i64>(name).unwrap().to_string(),
        "d" => c.get::<f64>(name).unwrap().to_string(),
        "b" => c.get::<bool>(name).unwrap().to_string(),
        "u" => format!("{:?}", c.get::<Uuid>(name).unwrap()),
        "ts" => c.get::<SystemTime>(name).unwrap().duration_since(UNIX_EPOCH).unwrap().as_millis().to_string(),
        "dt" => format!("{:?}", c.get::<Date>(name).unwrap()),
        "tm" => format!("{:?}", c.get::<Duration>(name).unwrap()),
        "si" => c.get::<i16>(name).unwrap().to_string(),
        "ti" => c.get::<i8>(name).unwrap().to_string(),
        "ip" => c.get::<IpAddr>(name).unwrap().to_string(),
        "dur" => format!("{:?}", c.get::<CqlDuration>(name).unwrap()),
        "l" | "fl" => format!("{:?}", c.get::<Vec<i32>>(name).unwrap()),
        "s" => format!("{:?}", c.get::<Vec<String>>(name).unwrap()),
        "m" => format!("{:?}", c.get::<BTreeMap<String, i32>>(name).unwrap()),
        "a" | "fa" => {
            let u: Udt<'_> = c.get(name).unwrap();
            let street: Option<String> = u.get("street").unwrap();
            let zip: Option<i32> = u.get("zip").unwrap();
            format!("{street:?} {zip:?}")
        }
        "tu" => format!("{:?}", c.get::<(i32, String)>(name).unwrap()),
        "vec" => format!("{:?}", c.get::<Vec<f32>>(name).unwrap()),
        w if w.starts_with('w') => c.get::<i32>(name).unwrap().to_string(),
        // varint, decimal, blob: as sent.
        _ => hex(raw),
    }
}

fn seen(c: &LogChange<'_>) -> Seen {
    let t = c.table();
    let mut key = Vec::new();
    if t.table.starts_with("cl_wide") {
        key.push(c.key::<i32>("id").unwrap().to_string());
    } else {
        key.push(c.key::<i32>("p1").unwrap().to_string());
        key.push(c.key::<String>("p2").unwrap());
        if let (Ok(c1), Ok(c2)) = (c.key::<i32>("c1"), c.key::<String>("c2")) {
            key.push(c1.to_string());
            key.push(c2);
        }
    }
    let bound = |b: Option<dbio_cassandra::cdc::LogBound<'_>>| b.map(|b| (b.inclusive(), b.get::<i32>(0).unwrap()));
    Seen {
        table: t.table.to_owned(),
        op: c.op(),
        kind: c.kind(),
        key,
        written: c.written().map(|(n, _, raw)| (n.to_owned(), show(c, n, raw))).collect(),
        removed: c.removed().map(str::to_owned).collect(),
        range: (c.kind() == LogKind::Range).then(|| (bound(c.range_start()), bound(c.range_end()))),
    }
}

/// Reads the next `n` changes, each with the position of the commit after
/// its mutation, and `None` before it for all but a mutation's last change.
fn read(s: &mut CommitLogStream, n: usize) -> Vec<(Seen, Option<CommitLogPosition>)> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut out: Vec<(Seen, Option<CommitLogPosition>)> = Vec::new();
    while out.len() < n || out.last().is_some_and(|(_, p)| p.is_none()) {
        let left = deadline.checked_duration_since(Instant::now()).expect("changes did not come in time");
        match s.next_timeout(left).unwrap() {
            Some(LogEvent::Change(c)) => {
                let time = c.time().duration_since(UNIX_EPOCH).unwrap().as_secs();
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
                assert!(time + 3600 > now && time <= now + 60, "commit time {time}");
                out.push((seen(&c), None));
            }
            Some(LogEvent::Commit(c)) => {
                if let Some(last) = out.last_mut() {
                    if last.1.is_none() {
                        last.1 = Some(c.position());
                    }
                }
            }
            None => {}
        }
    }
    out
}

#[test]
fn commit_log() {
    let Some((mut c, dir)) = setup() else { return };
    let ks: String = c
        .query_scalar("SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'dbio_test'", &())
        .unwrap();
    let id = std::process::id();
    let (main, wide, other, addr) =
        (format!("cl_main_{id}"), format!("cl_wide_{id}"), format!("cl_other_{id}"), format!("cl_addr_{id}"));
    let wide_cols: Vec<String> = (0..70).map(|i| format!("w{i:02} int")).collect();
    for q in [
        format!("CREATE TYPE {addr} (street text, zip int)"),
        format!(
            "CREATE TABLE {main} (p1 int, p2 text, c1 int, c2 text, st text static, \
             v text, n bigint, d double, b boolean, u uuid, ts timestamp, dt date, tm time, si smallint, ti tinyint, \
             vi varint, dc decimal, ip inet, bl blob, dur duration, \
             l list<int>, s set<text>, m map<text, int>, a {addr}, fa frozen<{addr}>, tu tuple<int, text>, \
             fl frozen<list<int>>, vec vector<float, 3>, \
             PRIMARY KEY ((p1, p2), c1, c2)) WITH CLUSTERING ORDER BY (c1 DESC, c2 ASC) AND cdc = true"
        ),
        format!("CREATE TABLE {wide} (id int PRIMARY KEY, {}) WITH cdc = true", wide_cols.join(", ")),
        format!("CREATE TABLE {other} (id int PRIMARY KEY, v text)"),
    ] {
        c.execute(&q, &()).unwrap();
    }
    let tables = [format!("{ks}.{main}"), format!("{ks}.{wide}")];
    let tables: Vec<&str> = tables.iter().map(String::as_str).collect();
    let mut opts = CommitLogOptions::new(&dir);
    opts.tables(&tables).poll_interval(Duration::from_millis(100));

    // The stream starts at the newest segment's end: open it after the
    // tables exist, and before the writes, by reading what is there.
    let mut s = c.commitlog_stream(&opts).unwrap();
    while s.next_timeout(Duration::from_millis(300)).unwrap().is_some() {}
    let start = s.position();
    let mut c = Conn::connect(&std::env::var("CASSANDRA_URL").unwrap()).unwrap();

    let names: Vec<String> = (0..60).map(|i| format!("w{i:02}")).collect();
    let nums: Vec<String> = (0..60).map(|i| i.to_string()).collect();
    let k = "WHERE p1 = 1 AND p2 = 'p' AND c1 = 10 AND c2 = 'x'";
    for q in [
        format!(
            "INSERT INTO {main} (p1, p2, c1, c2, v, n, d, b, u, ts, dt, tm, si, ti, vi, dc, ip, bl, dur, l, s, m, a, fa, tu, fl) VALUES \
             (1, 'p', 10, 'x', 'hello', 42, 2.5, true, 6ba7b810-9dad-11d1-80b4-00c04fd430c8, '2026-12-04T01:02:03.004Z', \
             '2026-12-04', '01:02:03.000000004', 7, 8, 123456789012345678901234567890, 12.345, '10.0.0.1', 0x0102, 1h2m, \
             [1, 2], {{'a', 'b'}}, {{'k': 1}}, {{street: 'Main', zip: 12345}}, {{street: 'Frozen', zip: 1}}, (5, 'five'), [9, 8])"
        ),
        format!("UPDATE {main} SET v = null, n = 7, l = l + [3], s = s - {{'a'}}, m['z'] = 26, a.zip = 99 {k}"),
        format!("UPDATE {main} USING TTL 1000 SET v = 'ttl' {k}"),
        format!("UPDATE {main} SET st = 'S' WHERE p1 = 1 AND p2 = 'p'"),
        format!("DELETE l FROM {main} {k}"),
        format!("UPDATE {main} SET m = {{'new': 1}} {k}"),
        format!("DELETE FROM {main} WHERE p1 = 1 AND p2 = 'p' AND c1 > 5 AND c1 <= 10"),
        format!("DELETE FROM {main} {k}"),
        format!("INSERT INTO {other} (id, v) VALUES (1, 'skip')"),
        format!("DELETE FROM {main} WHERE p1 = 1 AND p2 = 'p'"),
        format!("INSERT INTO {wide} (id, w00, w69) VALUES (1, 0, 69)"),
        format!("INSERT INTO {wide} (id, {}) VALUES (2, {})", names.join(", "), nums.join(", ")),
        format!("UPDATE {main} SET vec = [1.5, 2.5, 3.5] WHERE p1 = 2 AND p2 = 'v' AND c1 = 1 AND c2 = 'v'"),
    ] {
        c.execute(&q, &()).unwrap();
    }
    let mut b = c.batch(BatchKind::Logged);
    b.add(&format!("INSERT INTO {main} (p1, p2, c1, c2, v) VALUES (3, 'b', 1, 'one', 'first')"), &())
        .add(&format!("INSERT INTO {main} (p1, p2, c1, c2, v) VALUES (3, 'b', 2, 'two', 'second')"), &());
    b.send().unwrap();

    // A table without cdc is refused.
    let mut bad = CommitLogOptions::new(&dir);
    bad.tables(&[&format!("{ks}.{other}")]);
    assert!(Conn::connect(&std::env::var("CASSANDRA_URL").unwrap()).unwrap().commitlog_stream(&bad).is_err());

    let got = read(&mut s, 14);
    let w = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    };
    let key = |k: &[&str]| k.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    let row = key(&["1", "p", "10", "x"]);
    let part = key(&["1", "p"]);
    let ch = |op, kind, key: &Vec<String>, written, removed: &[&str]| Seen {
        table: main.clone(),
        op,
        kind,
        key: key.clone(),
        written,
        removed: removed.iter().map(|s| (*s).to_owned()).collect(),
        range: None,
    };
    let mut want = vec![
        ch(
            Op::Insert,
            LogKind::Row,
            &row,
            w(&[
                ("a", "Some(\"Main\") Some(12345)"),
                ("b", "true"),
                ("bl", "0102"),
                ("d", "2.5"),
                ("dc", "000000033039"),
                ("dt", &format!("{:?}", Date::from_days_since_epoch(20_791).unwrap())),
                ("dur", &format!("{:?}", CqlDuration { months: 0, days: 0, nanos: 3_720_000_000_000 })),
                ("fa", "Some(\"Frozen\") Some(1)"),
                ("fl", "[9, 8]"),
                ("ip", "10.0.0.1"),
                ("l", "[1, 2]"),
                ("m", "{\"k\": 1}"),
                ("n", "42"),
                ("s", "[\"a\", \"b\"]"),
                ("si", "7"),
                ("ti", "8"),
                ("tm", &format!("{:?}", Duration::new(3723, 4))),
                ("ts", "1796346123004"),
                ("tu", "(5, \"five\")"),
                ("u", &format!("{:?}", "6ba7b810-9dad-11d1-80b4-00c04fd430c8".parse::<Uuid>().unwrap())),
                ("v", "hello"),
                ("vi", "018ee90ff6c373e0ee4e3f0ad2"),
            ]),
            &[],
        ),
        ch(
            Op::Update,
            LogKind::Row,
            &row,
            w(&[("a", "None Some(99)"), ("l", "[3]"), ("m", "{\"z\": 26}"), ("n", "7")]),
            &["v"],
        ),
        ch(Op::Update, LogKind::Row, &row, w(&[("v", "ttl")]), &[]),
        ch(Op::Update, LogKind::Static, &part, w(&[("st", "S")]), &[]),
        ch(Op::Update, LogKind::Row, &row, w(&[]), &["l"]),
        ch(Op::Update, LogKind::Row, &row, w(&[("m", "{\"new\": 1}")]), &[]),
        Seen {
            range: Some((Some((true, 10)), Some((false, 5)))),
            ..ch(Op::Delete, LogKind::Range, &part, w(&[]), &[])
        },
        ch(Op::Delete, LogKind::Row, &row, w(&[]), &[]),
        ch(Op::Delete, LogKind::Partition, &part, w(&[]), &[]),
    ];
    let wide_row =
        |id: &str, written| Seen { table: wide.clone(), ..ch(Op::Insert, LogKind::Row, &key(&[id]), written, &[]) };
    want.push(wide_row("1", w(&[("w00", "0"), ("w69", "69")])));
    let many: Vec<(String, String)> = (0..60).map(|i| (format!("w{i:02}"), i.to_string())).collect();
    want.push(wide_row("2", many.into_iter().collect()));
    want.push(ch(Op::Update, LogKind::Row, &key(&["2", "v", "1", "v"]), w(&[("vec", "[1.5, 2.5, 3.5]")]), &[]));
    // One mutation, its rows in clustering order: c1 descending.
    want.push(ch(Op::Insert, LogKind::Row, &key(&["3", "b", "2", "two"]), w(&[("v", "second")]), &[]));
    want.push(ch(Op::Insert, LogKind::Row, &key(&["3", "b", "1", "one"]), w(&[("v", "first")]), &[]));

    for (i, (g, wnt)) in got.iter().zip(&want).enumerate() {
        assert_eq!(&g.0, wnt, "change {i}");
    }
    assert_eq!(got.len(), want.len());
    // Every mutation but the batch is its own; the batch's first change has
    // no commit of its own.
    assert!(got[..12].iter().all(|(_, p)| p.is_some()));
    assert!(got[12].1.is_none() && got[13].1.is_some());
    assert!(start.is_none_or(|s| got[0].1.unwrap() > s));
    let positions: Vec<CommitLogPosition> = got.iter().filter_map(|(_, p)| *p).collect();
    assert!(positions.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(s.position(), got.last().unwrap().1);

    // A stream resumed after the static update reads the rest the same.
    let mut resumed = opts.clone();
    resumed.after(got[3].1.unwrap());
    let mut r = Conn::connect(&std::env::var("CASSANDRA_URL").unwrap()).unwrap().commitlog_stream(&resumed).unwrap();
    let rest = read(&mut r, want.len() - 4);
    assert_eq!(rest, got[4..]);

    // Text form round trip.
    let p = got[0].1.unwrap();
    assert_eq!(p.to_string().parse::<CommitLogPosition>().unwrap(), p);
    s.ack(&p).unwrap();
    assert!(!s.is_closed());

    let mut c = s.into_conn();
    for t in [&main, &wide, &other] {
        c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    }
    c.execute(&format!("DROP TYPE {addr}"), &()).unwrap();
}
