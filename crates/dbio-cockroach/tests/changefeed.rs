//! The changefeed stream against a fake node: ordering, resolved
//! timestamps, restarts, silence and broken feeds.

mod fake;

use dbio_cockroach::changefeed::{ChangefeedOptions, Event, Hlc};
use dbio_cockroach::{ChangefeedStream, Error};
use dbio_core::cdc::Op;
use fake::{Step, change, resolved};
use std::time::{Duration, Instant};

fn opts() -> ChangefeedOptions {
    let mut o = ChangefeedOptions::new(&["t"]);
    o.resolved(Duration::from_millis(100)).server_timeout(Duration::from_millis(500));
    o
}

fn ins(id: i64, v: &str, at: &str) -> (Option<String>, String, String) {
    change(
        "db.public.t",
        &format!("[{id}]"),
        &format!(r#"{{"after": {{"id": {id}, "v": "{v}"}}, "before": null, "updated": "{at}"}}"#),
    )
}

/// The events until `n` resolved timestamps, as (op or None, wall).
fn read(s: &mut ChangefeedStream, n: usize) -> Vec<(Option<Op>, i64, String)> {
    let mut seen = Vec::new();
    let mut got = 0;
    while got < n {
        match s.next().unwrap() {
            Event::Change(c) => {
                let v = c.after().or(c.before()).and_then(|i| i.get("v")).and_then(|v| v.as_str()).unwrap_or_default();
                seen.push((Some(c.op()), c.updated().wall, v.into_owned()));
            }
            Event::Resolved(h) => {
                seen.push((None, h.wall, String::new()));
                got += 1;
            }
        }
    }
    seen
}

#[test]
fn hands_changes_on_in_commit_order() {
    let f = fake::serve(
        vec![vec![
            Step::Rows(vec![ins(2, "b", "20.0000000000"), ins(1, "a", "10.0000000000")]),
            Step::Sleep(Duration::from_millis(200)),
            Step::Rows(vec![
                change(
                    "db.public.t",
                    "[1]",
                    r#"{"after": {"id": 1, "v": "c"}, "before": {"id": 1, "v": "a"}, "updated": "30.0000000000"}"#,
                ),
                resolved("25.0000000000"),
                change(
                    "db.public.t",
                    "[2]",
                    r#"{"after": null, "before": {"id": 2, "v": "b"}, "updated": "40.0000000000"}"#,
                ),
                resolved("45.0000000000"),
            ]),
        ]],
        false,
    );
    let mut s = ChangefeedStream::connect(&fake::url(f.port), &opts()).unwrap();
    // Nothing is handed on before a resolved timestamp covers it.
    let t = Instant::now();
    assert!(s.next_timeout(Duration::from_millis(100)).unwrap().is_none());
    assert!(t.elapsed() < Duration::from_millis(400));
    let seen = read(&mut s, 2);
    let want = [
        (Some(Op::Insert), 10, "a"),
        (Some(Op::Insert), 20, "b"),
        (None, 25, ""),
        (Some(Op::Update), 30, "c"),
        (Some(Op::Delete), 40, "b"),
        (None, 45, ""),
    ];
    assert_eq!(seen.len(), want.len(), "{seen:?}");
    for (g, w) in seen.iter().zip(want) {
        assert_eq!((g.0, g.1, g.2.as_str()), w);
    }
    assert_eq!(s.resolved(), Hlc { wall: 45, logical: 0 });
    let sql = f.feeds.lock().unwrap()[0].clone();
    assert!(
        sql.starts_with("CREATE CHANGEFEED FOR t WITH updated, diff, full_table_name, split_column_families"),
        "{sql}"
    );
    assert!(sql.contains("resolved = '100ms'") && sql.contains("cursor = '5.0000000000'"), "{sql}");
    s.close().unwrap();
    f.handle.join().unwrap();
}

#[test]
fn reads_keys_tables_and_families() {
    let f = fake::serve(
        vec![vec![Step::Rows(vec![
            change(
                "db.public.t.primary",
                "[7]",
                r#"{"after": {"id": 7, "a": 1}, "before": null, "updated": "10.0000000000"}"#,
            ),
            change("db.public.t.f2", "[7]", r#"{"after": {"b": "x\"y"}, "before": null, "updated": "10.0000000000"}"#),
            change(
                "db.public.t.f2",
                "[7]",
                r#"{"after": {"b": "z"}, "before": {"b": "x\"y"}, "updated": "11.0000000000"}"#,
            ),
            resolved("12.0000000000"),
        ])]],
        true,
    );
    let mut s = ChangefeedStream::connect(&fake::url(f.port), &opts()).unwrap();
    let Event::Change(c) = s.next().unwrap() else { panic!("a change first") };
    assert_eq!(c.op(), Op::Insert);
    assert_eq!((c.table().database, c.table().schema, c.table().table), ("db", "public", "t"));
    assert_eq!(c.key_columns(), ["id".to_string()]);
    assert_eq!(c.key_value("id").unwrap().as_i64(), Some(7));
    assert_eq!(c.key().raw(), "[7]");
    let a = c.after().unwrap();
    assert_eq!(a.get("a").unwrap().as_i64(), Some(1));
    assert_eq!(a.get("b").unwrap().as_str().unwrap(), "x\"y");
    assert!(c.before().is_none());
    let Event::Change(c) = s.next().unwrap() else { panic!("then the update") };
    assert_eq!(c.op(), Op::Update);
    assert_eq!(c.after().unwrap().get("b").unwrap().as_str().unwrap(), "z");
    assert!(c.after().unwrap().get("a").is_none());
    assert!(matches!(s.next().unwrap(), Event::Resolved(_)));
    drop(s);
    f.handle.join().unwrap();
}

#[test]
fn a_broken_feed_starts_again_from_the_last_resolved_timestamp() {
    let f = fake::serve(
        vec![
            vec![
                Step::Rows(vec![ins(1, "a", "10.0000000000"), resolved("15.0000000000"), ins(2, "b", "20.0000000000")]),
                Step::Close,
            ],
            vec![
                // Sent again from the cursor: 20 was held, never handed on.
                Step::Rows(vec![ins(2, "b", "20.0000000000"), ins(3, "c", "30.0000000000"), resolved("35.0000000000")]),
                Step::Error("the node restarts"),
            ],
            vec![Step::Rows(vec![ins(4, "d", "40.0000000000"), resolved("45.0000000000")])],
        ],
        false,
    );
    let mut s = ChangefeedStream::connect(&fake::url(f.port), &opts()).unwrap();
    let seen = read(&mut s, 3);
    let vs: Vec<_> = seen.iter().map(|(op, w, v)| (op.is_some(), *w, v.as_str())).collect();
    assert_eq!(
        vs,
        [
            (true, 10, "a"),
            (false, 15, ""),
            (true, 20, "b"),
            (true, 30, "c"),
            (false, 35, ""),
            (true, 40, "d"),
            (false, 45, "")
        ]
    );
    let feeds = f.feeds.lock().unwrap().clone();
    assert_eq!(feeds.len(), 3);
    assert!(feeds[1].contains("cursor = '15.0000000000'"), "{}", feeds[1]);
    assert!(feeds[2].contains("cursor = '35.0000000000'"), "{}", feeds[2]);
    drop(s);
    f.handle.join().unwrap();
}

#[test]
fn a_silent_feed_is_bounded() {
    // Silent from the start: an error, since a feed that never sent
    // anything is not started again.
    let f = fake::serve(vec![vec![Step::Sleep(Duration::from_secs(3))]], false);
    let mut s = ChangefeedStream::connect(&fake::url(f.port), &opts()).unwrap();
    let t = Instant::now();
    let r = s.next().map(|_| ());
    assert!(matches!(&r, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut), "{r:?}");
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert!(s.is_closed());
    drop(s);
    f.handle.join().unwrap();

    // Without restarts, a feed that breaks is an error too.
    let f = fake::serve(vec![vec![Step::Rows(vec![ins(1, "a", "10.0000000000")]), Step::Close]], false);
    let mut o = opts();
    o.restart(false);
    let mut s = ChangefeedStream::connect(&fake::url(f.port), &o).unwrap();
    assert!(s.next().is_err());
    drop(s);
    f.handle.join().unwrap();
}

#[test]
fn bad_options_are_refused() {
    assert!(ChangefeedStream::connect("postgres://root@127.0.0.1:1/db", &ChangefeedOptions::new(&[])).is_err());
    assert!("x".parse::<Hlc>().is_err());
}

#[test]
fn broken_feeds_never_panic() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
    let good = fake::feed_row(
        Some("db.public.t"),
        "[1]",
        r#"{"after": {"id": 1, "v": "a\u00e9"}, "before": {"id": 1, "v": null}, "updated": "10.0000000001"}"#,
    );
    let res = fake::feed_row(None, "", r#"{"resolved":"11.0000000000"}"#);
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut scripts = Vec::new();
    for _ in 0..cases {
        let mut b = good.clone();
        b.extend_from_slice(&res);
        // Flip, cut or grow a few bytes.
        for _ in 0..1 + x % 4 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let i = (x as usize) % b.len();
            match x % 3 {
                0 => b[i] = (x >> 8) as u8,
                1 => b.truncate(i.max(1)),
                _ => b.insert(i, (x >> 16) as u8),
            }
        }
        scripts.push(vec![Step::Raw(b)]);
    }
    let f = fake::serve(scripts, false);
    let mut o = opts();
    o.restart(false).server_timeout(Duration::from_millis(200));
    for _ in 0..cases {
        let t = Instant::now();
        let mut s = ChangefeedStream::connect(&fake::url(f.port), &o).unwrap();
        for _ in 0..3 {
            match s.next_timeout(Duration::from_millis(30)) {
                Ok(Some(Event::Change(c))) => {
                    let _ = (
                        c.after().map(|a| a.columns().count()),
                        c.before().and_then(|b| b.get("v")),
                        c.key().elements().count(),
                    );
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
        drop(s);
        assert!(t.elapsed() < Duration::from_secs(3));
    }
    f.handle.join().unwrap();
}
