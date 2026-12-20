//! ScyllaDB CDC against a running node. Skipped unless SCYLLA_URL is set,
//! e.g. `cassandra://dbio:dbio@127.0.0.1:9043/dbio_test`: a ScyllaDB user
//! who may create keyspaces.

use dbio_cassandra::cdc::{CdcOptions, CdcPosition, ChangeKind, Event, Op};
use dbio_cassandra::{CdcStream, Conn};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    let u = std::env::var("SCYLLA_URL").ok().filter(|u| !u.is_empty());
    if u.is_none() {
        eprintln!("SCYLLA_URL not set; skipping");
    }
    u
}

/// A keyspace for CDC, with vnodes: CDC needs them on ScyllaDB versions
/// whose keyspaces take tablets by default.
fn keyspace(c: &mut Conn) -> &'static str {
    let rf = "{'class': 'SimpleStrategy', 'replication_factor': 1}";
    if c.execute(
        &format!("CREATE KEYSPACE IF NOT EXISTS dbio_cdc WITH replication = {rf} AND tablets = {{'enabled': false}}"),
        &(),
    )
    .is_err()
    {
        c.execute(&format!("CREATE KEYSPACE IF NOT EXISTS dbio_cdc WITH replication = {rf}"), &()).unwrap();
    }
    "dbio_cdc"
}

fn table(c: &mut Conn, images: bool) -> String {
    let ks = keyspace(c);
    let t = format!("t_{}_{}", std::process::id(), images as u8);
    c.execute(&format!("DROP TABLE IF EXISTS {ks}.{t}"), &()).unwrap();
    let with = if images { ", 'preimage': true, 'postimage': true" } else { "" };
    c.execute(
        &format!(
            "CREATE TABLE {ks}.{t} (p int, c int, v text, s set<int>, PRIMARY KEY (p, c)) \
             WITH cdc = {{'enabled': true{with}}}"
        ),
        &(),
    )
    .unwrap();
    format!("{ks}.{t}")
}

fn opts(t: &str) -> CdcOptions {
    let mut o = CdcOptions::new(&[t]);
    o.confidence_window(Duration::from_millis(300))
        .window(Duration::from_secs(2))
        .poll_interval(Duration::from_millis(50));
    o
}

/// What a change said, owned.
#[derive(Debug, PartialEq)]
struct Seen {
    kind: ChangeKind,
    p: i32,
    c: Option<i32>,
    v_after: Option<Option<String>>,
    v_before: Option<Option<String>>,
    s_after: Option<Option<BTreeSet<i32>>>,
    v_deleted: bool,
}

/// The changes up to the next commit, and its position.
fn write(s: &mut CdcStream) -> (Vec<Seen>, CdcPosition) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut out = Vec::new();
    loop {
        assert!(Instant::now() < deadline, "no commit after {out:?}");
        match s.next_timeout(Duration::from_secs(5)).unwrap() {
            Some(Event::Change(ch)) => {
                assert_eq!(ch.partition_key(), ["p"]);
                assert_eq!(ch.clustering_key(), ["c"]);
                if matches!(ch.kind(), ChangeKind::Insert | ChangeKind::Update) {
                    assert!(ch.after().is_some());
                    assert!(matches!(ch.op(), Op::Insert | Op::Update));
                } else {
                    assert_eq!(ch.op(), Op::Delete);
                    assert!(ch.after().is_none());
                }
                let row = ch.row();
                out.push(Seen {
                    kind: ch.kind(),
                    p: row.get("p").unwrap(),
                    c: row.get("c").unwrap(),
                    v_after: ch.after().map(|a| a.get::<Option<String>, _>("v").unwrap()),
                    v_before: ch.before().map(|b| b.get::<Option<String>, _>("v").unwrap()),
                    s_after: ch.after().map(|a| a.get::<Option<BTreeSet<i32>>, _>("s").unwrap()),
                    v_deleted: ch.deleted("v"),
                });
                if let ChangeKind::RangeDelete { .. } = ch.kind() {
                    let start: Option<i32> = ch.range_start().unwrap().get("c").unwrap();
                    assert_eq!(start, Some(5));
                }
            }
            Some(Event::Commit(c)) => return (out, c.position()),
            None => {}
        }
    }
}

#[test]
fn reads_changes_with_images() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let t = table(&mut c, true);
    let mut s = Conn::connect(&url).unwrap().cdc_stream(&opts(&t)).unwrap();
    // Nothing yet: a bounded wait.
    let at = Instant::now();
    assert!(s.next_timeout(Duration::from_millis(500)).unwrap().is_none());
    assert!(at.elapsed() < Duration::from_secs(3));

    c.execute(&format!("INSERT INTO {t} (p, c, v, s) VALUES (1, 1, 'a', {{1, 2}})"), &()).unwrap();
    c.execute(&format!("UPDATE {t} SET v = null, s = s - {{1}} WHERE p = 1 AND c = 1"), &()).unwrap();
    c.execute(&format!("DELETE FROM {t} WHERE p = 1 AND c = 1"), &()).unwrap();
    c.execute(&format!("DELETE FROM {t} WHERE p = 1 AND c >= 5 AND c < 9"), &()).unwrap();
    c.execute(&format!("DELETE FROM {t} WHERE p = 2"), &()).unwrap();
    c.execute(
        &format!(
            "BEGIN BATCH INSERT INTO {t} (p, c, v) VALUES (3, 1, 'x'); INSERT INTO {t} (p, c, v) VALUES (3, 2, 'y'); APPLY BATCH"
        ),
        &(),
    )
    .unwrap();

    let (w, p1) = write(&mut s);
    let set = |v: &[i32]| Some(Some(v.iter().copied().collect::<BTreeSet<_>>()));
    assert_eq!(
        w,
        [Seen {
            kind: ChangeKind::Insert,
            p: 1,
            c: Some(1),
            v_after: Some(Some("a".into())),
            v_before: None,
            s_after: set(&[1, 2]),
            v_deleted: false
        }]
    );
    let (w, _) = write(&mut s);
    assert_eq!(
        w,
        [Seen {
            kind: ChangeKind::Update,
            p: 1,
            c: Some(1),
            v_after: Some(None),
            v_before: Some(Some("a".into())),
            s_after: set(&[2]),
            v_deleted: true
        }]
    );
    let (w, _) = write(&mut s);
    assert_eq!(w.len(), 1);
    assert_eq!((w[0].kind, w[0].p, w[0].c), (ChangeKind::RowDelete, 1, Some(1)));
    assert_eq!(w[0].v_before, Some(None), "the pre-image of the row as the update left it");
    let (w, _) = write(&mut s);
    assert_eq!(w.len(), 1);
    assert_eq!(
        (w[0].kind, w[0].p, w[0].c),
        (ChangeKind::RangeDelete { start_inclusive: true, end_inclusive: false }, 1, Some(9))
    );
    let (w, _) = write(&mut s);
    assert_eq!((w.len(), w[0].kind, w[0].p, w[0].c), (1, ChangeKind::PartitionDelete, 2, None));
    // A batch: one write, both rows, one commit.
    let (w, _) = write(&mut s);
    let rows: Vec<_> = w.iter().map(|x| (x.kind, x.p, x.c, x.v_after.clone())).collect();
    assert_eq!(
        rows,
        [
            (ChangeKind::Insert, 3, Some(1), Some(Some("x".into()))),
            (ChangeKind::Insert, 3, Some(2), Some(Some("y".into())))
        ]
    );
    assert!(s.position().is_some());
    assert!(!s.is_closed());

    // Resumed after the first write: the update comes first.
    let mut o = opts(&t);
    o.after(p1.to_string().parse().unwrap());
    let mut r = Conn::connect(&url).unwrap().cdc_stream(&o).unwrap();
    let (w, _) = write(&mut r);
    assert_eq!((w.len(), w[0].kind), (1, ChangeKind::Update));
    // From the beginning: the insert again.
    let mut o = opts(&t);
    o.from_beginning();
    let mut r = Conn::connect(&url).unwrap().cdc_stream(&o).unwrap();
    let (w, _) = write(&mut r);
    assert_eq!((w.len(), w[0].kind), (1, ChangeKind::Insert));
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn without_images_after_is_the_write() {
    let Some(url) = url() else { return };
    let mut c = Conn::connect(&url).unwrap();
    let t = table(&mut c, false);
    let mut s = Conn::connect(&url).unwrap().cdc_stream(&opts(&t)).unwrap();
    c.execute(&format!("INSERT INTO {t} (p, c, v) VALUES (1, 1, 'a')"), &()).unwrap();
    c.execute(&format!("UPDATE {t} SET v = 'b' WHERE p = 1 AND c = 1"), &()).unwrap();
    let (w, _) = write(&mut s);
    assert_eq!(
        (w[0].kind, w[0].v_after.clone(), w[0].v_before.clone()),
        (ChangeKind::Insert, Some(Some("a".into())), None)
    );
    let (w, _) = write(&mut s);
    assert_eq!(
        (w[0].kind, w[0].v_after.clone(), w[0].s_after.clone()),
        (ChangeKind::Update, Some(Some("b".into())), Some(None))
    );
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn bad_options_are_refused() {
    let Some(url) = url() else { return };
    let e = Conn::connect(&url).unwrap().cdc_stream(&CdcOptions::new(&["nodot"])).unwrap_err();
    assert!(e.to_string().contains("keyspace.table"), "{e}");
    let e = Conn::connect(&url).unwrap().cdc_stream(&CdcOptions::new(&["dbio_cdc.no_such_table"])).unwrap_err();
    assert!(e.to_string().contains("does not exist"), "{e}");
    assert!("not a uuid".parse::<CdcPosition>().is_err());
}
