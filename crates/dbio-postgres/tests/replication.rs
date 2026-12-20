//! Logical replication as a change data capture source. The live tests need
//! DATABASE_URL and a server with `wal_level = logical`, and are skipped
//! otherwise; the fake-server tests need nothing.

use dbio_postgres::replication::{Event, Lsn, Op, ReplicationOptions};
use dbio_postgres::types::Timestamp;
use dbio_postgres::{Config, Conn, SslMode};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty())
}

fn name(prefix: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    format!("{prefix}_{}_{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed))
}

/// A plain connection, and the server's `wal_level`; `None` to skip.
fn setup() -> Option<(String, Conn)> {
    let u = url()?;
    let mut c = Conn::connect(&u).unwrap();
    let level: String = c.query_scalar("SELECT current_setting('wal_level')", &()).unwrap();
    if level != "logical" {
        eprintln!("wal_level is {level}, not logical; skipping");
        return None;
    }
    let may: bool =
        c.query_scalar("SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user", &()).unwrap();
    if !may {
        eprintln!("the user may not replicate; skipping");
        return None;
    }
    Some((u, c))
}

fn repl_conn(u: &str) -> Conn {
    let mut cfg: Config = u.parse().unwrap();
    cfg.replication(true);
    Conn::connect_config(&cfg).unwrap()
}

/// A table with a publication of its own.
fn table(c: &mut Conn, ddl: &str) -> (String, String) {
    let t = name("dbio_repl");
    let p = format!("{t}_pub");
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {t}; CREATE TABLE {t} ({ddl}); CREATE PUBLICATION {p} FOR TABLE {t}"
    ))
    .unwrap();
    (t, p)
}

fn cleanup(c: &mut Conn, t: &str, p: &str) {
    let _ = c.batch_execute(&format!("DROP PUBLICATION IF EXISTS {p}; DROP TABLE IF EXISTS {t}"));
}

/// What one change carried, owned, for comparing.
#[derive(Debug, PartialEq)]
enum Seen {
    Begin,
    Change(Op, Option<(i64, Option<String>)>, Option<(i64, Option<String>)>),
    Truncate(Vec<String>),
    Message(String, Vec<u8>),
    Commit,
}

fn row(t: Option<dbio_postgres::replication::Tuple<'_>>) -> Option<(i64, Option<String>)> {
    let t = t?;
    let id: i64 = t.get("id").unwrap();
    let note = if t.is_unchanged(1) { Some("<unchanged>".into()) } else { t.get::<Option<String>, _>(1).unwrap() };
    Some((id, note))
}

/// Reads events until `n` commits have passed; returns them and the last
/// commit's position.
fn read(stream: &mut dbio_postgres::ReplicationStream, commits: usize) -> (Vec<Seen>, Lsn) {
    read_prefixed(stream, commits, "")
}

/// As `read`, leaving out transactions that hold only another test's
/// logical message.
fn read_prefixed(stream: &mut dbio_postgres::ReplicationStream, commits: usize, prefix: &str) -> (Vec<Seen>, Lsn) {
    let mut out = Vec::new();
    let mut last = Lsn(0);
    let mut left = commits;
    let mut foreign = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while left > 0 {
        assert!(Instant::now() < deadline, "timed out; saw {out:?}");
        let Some(ev) = stream.next_timeout(Duration::from_secs(1)).unwrap() else { continue };
        match ev {
            Event::Begin(b) => {
                assert!(b.commit_time > Timestamp(0));
                out.push(Seen::Begin)
            }
            Event::Relation(_) => {}
            Event::Change(ch) => {
                assert!(ch.xid() > 0);
                out.push(Seen::Change(ch.op(), row(ch.before()), row(ch.after())))
            }
            Event::Truncate(t) => out.push(Seen::Truncate(t.relations().map(|r| r.name().to_string()).collect())),
            Event::Message(m) => {
                if m.prefix != prefix {
                    // Another test's: drop its transaction's Begin.
                    out.pop();
                    foreign = true;
                    continue;
                }
                out.push(Seen::Message(m.prefix.into(), m.content.into()))
            }
            Event::Commit(c) => {
                assert!(c.end_lsn >= c.commit_lsn);
                last = c.position();
                if std::mem::take(&mut foreign) {
                    continue;
                }
                out.push(Seen::Commit);
                left -= 1;
            }
        }
    }
    (out, last)
}

fn streams_changes(binary: Option<bool>) {
    let Some((u, mut c)) = setup() else { return };
    let (t, p) = table(&mut c, "id int8 PRIMARY KEY, note text");
    let slot = name("dbio_slot");
    let mut opts = ReplicationOptions::new(&slot);
    opts.publication(&p).create_slot(true).messages(true);
    if let Some(b) = binary {
        opts.binary(b);
    }
    let mut stream = repl_conn(&u).start_replication(&opts).unwrap();

    c.execute(&format!("INSERT INTO {t} VALUES ($1, $2), ($3, NULL)"), &(1i64, "one", 2i64)).unwrap();
    c.execute(&format!("UPDATE {t} SET note = 'uno' WHERE id = 1"), &()).unwrap();
    c.execute(&format!("UPDATE {t} SET id = 3 WHERE id = 2"), &()).unwrap();
    c.execute(&format!("DELETE FROM {t} WHERE id = 1"), &()).unwrap();
    c.batch_execute(&format!("TRUNCATE {t}")).unwrap();
    // Messages are not filtered by publication: every slot that asks for
    // them sees every database's, so this one's prefix is the table's name.
    c.batch_execute(&format!("SELECT pg_logical_emit_message(true, '{t}', 'hello')")).unwrap();

    let (seen, last) = read_prefixed(&mut stream, 6, &t);
    use Seen::*;
    assert_eq!(
        seen,
        vec![
            Begin,
            Change(Op::Insert, None, Some((1, Some("one".into())))),
            Change(Op::Insert, None, Some((2, None))),
            Commit,
            Begin,
            Change(Op::Update, None, Some((1, Some("uno".into())))),
            Commit,
            Begin,
            // The key changed: the old key comes with the update.
            Change(Op::Update, Some((2, None)), Some((3, None))),
            Commit,
            Begin,
            Change(Op::Delete, Some((1, None)), None),
            Commit,
            Begin,
            Truncate(vec![t.clone()]),
            Commit,
            Begin,
            Message(t.clone(), b"hello".to_vec()),
            Commit,
        ]
    );
    assert!(last > Lsn(0));
    assert!(stream.received() >= last);
    stream.ack(last);
    assert_eq!(stream.acknowledged(), last);
    stream.send_status().unwrap();
    // The slot is temporary: closing the stream drops it.
    stream.close().unwrap();
    cleanup(&mut c, &t, &p);
}

#[test]
fn streams_changes_binary() {
    streams_changes(None);
}

#[test]
fn streams_changes_text() {
    streams_changes(Some(false));
}

/// A restart resumes after the last acknowledged commit: nothing before it
/// comes again, nothing after it is lost.
#[test]
fn resumes_after_ack() {
    let Some((u, mut c)) = setup() else { return };
    let (t, p) = table(&mut c, "id int8 PRIMARY KEY, note text");
    let slot = name("dbio_slot");
    let mut r = repl_conn(&u);
    let info = r.create_replication_slot(&slot, "pgoutput", false, false).unwrap().unwrap();
    assert_eq!(info.slot_name, slot);
    assert!(r.create_replication_slot(&slot, "pgoutput", false, true).unwrap().is_none());
    let ident = r.identify_system().unwrap();
    assert!(ident.xlog_pos >= info.consistent_point);
    assert!(ident.timeline >= 1);

    let mut opts = ReplicationOptions::new(&slot);
    opts.publication(&p);
    let mut stream = r.start_replication(&opts).unwrap();
    for i in 1..=3i64 {
        c.execute(&format!("INSERT INTO {t} VALUES ($1, 'a')"), &(i,)).unwrap();
    }
    // Acknowledge the first transaction only, then drop the stream.
    let (_, first) = read(&mut stream, 1);
    stream.ack(first);
    stream.close().unwrap();

    let mut opts = ReplicationOptions::new(&slot);
    opts.publication(&p).start_at(first);
    let mut stream = repl_conn(&u).start_replication(&opts).unwrap();
    let (seen, _) = read(&mut stream, 2);
    let ids: Vec<i64> = seen
        .iter()
        .filter_map(|s| match s {
            Seen::Change(_, _, Some((id, _))) => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(ids, vec![2, 3]);
    stream.close().unwrap();
    repl_conn(&u).drop_replication_slot(&slot, true).unwrap();
    cleanup(&mut c, &t, &p);
}

/// REPLICA IDENTITY FULL sends the whole old row; a TOASTed value an update
/// did not touch is left out, which is not NULL.
#[test]
fn full_identity_and_unchanged_toast() {
    let Some((u, mut c)) = setup() else { return };
    let (t, p) = table(&mut c, "id int8 PRIMARY KEY, note text, n int4");
    c.batch_execute(&format!("ALTER TABLE {t} ALTER note SET STORAGE EXTERNAL")).unwrap();
    let slot = name("dbio_slot");
    let mut opts = ReplicationOptions::new(&slot);
    opts.publication(&p).create_slot(true);
    let mut stream = repl_conn(&u).start_replication(&opts).unwrap();

    let big = "x".repeat(10_000);
    c.execute(&format!("INSERT INTO {t} VALUES (1, $1, 0)"), &(big.as_str(),)).unwrap();
    c.execute(&format!("UPDATE {t} SET n = 1"), &()).unwrap();
    c.batch_execute(&format!("ALTER TABLE {t} REPLICA IDENTITY FULL")).unwrap();
    c.execute(&format!("UPDATE {t} SET n = 2"), &()).unwrap();

    let mut updates = 0;
    let deadline = Instant::now() + Duration::from_secs(30);
    while updates < 2 {
        assert!(Instant::now() < deadline);
        let Some(Event::Change(ch)) = stream.next_timeout(Duration::from_secs(1)).unwrap() else { continue };
        if ch.op() != Op::Update {
            continue;
        }
        let after = ch.after().unwrap();
        assert!(after.is_unchanged(1), "an untouched TOASTed value is not sent");
        assert!(!after.is_null(1));
        assert!(after.get::<&str, _>(1).is_err());
        let n: i32 = after.get("n").unwrap();
        if updates == 0 {
            assert_eq!(n, 1);
            assert!(ch.before().is_none());
        } else {
            assert_eq!(n, 2);
            let before = ch.before().unwrap();
            assert!(!ch.before_is_key());
            assert_eq!(before.get::<i32, _>("n").unwrap(), 1);
            assert_eq!(ch.relation().replica_identity(), b'f');
        }
        updates += 1;
    }
    stream.close().unwrap();
    cleanup(&mut c, &t, &p);
}

#[test]
fn bad_options_are_refused() {
    let opts = ReplicationOptions::new("Bad-Name");
    // Refused before anything is sent: no server needed.
    let Some((u, _)) = setup() else { return };
    assert!(repl_conn(&u).start_replication(&opts).is_err());
    let opts = ReplicationOptions::new("good_name");
    assert!(repl_conn(&u).start_replication(&opts).is_err(), "no publication");
    let mut opts = ReplicationOptions::new("dbio_no_such_slot");
    opts.publication("p");
    assert!(repl_conn(&u).start_replication(&opts).is_err(), "no such slot");
}

// ---- a fake server -----------------------------------------------------------

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn login() -> Vec<u8> {
    let mut v = msg(b'R', &0i32.to_be_bytes());
    v.extend(msg(b'S', b"server_version\x0016.0\x00"));
    v.extend(msg(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
    v.extend(msg(b'Z', b"I"));
    v
}

fn xlog(data: &[u8]) -> Vec<u8> {
    let mut b = vec![b'w'];
    b.extend_from_slice(&1u64.to_be_bytes());
    b.extend_from_slice(&2u64.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b.extend_from_slice(data);
    msg(b'd', &b)
}

/// A transaction: Begin, Relation, Insert, Update, Delete, Truncate, Commit.
fn stream_bytes() -> Vec<u8> {
    let mut v = msg(b'W', &[0, 0, 0]);
    let mut begin = vec![b'B'];
    begin.extend_from_slice(&10u64.to_be_bytes());
    begin.extend_from_slice(&5i64.to_be_bytes());
    begin.extend_from_slice(&77u32.to_be_bytes());
    v.extend(xlog(&begin));
    let mut rel = vec![b'R'];
    rel.extend_from_slice(&9u32.to_be_bytes());
    rel.extend_from_slice(b"public\0t\0d");
    rel.extend_from_slice(&2i16.to_be_bytes());
    for (flag, n, ty) in [(1u8, &b"id\0"[..], 20u32), (0, b"note\0", 25)] {
        rel.push(flag);
        rel.extend_from_slice(n);
        rel.extend_from_slice(&ty.to_be_bytes());
        rel.extend_from_slice(&(-1i32).to_be_bytes());
    }
    v.extend(xlog(&rel));
    let tuple = |id: i64| {
        let mut t = 2i16.to_be_bytes().to_vec();
        t.push(b'b');
        t.extend_from_slice(&8i32.to_be_bytes());
        t.extend_from_slice(&id.to_be_bytes());
        t.push(b't');
        t.extend_from_slice(&3i32.to_be_bytes());
        t.extend_from_slice(b"abc");
        t
    };
    let mut ins = vec![b'I'];
    ins.extend_from_slice(&9u32.to_be_bytes());
    ins.push(b'N');
    ins.extend(tuple(1));
    v.extend(xlog(&ins));
    let mut upd = vec![b'U'];
    upd.extend_from_slice(&9u32.to_be_bytes());
    upd.push(b'O');
    upd.extend(tuple(1));
    upd.push(b'N');
    upd.extend(tuple(2));
    v.extend(xlog(&upd));
    let mut del = vec![b'D'];
    del.extend_from_slice(&9u32.to_be_bytes());
    del.push(b'K');
    del.extend(tuple(2));
    v.extend(xlog(&del));
    let mut tr = vec![b'T'];
    tr.extend_from_slice(&1i32.to_be_bytes());
    tr.push(0);
    tr.extend_from_slice(&9u32.to_be_bytes());
    v.extend(xlog(&tr));
    let mut keep = vec![b'k'];
    keep.extend_from_slice(&20u64.to_be_bytes());
    keep.extend_from_slice(&0i64.to_be_bytes());
    keep.push(1);
    v.extend(msg(b'd', &keep));
    let mut commit = vec![b'C', 0];
    commit.extend_from_slice(&10u64.to_be_bytes());
    commit.extend_from_slice(&11u64.to_be_bytes());
    commit.extend_from_slice(&5i64.to_be_bytes());
    v.extend(xlog(&commit));
    v
}

/// Serves one connection: the login, then `after` once the client's
/// START_REPLICATION arrives, then holds the socket open without a word.
fn fake_server(after: Vec<u8>) -> (u16, std::thread::JoinHandle<()>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let h = std::thread::spawn(move || {
        let Ok((mut s, _)) = l.accept() else { return };
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        let mut buf = [0u8; 4096];
        let _ = s.read(&mut buf); // startup
        let _ = s.write_all(&login());
        let _ = s.read(&mut buf); // START_REPLICATION
        let _ = s.write_all(&after);
        // Hold the socket open, reading whatever the client sends.
        let end = Instant::now() + Duration::from_secs(3);
        while Instant::now() < end {
            if matches!(s.read(&mut buf), Ok(0)) {
                break;
            }
        }
    });
    (port, h)
}

fn fake_conn(port: u16) -> Conn {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port).user("u").ssl_mode(SslMode::Disable).replication(true);
    Conn::connect_config(&cfg).unwrap()
}

fn fake_opts() -> ReplicationOptions {
    let mut o = ReplicationOptions::new("s");
    o.publication("p").server_timeout(Duration::from_millis(300)).status_interval(Duration::from_millis(50));
    o
}

#[test]
fn decodes_a_whole_transaction() {
    let (port, h) = fake_server(stream_bytes());
    let mut s = fake_conn(port).start_replication(&fake_opts()).unwrap();
    let mut ops = Vec::new();
    loop {
        match s.next().unwrap() {
            Event::Begin(b) => assert_eq!(b.xid, 77),
            Event::Relation(r) => assert_eq!(r.table().to_string(), "public.t"),
            Event::Change(c) => {
                assert_eq!(c.table().table, "t");
                if let Some(a) = c.after() {
                    assert_eq!(a.get::<&str, _>("note").unwrap(), "abc");
                }
                ops.push(c.op());
            }
            Event::Truncate(t) => {
                assert_eq!(t.relations().count(), 1);
                ops.push(Op::Truncate);
            }
            Event::Message(_) => {}
            Event::Commit(c) => {
                assert_eq!(c.position(), Lsn(11));
                assert_eq!(c.xid, 77);
                break;
            }
        }
    }
    assert_eq!(ops, [Op::Insert, Op::Update, Op::Delete, Op::Truncate]);
    assert_eq!(s.received(), Lsn(20), "the keepalive's position");
    drop(s);
    h.join().unwrap();
}

/// A server that goes silent, keepalives and all, ends the stream after the
/// server timeout rather than leaving it waiting.
#[test]
fn silent_server_times_out() {
    let (port, h) = fake_server(msg(b'W', &[0, 0, 0]));
    let mut s = fake_conn(port).start_replication(&fake_opts()).unwrap();
    let t0 = Instant::now();
    assert!(s.next_timeout(Duration::from_millis(50)).unwrap().is_none());
    let err = s.next();
    assert!(err.is_err());
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(s.is_closed());
    drop(s);
    h.join().unwrap();
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// Broken streams: every one ends in events or an error, never a panic or
/// a hang.
#[test]
fn broken_streams_never_panic() {
    let good = stream_bytes();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for _ in 0..300 {
        let mut v = good.clone();
        for _ in 0..1 + rng.below(4) {
            if v.len() < 2 {
                break;
            }
            let at = 1 + rng.below(v.len() - 1);
            match rng.below(4) {
                0 => v[at] ^= 1 << rng.below(8),
                1 => v[at] = rng.next() as u8,
                2 => v.truncate(at),
                _ => {
                    let junk: Vec<u8> = (0..rng.below(16)).map(|_| rng.next() as u8).collect();
                    v.splice(at..at, junk);
                }
            }
        }
        let (port, h) = fake_server(v);
        let mut opts = fake_opts();
        opts.server_timeout(Duration::from_millis(20)).status_interval(Duration::from_millis(10));
        if let Ok(mut s) = fake_conn(port).start_replication(&opts) {
            for _ in 0..50 {
                match s.next() {
                    Ok(Event::Commit(_)) | Err(_) => break,
                    Ok(Event::Change(c)) => {
                        // Reading every value must not panic either.
                        for t in [c.before(), c.after()].into_iter().flatten() {
                            for i in 0..t.len() + 1 {
                                let _ = t.get::<Option<&str>, _>(i);
                                let _ = t.get::<Option<i64>, _>(i);
                                let _ = t.raw(i);
                            }
                        }
                    }
                    Ok(Event::Truncate(t)) => {
                        let _ = t.relations().count();
                    }
                    Ok(_) => {}
                }
            }
        }
        h.join().unwrap();
    }
}
