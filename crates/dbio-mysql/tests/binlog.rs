//! Binary log change data capture against a running server: skipped unless
//! MYSQL_URL is set, and the user needs REPLICATION SLAVE and REPLICATION
//! CLIENT, with `log_bin` on and `binlog_format = ROW`. Fake-server tests
//! (silence, broken streams) need no database.

use dbio_mysql::binlog::{BinlogOptions, BinlogPosition, Event, GtidSet, Image, Op};
use dbio_mysql::{Config, Conn, Error, SslMode};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    std::env::var("MYSQL_URL").ok().filter(|u| !u.is_empty())
}

macro_rules! conn {
    () => {
        match url() {
            Some(u) => Conn::connect(&u).unwrap(),
            None => {
                eprintln!("MYSQL_URL not set; skipping");
                return;
            }
        }
    };
}

/// A server id of its own per stream, so parallel tests do not end each
/// other's streams.
fn server_id() -> u32 {
    static N: AtomicU32 = AtomicU32::new(0);
    0x4000_0000 | (std::process::id() & 0xffff) << 8 | N.fetch_add(1, Ordering::Relaxed)
}

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    let name = format!("dbio_cdc_{}_{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed));
    c.execute(format!("DROP TABLE IF EXISTS {name}").as_str(), &()).unwrap();
    c.execute(format!("CREATE TABLE {name} ({ddl}) ENGINE=InnoDB").as_str(), &()).unwrap();
    name
}

/// A row image as `name=value` pairs, in column order.
fn show(img: &Image<'_>) -> Vec<(String, String)> {
    let t = img.table();
    (0..img.len())
        .map(|i| {
            let name = t.columns()[i].name().to_string();
            let v = match img.value(i).unwrap() {
                Some(v) => v.to_string(),
                None => "<missing>".into(),
            };
            (name, v)
        })
        .collect()
}

fn col<'a>(row: &'a [(String, String)], name: &str) -> &'a str {
    &row.iter().find(|(n, _)| n == name).unwrap_or_else(|| panic!("no column {name} in {row:?}")).1
}

/// One change to the test's table, owned.
#[derive(Debug)]
struct Change {
    op: Op,
    before: Option<Vec<(String, String)>>,
    after: Option<Vec<(String, String)>>,
}

/// Reads until `n` changes to `table` have come and their transaction has
/// committed; returns them with the commit's position.
fn changes(s: &mut dbio_mysql::BinlogStream, table: &str, n: usize) -> (Vec<Change>, BinlogPosition) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut out = Vec::new();
    let mut began = false;
    loop {
        assert!(Instant::now() < deadline, "timed out with {out:?}");
        let Some(ev) = s.next_timeout(Duration::from_secs(1)).unwrap() else { continue };
        match ev {
            Event::Begin(_) => began = true,
            Event::Rows(rows) if rows.table().name() == table => {
                assert!(began, "rows before a Begin");
                for r in rows.iter() {
                    assert_eq!(r.op, rows.op());
                    out.push(Change {
                        op: r.op,
                        before: r.before.as_ref().map(show),
                        after: r.after.as_ref().map(show),
                    });
                }
            }
            Event::Commit(c) if out.len() >= n => return (out, c.position().to_owned()),
            Event::Commit(_) => began = false,
            _ => {}
        }
    }
}

#[test]
fn status_names_the_current_position() {
    let mut c = conn!();
    let st = c.binlog_status().unwrap();
    assert!(!st.position.file.is_empty(), "{st:?}");
    assert!(st.position.pos >= 4, "{st:?}");
    if !st.gtid_set.is_empty() {
        st.gtid_set.parse::<GtidSet>().unwrap();
    }
}

#[test]
fn streams_row_changes() {
    let mut c = conn!();
    let mariadb = c.is_mariadb();
    let t = table(
        &mut c,
        "id INT PRIMARY KEY, i BIGINT, u INT UNSIGNED, tiny TINYINT UNSIGNED, d DECIMAL(12,3), f DOUBLE, fl FLOAT, \
         s VARCHAR(50), ch CHAR(3), b VARBINARY(20), tx TEXT, bl BLOB, dt DATETIME(6), ts TIMESTAMP(3) NULL, da DATE, \
         tm TIME(2), y YEAR, e ENUM('red','green'), st SET('x','y','z'), j JSON, bt BIT(5), n INT NULL",
    );
    let mut opts = BinlogOptions::new(server_id());
    opts.server_timeout(Duration::from_secs(20)).heartbeat(Duration::from_secs(1));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    c.execute(
        format!(
            "INSERT INTO {t} VALUES (1, -9000000000, 4000000000, 250, -1234567.891, 2.5, 0.25, 'héllo', 'ab', x'00ff10', \
             'long text', x'deadbeef', '2024-02-29 13:14:15.123456', '2024-03-01 00:00:01.5', '1999-12-31', '-12:34:56.78', \
             2024, 'green', 'x,z', '{{\"a\": [1, true, null, \"s\"], \"b\": 1.5}}', b'10101', NULL)"
        )
        .as_str(),
        &(),
    )
    .unwrap();
    c.execute(format!("UPDATE {t} SET s = 'changed', n = 7 WHERE id = 1").as_str(), &()).unwrap();
    c.execute(format!("DELETE FROM {t} WHERE id = 1").as_str(), &()).unwrap();

    let (ins, _) = changes(&mut s, &t, 1);
    assert_eq!(ins.len(), 1);
    assert_eq!(ins[0].op, Op::Insert);
    assert!(ins[0].before.is_none());
    let a = ins[0].after.as_ref().unwrap();
    eprintln!("{a:?}");
    assert_eq!(col(a, "id"), "1");
    assert_eq!(col(a, "i"), "-9000000000");
    assert_eq!(col(a, "u"), "4000000000");
    assert_eq!(col(a, "tiny"), "250");
    assert_eq!(col(a, "d"), "-1234567.891");
    assert_eq!(col(a, "f"), "2.5");
    assert_eq!(col(a, "fl"), "0.25");
    assert_eq!(col(a, "s"), "héllo");
    assert_eq!(col(a, "ch"), "ab");
    assert_eq!(col(a, "dt"), "2024-02-29 13:14:15.123456");
    assert_eq!(col(a, "da"), "1999-12-31");
    assert_eq!(col(a, "tm"), "-12:34:56.78");
    assert_eq!(col(a, "y"), "2024");
    assert_eq!(col(a, "bt"), "21");
    assert_eq!(col(a, "e"), "green");
    assert_eq!(col(a, "st"), "x,z");
    assert_eq!(col(a, "b"), "0x00ff10");
    assert_eq!(col(a, "ts"), "2024-03-01 00:00:01.500");
    assert_eq!(col(a, "n"), "NULL");
    if !mariadb {
        assert_eq!(col(a, "j"), r#"{"a": [1, true, null, "s"], "b": 1.5}"#);
    }

    let (upd, _) = changes(&mut s, &t, 1);
    assert_eq!(upd[0].op, Op::Update);
    let (b, a) = (upd[0].before.as_ref().unwrap(), upd[0].after.as_ref().unwrap());
    assert_eq!((col(b, "s"), col(b, "n")), ("héllo", "NULL"));
    assert_eq!((col(a, "s"), col(a, "n")), ("changed", "7"));
    assert_eq!(col(a, "i"), "-9000000000");

    let (del, _) = changes(&mut s, &t, 1);
    assert_eq!(del[0].op, Op::Delete);
    assert!(del[0].after.is_none());
    assert_eq!(col(del[0].before.as_ref().unwrap(), "s"), "changed");
    s.close().unwrap();
}

#[test]
fn typed_reads() {
    let mut c = conn!();
    let t = table(
        &mut c,
        "id INT UNSIGNED PRIMARY KEY, name VARCHAR(20), at DATETIME, price DECIMAL(6,2), raw VARBINARY(4)",
    );
    let mut opts = BinlogOptions::new(server_id());
    opts.server_timeout(Duration::from_secs(20)).heartbeat(Duration::from_secs(1));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    c.execute(
        format!(
            "INSERT INTO {t} VALUES (7, 'seven', '2020-01-02 03:04:05', 12.50, x'0102'), (8, NULL, NULL, NULL, NULL)"
        )
        .as_str(),
        &(),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline);
        let Some(Event::Rows(rows)) = s.next_timeout(Duration::from_secs(1)).unwrap() else { continue };
        if rows.table().name() != t {
            continue;
        }
        assert_eq!(rows.len(), 2);
        assert_eq!(rows.table().columns()[0].name(), "id");
        assert!(rows.table().columns()[0].is_key());
        let mut it = rows.iter();
        let r = it.next().unwrap().after.unwrap();
        assert_eq!(r.get::<u32, _>("id").unwrap(), 7);
        assert_eq!(r.get::<i64, _>(0).unwrap(), 7);
        assert_eq!(r.get::<&str, _>("name").unwrap(), "seven");
        assert_eq!(r.get::<String, _>("name").unwrap(), "seven");
        let at: dbio_mysql::binlog::DateTime = r.get("at").unwrap();
        assert_eq!((at.date.year, at.date.month, at.date.day, at.hour, at.minute, at.second), (2020, 1, 2, 3, 4, 5));
        assert_eq!(r.get::<dbio_mysql::binlog::Decimal<'_>, _>("price").unwrap().to_string(), "12.50");
        assert_eq!(r.get::<f64, _>("price").unwrap(), 12.5);
        assert_eq!(r.get::<&[u8], _>("raw").unwrap(), &[1, 2]);
        assert!(r.get::<i64, _>("name").is_err());
        assert!(r.get::<i64, _>("nope").is_err());
        assert!(r.get::<i64, _>(99).is_err());
        let r = it.next().unwrap().after.unwrap();
        assert!(r.is_null(1));
        assert_eq!(r.get::<Option<&str>, _>("name").unwrap(), None);
        assert!(r.get::<&str, _>("name").is_err());
        assert!(it.next().is_none());
        break;
    }
}

#[test]
fn resumes_from_a_saved_position() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY");
    let mut opts = BinlogOptions::new(server_id());
    opts.server_timeout(Duration::from_secs(20)).heartbeat(Duration::from_secs(1));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    c.execute(format!("INSERT INTO {t} VALUES (1)").as_str(), &()).unwrap();
    let (first, pos) = changes(&mut s, &t, 1);
    assert_eq!(col(first[0].after.as_ref().unwrap(), "id"), "1");
    assert_eq!(s.position().to_string(), pos.to_string());
    let gtids = s.gtid_set().clone();
    s.close().unwrap();

    c.execute(format!("INSERT INTO {t} VALUES (2)").as_str(), &()).unwrap();
    c.execute(format!("INSERT INTO {t} VALUES (3)").as_str(), &()).unwrap();

    // From the saved file and offset.
    let mut opts = BinlogOptions::new(server_id());
    opts.position(pos.to_string().parse().unwrap()).server_timeout(Duration::from_secs(20));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    let (next, _) = changes(&mut s, &t, 1);
    assert_eq!(col(next[0].after.as_ref().unwrap(), "id"), "2");
    s.close().unwrap();

    // After the saved GTID set, where the server uses GTIDs.
    if gtids.is_empty() {
        return;
    }
    let mut opts = BinlogOptions::new(server_id());
    opts.after_gtids(gtids.to_string().parse().unwrap()).server_timeout(Duration::from_secs(20));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    let (next, _) = changes(&mut s, &t, 1);
    assert_eq!(col(next[0].after.as_ref().unwrap(), "id"), "2");
    let (next, _) = changes(&mut s, &t, 1);
    assert_eq!(col(next[0].after.as_ref().unwrap(), "id"), "3");
    s.close().unwrap();
}

#[test]
fn transactions_and_ddl() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY, v INT");
    let mut opts = BinlogOptions::new(server_id());
    opts.server_timeout(Duration::from_secs(20)).heartbeat(Duration::from_secs(1));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    {
        let mut tx = c.transaction().unwrap();
        for i in 0..50 {
            tx.execute(format!("INSERT INTO {t} VALUES (?, ?)").as_str(), &(i, i * 2)).unwrap();
        }
        tx.execute(format!("UPDATE {t} SET v = v + 1").as_str(), &()).unwrap();
        tx.commit().unwrap();
    }
    c.execute(format!("ALTER TABLE {t} ADD COLUMN w VARCHAR(5) NULL").as_str(), &()).unwrap();
    c.execute(format!("INSERT INTO {t} VALUES (100, 1, 'new')").as_str(), &()).unwrap();

    // One transaction: 50 inserts and 50 updates, then the commit.
    let (all, _) = changes(&mut s, &t, 100);
    assert_eq!(all.len(), 100);
    assert!(all[..50].iter().all(|c| c.op == Op::Insert));
    assert!(all[50..].iter().all(|c| c.op == Op::Update));
    // Names come from the table as it is now: after the ALTER below has
    // run, the columns no longer match these maps and stay unnamed.
    assert_eq!(all[99].after.as_ref().unwrap()[1].1, "99");

    // The ALTER as a statement, its own commit after it.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline);
        let Some(ev) = s.next_timeout(Duration::from_secs(1)).unwrap() else { continue };
        if let Event::Query(q) = ev {
            if q.query.contains(&t) && q.query.contains("ALTER") {
                assert_eq!(q.error_code, 0);
                assert!(!q.schema.is_empty());
                break;
            }
        }
    }
    assert!(matches!(s.next().unwrap(), Event::Commit(_)));
    // The new column comes with the new table map.
    let (after, _) = changes(&mut s, &t, 1);
    assert_eq!(col(after[0].after.as_ref().unwrap(), "w"), "new");
}

#[test]
fn heartbeats_while_idle_and_bounded_waits() {
    let _ = conn!();
    let mut opts = BinlogOptions::new(server_id());
    opts.heartbeat(Duration::from_millis(200)).server_timeout(Duration::from_secs(5));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    let start = Instant::now();
    let mut beats = 0;
    while start.elapsed() < Duration::from_secs(3) && beats < 2 {
        if let Some(Event::Heartbeat) = s.next_timeout(Duration::from_millis(500)).unwrap() {
            beats += 1;
        }
    }
    assert!(beats >= 1, "no heartbeat in 3 s");
    // A short wait returns, empty or not, in about its time.
    let t = Instant::now();
    let _ = s.next_timeout(Duration::from_millis(50)).unwrap();
    assert!(t.elapsed() < Duration::from_millis(1000));
    assert!(!s.is_closed());
}

#[test]
fn non_blocking_ends_at_the_end_of_the_log() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY");
    c.execute(format!("INSERT INTO {t} VALUES (1)").as_str(), &()).unwrap();
    let st = c.binlog_status().unwrap();
    let mut opts = BinlogOptions::new(server_id());
    opts.position(BinlogPosition { file: st.position.file.clone(), pos: 4 }).non_blocking(true);
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline);
        if let Event::End = s.next().unwrap() {
            break;
        }
    }
}

#[test]
fn bad_options_are_refused() {
    let _ = conn!();
    let c = Conn::connect(&url().unwrap()).unwrap();
    assert!(matches!(c.binlog_stream(&BinlogOptions::new(0)), Err(Error::Config(_))));
    // A file the server does not have.
    let mut opts = BinlogOptions::new(server_id());
    opts.position("no-such-file.000001:4".parse().unwrap()).server_timeout(Duration::from_secs(5));
    let mut s = Conn::connect(&url().unwrap()).unwrap().binlog_stream(&opts).unwrap();
    let r = s.next();
    assert!(matches!(r, Err(Error::Db(_))), "{r:?}");
    assert!(s.is_closed());
    // A GTID set of the other server kind.
    let mut c = Conn::connect(&url().unwrap()).unwrap();
    let other = if c.is_mariadb() { "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5" } else { "0-1-5" };
    let mut opts = BinlogOptions::new(server_id());
    opts.after_gtids(other.parse().unwrap());
    let _ = c.ping();
    assert!(matches!(c.binlog_stream(&opts), Err(Error::Config(_))));
}

// ---- a fake server ------------------------------------------------------------

fn packet(seq: u8, body: &[u8]) -> Vec<u8> {
    let n = body.len();
    let mut p = vec![n as u8, (n >> 8) as u8, (n >> 16) as u8, seq];
    p.extend_from_slice(body);
    p
}

const CAPS: u32 = 1 | 8 | 0x200 | 0x2000 | 0x8000 | 0x2_0000 | 0x8_0000 | 0x20_0000;

fn handshake() -> Vec<u8> {
    let mut b = vec![10];
    b.extend_from_slice(b"8.0.36\0");
    b.extend_from_slice(&7u32.to_le_bytes());
    b.extend_from_slice(b"abcdefgh");
    b.push(0);
    b.extend_from_slice(&(CAPS as u16).to_le_bytes());
    b.push(45);
    b.extend_from_slice(&2u16.to_le_bytes());
    b.extend_from_slice(&((CAPS >> 16) as u16).to_le_bytes());
    b.push(21);
    b.extend_from_slice(&[0; 10]);
    b.extend_from_slice(b"ijklmnopqrst\0");
    b.extend_from_slice(b"mysql_native_password\0");
    packet(0, &b)
}

fn ok(seq: u8) -> Vec<u8> {
    packet(seq, &[0, 0, 0, 2, 0, 0, 0])
}

fn crc32(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in data {
        c ^= u32::from(b);
        for _ in 0..8 {
            c = if c & 1 != 0 { 0xEDB8_8320 ^ (c >> 1) } else { c >> 1 };
        }
    }
    !c
}

/// An event with its header and checksum, after the OK byte.
fn event(ty: u8, log_pos: u32, body: &[u8]) -> Vec<u8> {
    let size = 19 + body.len() + 4;
    let mut e = vec![0];
    e.extend_from_slice(&0u32.to_le_bytes());
    e.push(ty);
    e.extend_from_slice(&1u32.to_le_bytes());
    e.extend_from_slice(&(size as u32).to_le_bytes());
    e.extend_from_slice(&log_pos.to_le_bytes());
    e.extend_from_slice(&0u16.to_le_bytes());
    e.extend_from_slice(body);
    let sum = crc32(&e[1..]);
    e.extend_from_slice(&sum.to_le_bytes());
    e
}

/// A transaction of `rows` inserts into a table of (INT, VARCHAR, DOUBLE).
fn stream_events(rows: u32) -> Vec<Vec<u8>> {
    let mut evs = Vec::new();
    // Rotate the server makes up.
    let mut b = 4u64.to_le_bytes().to_vec();
    b.extend_from_slice(b"bin.000001");
    evs.push(event(4, 0, &b));
    // Format description, CRC32.
    let mut b = 4u16.to_le_bytes().to_vec();
    let mut v = b"8.0.36".to_vec();
    v.resize(50, 0);
    b.extend_from_slice(&v);
    b.extend_from_slice(&0u32.to_le_bytes());
    b.push(19);
    let mut post = vec![0u8; 41];
    post[1] = 13; // Query
    post[3] = 8; // Rotate
    post[18] = 8; // Table map
    post[29] = 10; // Write rows v2
    b.extend_from_slice(&post);
    b.push(1);
    evs.push(event(15, 120, &b));
    // Query BEGIN.
    let mut b = vec![0; 8];
    b.push(4); // schema length
    b.extend_from_slice(&0u16.to_le_bytes()); // error
    b.extend_from_slice(&0u16.to_le_bytes()); // status vars
    b.extend_from_slice(b"test\0BEGIN");
    evs.push(event(2, 200, &b));
    // Table map: id 42, test.t (INT, VARCHAR(40), DOUBLE).
    let mut b = vec![42, 0, 0, 0, 0, 0, 0, 0];
    b.push(4);
    b.extend_from_slice(b"test\0");
    b.push(1);
    b.extend_from_slice(b"t\0");
    b.push(3);
    b.extend_from_slice(&[3, 15, 5]);
    b.extend_from_slice(&[3, 40, 0, 8]);
    b.push(0b110);
    // Optional metadata: column names.
    let mut names = Vec::new();
    for n in ["id", "s", "f"] {
        names.push(n.len() as u8);
        names.extend_from_slice(n.as_bytes());
    }
    b.push(4);
    b.push(names.len() as u8);
    b.extend_from_slice(&names);
    evs.push(event(19, 300, &b));
    // Write rows v2.
    let mut b = vec![42, 0, 0, 0, 0, 0, 0, 0, 2, 0, 3, 0b111];
    for i in 0..rows {
        b.push(if i % 3 == 0 { 0b010 } else { 0 });
        b.extend_from_slice(&i.to_le_bytes());
        if i % 3 != 0 {
            let s = format!("row {i}");
            b.push(s.len() as u8);
            b.extend_from_slice(s.as_bytes());
        }
        b.extend_from_slice(&(f64::from(i) / 2.0).to_le_bytes());
    }
    evs.push(event(30, 400, &b));
    // XID.
    evs.push(event(16, 500, &77u64.to_le_bytes()));
    evs
}

/// xorshift64*, seeded, so a failure can be replayed.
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

fn mutate(rng: &mut Rng, mut v: Vec<u8>) -> Vec<u8> {
    if v.is_empty() {
        return v;
    }
    match rng.below(5) {
        0 => {
            let n = rng.below(v.len());
            v.truncate(n);
        }
        1 => {
            for _ in 0..1 + rng.below(4) {
                let i = rng.below(v.len());
                v[i] ^= 1 << rng.below(8);
            }
        }
        2 => {
            let i = rng.below(v.len());
            v[i] = [0, 0xff, 0xfe, 0x80][rng.below(4)];
        }
        3 => {
            let i = rng.below(v.len());
            let extra: Vec<u8> = (0..1 + rng.below(16)).map(|_| rng.next() as u8).collect();
            v.splice(i..i, extra);
        }
        _ => {
            let a = rng.below(v.len());
            let b = rng.below(v.len());
            v.swap(a, b);
        }
    }
    v
}

/// Reads what the client sends; `None` once it is gone or quiet.
fn read_some(s: &mut TcpStream) -> Option<()> {
    let mut buf = [0u8; 8192];
    s.set_read_timeout(Some(Duration::from_millis(200))).ok()?;
    match s.read(&mut buf) {
        Ok(n) if n > 0 => Some(()),
        _ => None,
    }
}

/// Logs the client in and acknowledges the SET and the registration.
fn accept_stream(s: &mut TcpStream) -> Option<()> {
    s.write_all(&handshake()).ok()?;
    read_some(s)?;
    s.write_all(&ok(2)).ok()?;
    read_some(s)?; // SET
    s.write_all(&ok(1)).ok()?;
    read_some(s)?; // REGISTER_SLAVE
    s.write_all(&ok(1)).ok()?;
    read_some(s) // DUMP
}

fn fake_config(port: u16) -> Config {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1", port)
        .user("fuzz")
        .password("pw")
        .ssl_mode(SslMode::Disabled)
        .connect_timeout(Duration::from_millis(500))
        .io_timeout(Some(Duration::from_millis(500)));
    cfg
}

fn fake_opts() -> BinlogOptions {
    let mut opts = BinlogOptions::new(9);
    opts.position("bin.000001:4".parse().unwrap())
        .lookup_column_names(false)
        .server_timeout(Duration::from_millis(300));
    opts
}

#[test]
fn decodes_a_fake_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        accept_stream(&mut s).unwrap();
        for (i, e) in stream_events(10).into_iter().enumerate() {
            s.write_all(&packet(i as u8 + 1, &e)).unwrap();
        }
        std::thread::sleep(Duration::from_millis(500));
    });
    let mut s = Conn::connect_config(&fake_config(port)).unwrap().binlog_stream(&fake_opts()).unwrap();
    assert!(matches!(s.next().unwrap(), Event::Rotate { file: "bin.000001", position: 4 }));
    assert!(matches!(s.next().unwrap(), Event::Begin(_)));
    let Event::Table(t) = s.next().unwrap() else { panic!() };
    assert_eq!((t.schema(), t.name(), t.columns().len(), t.has_names()), ("test", "t", 3, true));
    let Event::Rows(rows) = s.next().unwrap() else { panic!() };
    assert_eq!(rows.len(), 10);
    for (i, r) in rows.iter().enumerate() {
        let a = r.after.unwrap();
        assert_eq!(a.get::<i64, _>("id").unwrap(), i as i64);
        assert_eq!(a.get::<f64, _>("f").unwrap(), i as f64 / 2.0);
        if i % 3 == 0 {
            assert_eq!(a.get::<Option<&str>, _>("s").unwrap(), None);
        } else {
            assert_eq!(a.get::<&str, _>("s").unwrap(), format!("row {i}"));
        }
    }
    let Event::Commit(c) = s.next().unwrap() else { panic!() };
    assert_eq!(c.xid, Some(77));
    assert_eq!(c.position().to_string(), "bin.000001:500");
    // Then silence: the server timeout ends the stream.
    let t = Instant::now();
    let r = s.next();
    assert!(r.is_err(), "{r:?}");
    assert!(t.elapsed() < Duration::from_secs(3));
    server.join().unwrap();
}

#[test]
fn silent_server_times_out() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        accept_stream(&mut s).unwrap();
        std::thread::sleep(Duration::from_millis(1500));
    });
    let mut s = Conn::connect_config(&fake_config(port)).unwrap().binlog_stream(&fake_opts()).unwrap();
    // A bounded wait returns empty and leaves the stream usable.
    assert!(s.next_timeout(Duration::from_millis(50)).unwrap().is_none());
    assert!(!s.is_closed());
    let t = Instant::now();
    let r = s.next();
    assert!(r.is_err(), "{r:?}");
    assert!(t.elapsed() < Duration::from_millis(1200), "{:?}", t.elapsed());
    server.join().unwrap();
}

#[test]
fn broken_streams_never_panic() {
    let cases: u64 = std::env::var("DBIO_FUZZ_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(300);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for seed in 1..=cases {
            let Ok((mut s, _)) = listener.accept() else { return };
            let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            if accept_stream(&mut s).is_none() {
                continue;
            }
            let evs = stream_events(1 + rng.below(20) as u32);
            let k = rng.below(evs.len());
            let mut out = Vec::new();
            for (i, e) in evs.into_iter().enumerate() {
                let e = if i == k || rng.below(8) == 0 { mutate(&mut rng, e) } else { e };
                out.extend(packet(i as u8 + 1, &e));
            }
            if rng.below(4) == 0 {
                out = mutate(&mut rng, out);
            }
            let _ = s.write_all(&out);
            let _ = read_some(&mut s);
        }
    });
    for _ in 1..=cases {
        let Ok(c) = Conn::connect_config(&fake_config(port)) else { continue };
        let Ok(mut s) = c.binlog_stream(&fake_opts()) else { continue };
        for _ in 0..20 {
            match s.next() {
                Ok(Event::Rows(rows)) => {
                    for r in rows.iter() {
                        if let Some(a) = r.after {
                            for i in 0..a.len() + 1 {
                                let _ = a.value(i).map(|v| v.map(|v| v.to_string()));
                                let _ = a.get::<String, _>(i);
                                let _ = a.get::<i64, _>(i);
                            }
                        }
                    }
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
    }
    server.join().unwrap();
}
