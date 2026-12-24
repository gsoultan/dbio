//! Change data capture against a running SQL Server: skipped unless
//! MSSQL_URL is set and the server can capture (Developer, Enterprise or
//! Standard edition, SQL Server Agent running). The tests turn CDC on for
//! the database and their tables.

use dbio_mssql::cdc::{CdcOptions, Event, Lsn, Op};
use dbio_mssql::{Conn, Error};
use std::time::{Duration, Instant};

fn url() -> Option<String> {
    std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())
}

/// A connection to a database with CDC on, or `None` to skip.
fn conn() -> Option<Conn> {
    let mut c = Conn::connect(&url()?).unwrap();
    let agent: Option<i32> = c
        .query_scalar(
            "SELECT COUNT(*) FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%' AND status = 4",
            &(),
        )
        .ok();
    if agent != Some(1) {
        eprintln!("SQL Server Agent is not running: no capture; skipping");
        return None;
    }
    let on: bool = c.query_scalar("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()", &()).unwrap();
    if !on {
        // Two tests may race to it.
        if let Err(e) = c.execute("EXEC sys.sp_cdc_enable_db", &()) {
            let on: bool =
                c.query_scalar("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()", &()).unwrap();
            assert!(on, "{e}");
        }
    }
    Some(c)
}

/// A table with CDC on, and its capture instance.
fn table(c: &mut Conn, ddl: &str) -> (String, String) {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("cdc_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(&format!("CREATE TABLE dbo.{name} ({ddl})"), &()).unwrap();
    let sql =
        format!("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'{name}', @role_name = NULL");
    // The first table of a database also creates the capture job, which two
    // tests doing it at once trip over: one at a time. Turning capture on
    // takes locks the capture job also takes: a deadlock there is retried.
    static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _turn = ONE_AT_A_TIME.lock().unwrap_or_else(|p| p.into_inner());
    let mut tries = 0;
    while let Err(e) = c.execute(&sql, &()) {
        tries += 1;
        let m = e.to_string();
        assert!(tries < 10 && (m.contains("deadlock") || m.contains("22832")), "{e}");
        std::thread::sleep(Duration::from_millis(500));
    }
    let instance = format!("dbo_{name}");
    (name, instance)
}

fn drop_table(c: &mut Conn, name: &str, instance: &str) {
    let _ = c.execute(
        &format!(
            "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'{name}', @capture_instance = N'{instance}'"
        ),
        &(),
    );
    let _ = c.execute(&format!("DROP TABLE dbo.{name}"), &());
}

#[derive(Debug)]
struct Seen {
    op: Op,
    before: Option<(i32, Option<String>)>,
    after: Option<(i32, Option<String>)>,
    lsn: Lsn,
}

/// Reads until `n` changes of `table` and their commits have come.
fn read(s: &mut dbio_mssql::CdcStream, table: &str, n: usize) -> (Vec<Seen>, Vec<Lsn>) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seen = Vec::new();
    let mut commits = Vec::new();
    let mut last_lsn = None;
    loop {
        assert!(Instant::now() < deadline, "timed out with {seen:?}");
        let Some(ev) = s.next_timeout(Duration::from_secs(2)).unwrap() else {
            if seen.len() >= n && commits.last() == last_lsn.as_ref() {
                return (seen, commits);
            }
            continue;
        };
        match ev {
            Event::Change(ch) if ch.table.table == table => {
                let img = |r: Option<dbio_mssql::Row<'_>>| {
                    r.map(|r| (r.get::<i32, _>("id").unwrap(), r.get::<Option<String>, _>("name").unwrap()))
                };
                assert_eq!(ch.table.schema, "dbo");
                assert_eq!(ch.key, ["id".to_string()]);
                seen.push(Seen { op: ch.op, before: img(ch.before), after: img(ch.after), lsn: ch.lsn });
                last_lsn = Some(ch.lsn);
            }
            Event::Commit(c) if last_lsn == Some(c.lsn) => {
                commits.push(c.position());
                if seen.len() >= n {
                    return (seen, commits);
                }
            }
            _ => {}
        }
    }
}

#[test]
fn streams_changes_in_commit_order() {
    let Some(mut c) = conn() else { return };
    let (t, inst) = table(
        &mut c,
        "id int PRIMARY KEY, name nvarchar(50) NULL, amount decimal(10,2) NULL, at datetime2 NULL, raw varbinary(10) NULL",
    );
    let mut o = CdcOptions::new();
    o.poll_interval(Duration::from_millis(200));
    let mut s = Conn::connect(&url().unwrap()).unwrap().cdc_stream(&o).unwrap();
    c.execute(&format!("INSERT INTO dbo.{t} VALUES (1, N'héllo', 12.50, '2024-02-29T13:14:15.1234567', 0x00ff)"), &())
        .unwrap();
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("UPDATE dbo.{t} SET name = N'changed' WHERE id = 1"), &()).unwrap();
        tx.execute(&format!("INSERT INTO dbo.{t} (id) VALUES (2)"), &()).unwrap();
        tx.commit().unwrap();
    }
    c.execute(&format!("DELETE FROM dbo.{t} WHERE id = 1"), &()).unwrap();

    let (seen, commits) = read(&mut s, &t, 4);
    let ops: Vec<Op> = seen.iter().map(|s| s.op).collect();
    assert_eq!(ops, [Op::Insert, Op::Update, Op::Insert, Op::Delete], "{seen:?}");
    assert_eq!(seen[0].after, Some((1, Some("héllo".into()))));
    assert_eq!(seen[1].before, Some((1, Some("héllo".into()))));
    assert_eq!(seen[1].after, Some((1, Some("changed".into()))));
    assert_eq!(seen[2].after, Some((2, None)));
    assert_eq!(seen[3].before, Some((1, Some("changed".into()))));
    assert!(seen[3].after.is_none());
    // The update and the second insert share their transaction's LSN.
    assert_eq!(seen[1].lsn, seen[2].lsn);
    assert_eq!(commits.len(), 3, "{commits:?}");
    assert!(commits.windows(2).all(|w| w[0] < w[1]));
    s.close().unwrap();

    // From the first commit: the rest again.
    let mut o = CdcOptions::new();
    o.after(commits[0].to_string().parse().unwrap())
        .capture_instances(&[&inst])
        .poll_interval(Duration::from_millis(200));
    let mut s = Conn::connect(&url().unwrap()).unwrap().cdc_stream(&o).unwrap();
    let (again, _) = read(&mut s, &t, 3);
    assert_eq!(again.iter().map(|s| s.op).collect::<Vec<_>>(), [Op::Update, Op::Insert, Op::Delete]);

    // Typed reads of every column.
    let mut o = CdcOptions::new();
    o.from_oldest().capture_instances(&[&inst]).poll_interval(Duration::from_millis(200));
    let mut s = Conn::connect(&url().unwrap()).unwrap().cdc_stream(&o).unwrap();
    loop {
        let Event::Change(ch) = s.next().unwrap() else { continue };
        let r = ch.after.unwrap();
        assert_eq!(r.get::<i32, _>("id").unwrap(), 1);
        assert_eq!(r.get::<&str, _>("name").unwrap(), "héllo");
        assert_eq!(r.get::<dbio_mssql::Decimal, _>("amount").unwrap().to_string(), "12.50");
        assert_eq!(r.get::<&[u8], _>("raw").unwrap(), &[0, 0xff]);
        let at: dbio_mssql::DateTime = r.get("at").unwrap();
        assert_eq!((at.date.year, at.date.month, at.date.day), (2024, 2, 29));
        assert!(ch.commit_time > std::time::UNIX_EPOCH);
        break;
    }
    drop_table(&mut c, &t, &inst);
}

#[test]
fn ddl_and_new_instances() {
    let Some(mut c) = conn() else { return };
    let mut o = CdcOptions::new();
    o.poll_interval(Duration::from_millis(200));
    let mut s = Conn::connect(&url().unwrap()).unwrap().cdc_stream(&o).unwrap();
    // A table captured after the stream opened is picked up.
    let (t, inst) = table(&mut c, "id int PRIMARY KEY, name nvarchar(50) NULL");
    c.execute(&format!("INSERT INTO dbo.{t} VALUES (1, N'a')"), &()).unwrap();
    let (seen, _) = read(&mut s, &t, 1);
    assert_eq!(seen[0].op, Op::Insert);
    c.execute(&format!("ALTER TABLE dbo.{t} ADD extra int NULL"), &()).unwrap();
    c.execute(&format!("INSERT INTO dbo.{t} VALUES (2, N'b', 5)"), &()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut ddl = false;
    while !ddl {
        assert!(Instant::now() < deadline);
        if let Some(Event::Ddl(d)) = s.next_timeout(Duration::from_secs(2)).unwrap() {
            if d.table.table == t {
                assert!(d.statement.contains("extra"), "{}", d.statement);
                ddl = true;
            }
        }
    }
    let (seen, _) = read(&mut s, &t, 1);
    assert_eq!(seen[0].after, Some((2, Some("b".into()))));
    drop_table(&mut c, &t, &inst);
}

#[test]
fn bad_options_are_refused() {
    let Some(_) = conn() else { return };
    assert!("nope".parse::<Lsn>().is_err());
    let mut o = CdcOptions::new();
    o.capture_instances(&["no_such_instance"]);
    let r = Conn::connect(&url().unwrap()).unwrap().cdc_stream(&o);
    assert!(matches!(r, Err(Error::Config(_))));
    // A bounded wait with nothing new returns in about its time.
    let mut s = Conn::connect(&url().unwrap()).unwrap().cdc_stream(&CdcOptions::new()).unwrap();
    let t = Instant::now();
    while s.next_timeout(Duration::from_millis(300)).unwrap().is_some() {}
    assert!(t.elapsed() < Duration::from_secs(30));
}

#[test]
fn a_poll_that_loses_a_lock_is_run_again() {
    let Some(mut c) = conn() else { return };
    let (t, inst) = table(&mut c, "id int PRIMARY KEY, name nvarchar(50) NULL");
    // The stream's polls give up on a lock after 300 ms: a lock timeout, as
    // a deadlock, is a poll that loses for a while and is run again.
    let mut sc = Conn::connect(&url().unwrap()).unwrap();
    sc.execute("SET LOCK_TIMEOUT 300", &()).unwrap();
    let mut o = CdcOptions::new();
    o.from_oldest().capture_instances(&[&inst]).poll_interval(Duration::from_millis(200));
    let mut s = sc.cdc_stream(&o).unwrap();
    c.execute(&format!("INSERT INTO dbo.{t} VALUES (1, N'a')"), &()).unwrap();
    // Once the change is captured (the stream polls only when asked),
    // another session holds the DDL history, which each poll reads and the
    // capture job leaves alone, locked for a second.
    let deadline = Instant::now() + Duration::from_secs(60);
    while c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM cdc.{inst}_CT"), &()).unwrap() == 0 {
        assert!(Instant::now() < deadline, "not captured");
        std::thread::sleep(Duration::from_millis(200));
    }
    let url = url().unwrap();
    let (locked, wait) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let mut h = Conn::connect(&url).unwrap();
        h.execute("BEGIN TRAN; SELECT COUNT(*) FROM cdc.ddl_history WITH (TABLOCKX, HOLDLOCK)", &()).unwrap();
        locked.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(1000));
        h.execute("COMMIT", &()).unwrap();
    });
    wait.recv().unwrap();
    let (seen, _) = read(&mut s, &t, 1);
    assert_eq!(seen[0].after, Some((1, Some("a".into()))));
    holder.join().unwrap();
    s.close().unwrap();
    drop_table(&mut c, &t, &inst);
}
