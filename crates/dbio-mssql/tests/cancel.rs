//! Cancelling a statement from another thread. Skipped unless MSSQL_URL is
//! set to a server whose traffic after the login is not encrypted.

use dbio_mssql::{Conn, Error};
use std::time::{Duration, Instant};

fn conn() -> Option<Conn> {
    let u = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())?;
    Some(Conn::connect(&u).unwrap())
}

#[test]
fn a_cancel_stops_a_running_statement() {
    let Some(mut c) = conn() else { return };
    let token = c.cancel_token().unwrap();
    let t = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        token.cancel().unwrap()
    });
    let start = Instant::now();
    let r = c.execute("WAITFOR DELAY '00:00:10'", &());
    assert!(matches!(r, Err(Error::Cancelled)), "{r:?}");
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(t.join().unwrap());
    let (one,): (i32,) = c.query_one("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
}

#[test]
fn a_cancel_between_statements_touches_nothing() {
    let Some(mut c) = conn() else { return };
    let token = c.cancel_token().unwrap();
    let (one,): (i32,) = c.query_one("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
    assert!(!token.cancel().unwrap());
    let (two,): (i32,) = c.query_one("SELECT 2", &()).unwrap();
    assert_eq!(two, 2);
}

#[test]
fn a_cancel_rolls_back_the_open_transaction() {
    let Some(mut c) = conn() else { return };
    let token = c.cancel_token().unwrap();
    c.execute("CREATE TABLE #c (x int)", &()).unwrap();
    let mut tx = c.transaction().unwrap();
    tx.execute("INSERT INTO #c VALUES (1)", &()).unwrap();
    let t = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        token.cancel().unwrap()
    });
    let r = tx.execute("WAITFOR DELAY '00:00:10'", &());
    assert!(matches!(r, Err(Error::Cancelled)), "{r:?}");
    assert!(t.join().unwrap());
    drop(tx);
    let (n,): (i32,) = c.query_one("SELECT COUNT(*) FROM #c", &()).unwrap();
    assert_eq!(n, 0);
}

#[test]
fn cancels_race_statements_without_breaking_the_connection() {
    let Some(mut c) = conn() else { return };
    let token = c.cancel_token().unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let s = stop.clone();
    let t = std::thread::spawn(move || {
        let mut n = 0u32;
        while !s.load(std::sync::atomic::Ordering::Relaxed) {
            n += u32::from(token.cancel().unwrap());
            std::thread::sleep(Duration::from_micros(200));
        }
        n
    });
    let (mut ok, mut cancelled) = (0, 0);
    for i in 0..2000i32 {
        match c.query_one::<(i32,), _>("SELECT @P1 + 1", &(i,)).map(|(v,)| v) {
            Ok(v) => {
                assert_eq!(v, i + 1);
                ok += 1;
            }
            Err(Error::Cancelled) => cancelled += 1,
            Err(e) => panic!("{i} {ok} {cancelled} {e:?}"),
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let sent = t.join().unwrap();
    eprintln!("ok {ok} cancelled {cancelled} sent {sent}");
    assert!(cancelled <= sent);
    let (one,): (i32,) = c.query_one("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
}

#[test]
fn a_cancel_cuts_a_long_result_short() {
    let Some(mut c) = conn() else { return };
    let token = c.cancel_token().unwrap();
    let sql = "SELECT TOP 2000000 a.object_id FROM sys.all_objects a CROSS JOIN sys.all_objects b";
    let mut rows = c.query(sql, &()).unwrap();
    let mut n = 0u64;
    let r = loop {
        match rows.next() {
            Ok(Some(_)) => {
                n += 1;
                if n == 1000 {
                    assert!(token.cancel().unwrap());
                }
            }
            Ok(None) => break Ok(()),
            Err(e) => break Err(e),
        }
    };
    drop(rows);
    assert!(matches!(r, Err(Error::Cancelled)), "{r:?} after {n} rows");
    assert!(n < 2_000_000);
    let (one,): (i32,) = c.query_one("SELECT 1", &()).unwrap();
    assert_eq!(one, 1);
}
