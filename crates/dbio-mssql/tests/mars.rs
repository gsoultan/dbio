//! MARS: sessions that share one connection, one reading rows while the
//! others run statements. Skipped unless MSSQL_URL is set.

use dbio_mssql::{Config, Conn, Error};

/// Ten thousand rows from constants.
macro_rules! tally {
    () => {
        "(VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) a(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) b(x) \
         CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) c(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) d(x)"
    };
}

const ROWS: &str =
    concat!("SELECT ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS n, REPLICATE('x', 100) AS pad FROM ", tally!());

fn config() -> Option<Config> {
    let u = std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())?;
    let mut c: Config = u.parse().unwrap();
    c.mars(true);
    Some(c)
}

#[test]
fn sessions_interleave_on_one_connection() {
    let Some(cfg) = config() else { return };
    let mut a = Conn::connect_config(&cfg).unwrap();
    let mut b = a.mars_session().unwrap();
    let mut c = a.mars_session().unwrap();
    let t = format!("dbio_mars_{}", std::process::id());
    b.execute(&format!("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (n bigint, s nvarchar(max))"), &()).unwrap();
    // The three are one connection: one server process.
    let spid: i16 = a.query_scalar("SELECT @@SPID", &()).unwrap();
    assert_eq!(b.query_scalar::<i16, _>("SELECT @@SPID", &()).unwrap(), spid);

    let big = "y".repeat(200_000);
    let mut rows = a.query(ROWS, &()).unwrap();
    let mut n = 0i64;
    while let Some(r) = rows.next().unwrap() {
        n += 1;
        assert_eq!(r.get::<i64, _>(0).unwrap(), n);
        if n % 1000 == 0 {
            // A statement on another session between two rows of this one,
            // and one sent in many packets (many SMP frames, past the window).
            let m: i64 = b.query_scalar("SELECT @p1 * 2", &(n,)).unwrap();
            assert_eq!(m, n * 2);
            c.execute(&format!("INSERT INTO {t} VALUES (@p1, @p2)"), &(n, big.as_str())).unwrap();
        }
    }
    drop(rows);
    assert_eq!(n, 10_000);
    let (k, len): (i32, i64) =
        b.query_one(&format!("SELECT COUNT(*), MAX(CAST(LEN(s) AS bigint)) FROM {t}"), &()).unwrap();
    assert_eq!((k, len), (10, 200_000));

    // Sessions come and go; the connection stays.
    drop(c);
    let mut d = a.mars_session().unwrap();
    assert_eq!(d.query_scalar::<i32, _>("SELECT 7", &()).unwrap(), 7);
    // An error on one session leaves the others as they were.
    assert!(matches!(d.execute("SELECT * FROM no_such_table_here", &()), Err(Error::Db(_))));
    assert_eq!(a.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
    assert_eq!(d.query_scalar::<i32, _>("SELECT 2", &()).unwrap(), 2);
    b.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn sessions_from_many_threads() {
    let Some(cfg) = config() else { return };
    let mut a = Conn::connect_config(&cfg).unwrap();
    let sessions: Vec<Conn> = (0..4).map(|_| a.mars_session().unwrap()).collect();
    let handles: Vec<_> = sessions
        .into_iter()
        .enumerate()
        .map(|(i, mut s)| {
            std::thread::spawn(move || {
                for k in 0..50i64 {
                    let v: i64 = s.query_scalar("SELECT @p1 + @p2", &(i as i64, k)).unwrap();
                    assert_eq!(v, i as i64 + k);
                }
                let mut n = 0;
                s.for_each(ROWS, &(), |_| {
                    n += 1;
                    Ok(())
                })
                .unwrap();
                assert_eq!(n, 10_000);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(a.query_scalar::<i32, _>("SELECT 3", &()).unwrap(), 3);
}

#[test]
fn a_session_needs_mars_on() {
    let Some(mut cfg) = config() else { return };
    cfg.mars(false);
    let mut a = Conn::connect_config(&cfg).unwrap();
    assert!(matches!(a.mars_session(), Err(Error::Config(_))));
    // MARS through the connection string too.
    let u = std::env::var("MSSQL_URL").unwrap();
    let sep = if u.contains('?') { '&' } else { '?' };
    let mut m = Conn::connect(&format!("{u}{sep}MultipleActiveResultSets=true")).unwrap();
    let mut s = m.mars_session().unwrap();
    assert_eq!(s.query_scalar::<i32, _>("SELECT 4", &()).unwrap(), 4);
}

#[cfg(feature = "kinetio")]
#[test]
fn sessions_on_kinetio() {
    let Some(cfg) = config() else { return };
    kinetio::block_on(async move {
        let mut a = dbio_mssql::kinetio::Conn::connect_config(&cfg).await.unwrap();
        let mut b = a.mars_session().await.unwrap();
        let mut rows = a.query(ROWS, &()).await.unwrap();
        let mut n = 0i64;
        while let Some(r) = rows.next().await.unwrap() {
            n += 1;
            assert_eq!(r.get::<i64, _>(0).unwrap(), n);
            if n % 2000 == 0 {
                let m: i64 = b.query_scalar("SELECT @p1 + 1", &(n,)).await.unwrap();
                assert_eq!(m, n + 1);
            }
        }
        drop(rows);
        assert_eq!(n, 10_000);
    });
}
