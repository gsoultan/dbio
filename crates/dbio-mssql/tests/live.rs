//! Tests against a running server. They are skipped unless MSSQL_URL is set,
//! e.g. `sqlserver://sa:secret@127.0.0.1:1433?database=dbio_test&TrustServerCertificate=true`.

use dbio_mssql::{
    BulkOptions, Config, Conn, Date, DateTime, DateTimeOffset, Decimal, Encrypt, Error, Guid, IsolationLevel,
    PoolConfig, TableValue, Time, ToSql, TxOptions,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Ten thousand rows from constants. Reading the system catalog
/// (`sys.all_objects`) for rows instead deadlocks with the tests that create
/// and drop tables at the same time, and the reader is the victim.
macro_rules! tally {
    () => {
        "(VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) a(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) b(x) \
         CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) c(x) CROSS JOIN (VALUES (0),(0),(0),(0),(0),(0),(0),(0),(0),(0)) d(x)"
    };
}

fn url() -> Option<String> {
    std::env::var("MSSQL_URL").ok().filter(|u| !u.is_empty())
}

macro_rules! conn {
    () => {
        match url() {
            Some(u) => Conn::connect(&u).unwrap(),
            None => {
                eprintln!("MSSQL_URL not set; skipping");
                return;
            }
        }
    };
}

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(&format!("DROP TABLE IF EXISTS {name}"), &()).unwrap();
    c.execute(&format!("CREATE TABLE {name} ({ddl})"), &()).unwrap();
    name
}

#[test]
fn scalars_batch_and_rpc() {
    let mut c = conn!();
    assert!(c.server_version().0 >= 11);
    let v: i32 = c.query_scalar("SELECT 41 + 1", &()).unwrap();
    assert_eq!(v, 42);
    let v: i64 = c.query_scalar("SELECT @p1 + 1", &(41i64,)).unwrap();
    assert_eq!(v, 42);
    // Again, now on the cached handle.
    let v: i64 = c.query_scalar("SELECT @p1 + 1", &(1i64,)).unwrap();
    assert_eq!(v, 2);
    // The same SQL with another parameter type is prepared again.
    let v: i32 = c.query_scalar("SELECT @p1 + 1", &("4",)).unwrap();
    assert_eq!(v, 5);
    let v: i64 = c.query_scalar("SELECT @p1 + 1", &(9i64,)).unwrap();
    assert_eq!(v, 10);
    let s: String = c.query_scalar("SELECT CONCAT(@p1, '-', @p2)", &("a", 7i32)).unwrap();
    assert_eq!(s, "a-7");
    let s: &str = &c.query_scalar::<String, _>("SELECT N'héllo 日本'", &()).unwrap();
    assert_eq!(s, "héllo 日本");
    let none: Option<i64> = c.query_scalar("SELECT @p1", &(None::<i64>,)).unwrap();
    assert_eq!(none, None);
    let r = c.query_scalar::<i64, _>("SELECT NULL", &());
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    let r = c.query_scalar::<u8, _>("SELECT 1000", &());
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 WHERE 1 = 0", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 UNION ALL SELECT 2", &()), Err(Error::TooManyRows)));
    c.ping().unwrap();
    assert_eq!(c.database(), "dbio_test");
}

#[test]
fn errors_leave_the_connection_usable() {
    let mut c = conn!();
    let e = c.execute("SELECT * FROM no_such_table_here", &()).unwrap_err();
    assert_eq!(e.number(), Some(208), "{e}");
    let e = c.query_scalar::<i32, _>("SELECT 1/0", &()).unwrap_err();
    assert_eq!(e.number(), Some(8134), "{e}");
    let e = c.query_scalar::<i32, _>("SELECT @p1/0", &(1i32,)).unwrap_err();
    assert_eq!(e.number(), Some(8134), "{e}");
    let e = c.execute("RAISERROR('one', 16, 1); RAISERROR('two', 16, 2)", &()).unwrap_err();
    let db = e.as_db().unwrap();
    assert_eq!(db.message, "one");
    assert_eq!(db.more.len(), 1);
    assert_eq!(c.query_scalar::<i32, _>("SELECT 5", &()).unwrap(), 5);
}

#[test]
fn types_round_trip() {
    let mut c = conn!();
    let t = table(
        &mut c,
        "id int PRIMARY KEY, ti tinyint, si smallint, bi bigint, b bit, r real, f float, d decimal(20,4), m money, \
         sm smallmoney, s nvarchar(50), vs varchar(50), ch char(4), nch nchar(3), vb varbinary(20), bn binary(3), \
         g uniqueidentifier, dt date, tm time(7), dt2 datetime2(7), dto datetimeoffset(7), odt datetime, \
         sdt smalldatetime, mx nvarchar(max), vmx varbinary(max), x xml, v sql_variant",
    );
    let date = Date { year: 2024, month: 2, day: 29 };
    let time = Time { hour: 13, minute: 14, second: 15, nanos: 123_456_700 };
    let dt = DateTime { date, time };
    let dto = DateTimeOffset { local: dt, offset_minutes: -330 };
    let guid: Guid = "6F9619FF-8B86-D011-B42D-00C04FC964FF".parse().unwrap();
    let dec: Decimal = "-12345.6789".parse().unwrap();
    let big = "x".repeat(10_000);
    let bigbin = vec![7u8; 20_000];
    let params: [&(dyn ToSql + Sync); 27] = [
        &1i32,
        &200u8,
        &-300i16,
        &(-1i64 << 40),
        &true,
        &1.5f32,
        &-2.25f64,
        &dec,
        &dec,
        &dec,
        &"nvarchar ü",
        &"plain",
        &"ab",
        &"é",
        &[1u8, 2, 3].as_slice(),
        &[9u8, 8, 7],
        &guid,
        &date,
        &time,
        &dt,
        &dto,
        &dt,
        &dt,
        &big.as_str(),
        &bigbin,
        &"<a>1</a>",
        &42i32,
    ];
    let cols = "id,ti,si,bi,b,r,f,d,m,sm,s,vs,ch,nch,vb,bn,g,dt,tm,dt2,dto,odt,sdt,mx,vmx,x,v";
    let marks: Vec<String> = (1..=27).map(|i| format!("@p{i}")).collect();
    let n = c.execute(&format!("INSERT INTO {t} ({cols}) VALUES ({})", marks.join(",")), &params).unwrap();
    assert_eq!(n, 1);
    for round in 0..2 {
        let sql = format!("SELECT {cols} FROM {t} WHERE id = @p1");
        let mut rows = c.query(&sql, &(1i32,)).unwrap();
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get::<i32, _>(0).unwrap(), 1);
        assert_eq!(row.get::<u8, _>("ti").unwrap(), 200);
        assert_eq!(row.get::<i16, _>("si").unwrap(), -300);
        assert_eq!(row.get::<i64, _>("bi").unwrap(), -1i64 << 40);
        assert!(row.get::<bool, _>("b").unwrap());
        assert_eq!(row.get::<f32, _>("r").unwrap(), 1.5);
        assert_eq!(row.get::<f64, _>("f").unwrap(), -2.25);
        assert_eq!(row.get::<Decimal, _>("d").unwrap().to_string(), "-12345.6789");
        assert_eq!(row.get::<Decimal, _>("m").unwrap().to_string(), "-12345.6789");
        assert_eq!(row.get::<Decimal, _>("sm").unwrap().to_string(), "-12345.6789");
        assert_eq!(row.get::<&str, _>("s").unwrap(), "nvarchar ü");
        assert_eq!(row.get::<&str, _>("vs").unwrap(), "plain");
        assert_eq!(row.get::<&str, _>("ch").unwrap(), "ab  ");
        assert_eq!(row.get::<&str, _>("nch").unwrap(), "é  ");
        assert_eq!(row.get::<&[u8], _>("vb").unwrap(), &[1, 2, 3]);
        assert_eq!(row.get::<&[u8], _>("bn").unwrap(), &[9, 8, 7]);
        assert_eq!(row.get::<Guid, _>("g").unwrap(), guid);
        assert_eq!(row.get::<Date, _>("dt").unwrap(), date);
        assert_eq!(row.get::<Time, _>("tm").unwrap(), time);
        assert_eq!(row.get::<DateTime, _>("dt2").unwrap(), dt);
        assert_eq!(row.get::<DateTimeOffset, _>("dto").unwrap(), dto);
        let odt = row.get::<DateTime, _>("odt").unwrap();
        assert_eq!((odt.date, odt.time.hour, odt.time.second), (date, 13, 15));
        let sdt = row.get::<DateTime, _>("sdt").unwrap();
        assert_eq!((sdt.date, sdt.time.hour, sdt.time.minute, sdt.time.second), (date, 13, 14, 0));
        assert_eq!(row.get::<&str, _>("mx").unwrap(), big);
        assert_eq!(row.get::<&[u8], _>("vmx").unwrap(), &bigbin[..]);
        assert_eq!(row.get::<&str, _>("x").unwrap(), "<a>1</a>");
        assert_eq!(row.get::<i32, _>("v").unwrap(), 42);
        drop(rows);
        let _ = round;
    }
    // Typed NULLs of every kind.
    let nulls: [&(dyn ToSql + Sync); 6] =
        [&2i32, &None::<i64>, &None::<String>, &None::<Vec<u8>>, &None::<Decimal>, &None::<DateTime>];
    c.execute(&format!("INSERT INTO {t} (id, bi, s, vb, d, dt2) VALUES (@p1, @p2, @p3, @p4, @p5, @p6)"), &nulls)
        .unwrap();
    let (a, b, d): (Option<i64>, Option<String>, Option<Decimal>) =
        c.query_one(&format!("SELECT bi, s, d FROM {t} WHERE id = 2"), &()).unwrap();
    assert_eq!((a, b, d), (None, None, None));
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn system_time_and_duration() {
    let mut c = conn!();
    let now = UNIX_EPOCH
        + Duration::from_nanos(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64 / 100 * 100);
    let back: SystemTime = c.query_scalar("SELECT @p1", &(now,)).unwrap();
    assert_eq!(back, now);
    let d = Duration::from_millis(3_723_456);
    let back: Duration = c.query_scalar("SELECT @p1", &(d,)).unwrap();
    assert_eq!(back, d);
}

#[test]
fn many_rows_and_results() {
    let mut c = conn!();
    let n = c
        .for_each(
            concat!(
                "SELECT TOP (5000) ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS n, REPLICATE(N'é', 100) FROM ",
                tally!()
            ),
            &(),
            |row| {
                let s: &str = row.get(1)?;
                assert_eq!(s.chars().count(), 100);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(n, 5000);
    let mut rows = c.query("SELECT 1 AS a; SELECT 'x' AS b, 2 AS c; SELECT 3", &()).unwrap();
    assert_eq!(rows.columns()[0].name(), "a");
    assert_eq!(rows.next().unwrap().unwrap().get::<i32, _>(0).unwrap(), 1);
    assert!(rows.next().unwrap().is_none());
    assert!(rows.next_result().unwrap());
    assert_eq!(rows.columns().len(), 2);
    let row = rows.next().unwrap().unwrap();
    assert_eq!(row.get::<&str, _>("b").unwrap(), "x");
    assert!(rows.next_result().unwrap());
    assert!(!rows.next_result().unwrap());
    drop(rows);
    // Dropped part-way: the rest is read.
    let mut rows = c.query(concat!("SELECT TOP (3000) 1 FROM ", tally!()), &()).unwrap();
    rows.next().unwrap().unwrap();
    drop(rows);
    assert_eq!(c.query_scalar::<i32, _>("SELECT 9", &()).unwrap(), 9);
}

#[test]
fn affected_rows() {
    let mut c = conn!();
    let t = table(&mut c, "id int PRIMARY KEY, v int");
    assert_eq!(c.execute(&format!("INSERT INTO {t} VALUES (1, 1), (2, 2), (3, 3)"), &()).unwrap(), 3);
    assert_eq!(c.execute(&format!("UPDATE {t} SET v = v + 1 WHERE id > @p1"), &(1i32,)).unwrap(), 2);
    assert_eq!(c.execute(&format!("UPDATE {t} SET v = v + 1 WHERE id > @p1"), &(0i32,)).unwrap(), 3);
    assert_eq!(c.affected_rows(), 3);
    assert_eq!(c.execute(&format!("DELETE FROM {t}"), &()).unwrap(), 3);
    let e = c.execute(&format!("INSERT INTO {t} VALUES (@p1, 1), (@p1, 2)"), &(5i32,)).unwrap_err();
    assert_eq!(e.number(), Some(dbio_mssql::number::DUPLICATE_KEY));
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn transactions() {
    let mut c = conn!();
    let t = table(&mut c, "id int PRIMARY KEY");
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {t} VALUES (1)"), &()).unwrap();
        assert!(tx.in_transaction());
        tx.execute(&format!("INSERT INTO {t} VALUES (@p1)"), &(2i32,)).unwrap();
        tx.commit().unwrap();
    }
    {
        // A transaction whose first statement has parameters.
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {t} VALUES (@p1)"), &(3i32,)).unwrap();
        tx.rollback().unwrap();
    }
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {t} VALUES (4)"), &()).unwrap();
        // Dropped: rolled back.
    }
    assert!(!c.in_transaction());
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {t} VALUES (5)"), &()).unwrap();
        {
            let mut sp = tx.savepoint().unwrap();
            sp.execute(&format!("INSERT INTO {t} VALUES (6)"), &()).unwrap();
            sp.rollback().unwrap();
        }
        {
            let mut sp = tx.savepoint().unwrap();
            sp.execute(&format!("INSERT INTO {t} VALUES (7)"), &()).unwrap();
            sp.commit().unwrap();
        }
        tx.commit().unwrap();
    }
    // A failed BEGIN batch: the statement does not compile, nothing began.
    {
        let mut tx = c.transaction().unwrap();
        assert!(tx.execute("SELEC 1", &()).is_err());
        tx.execute(&format!("INSERT INTO {t} VALUES (8)"), &()).unwrap();
        tx.rollback().unwrap();
    }
    // XACT_ABORT: an error rolls the whole transaction back.
    c.execute("SET XACT_ABORT ON", &()).unwrap();
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {t} VALUES (9)"), &()).unwrap();
        assert!(tx.execute(&format!("INSERT INTO {t} VALUES (9)"), &()).is_err());
        assert!(matches!(tx.execute("SELECT 1", &()), Err(Error::TxAborted)));
        assert!(matches!(tx.commit(), Err(Error::TxAborted)));
    }
    c.execute("SET XACT_ABORT OFF", &()).unwrap();
    {
        let tx = c.transaction_with(TxOptions { isolation: Some(IsolationLevel::Serializable) }).unwrap();
        tx.commit().unwrap();
        let mut tx = c.transaction_with(TxOptions { isolation: Some(IsolationLevel::Serializable) }).unwrap();
        let level: i16 = tx
            .query_scalar("SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID", &())
            .unwrap();
        assert_eq!(level, 4);
        tx.commit().unwrap();
        let level: i16 = c
            .query_scalar("SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID", &())
            .unwrap();
        assert_eq!(level, 2);
    }
    let ids: Vec<(i32,)> = c.query_all(&format!("SELECT id FROM {t} ORDER BY id"), &()).unwrap();
    assert_eq!(ids, vec![(1,), (2,), (5,), (7,)]);
    let r: std::result::Result<(), Error> = c.transaction_fn(|tx| {
        tx.execute(&format!("INSERT INTO {t} VALUES (10)"), &())?;
        Err(Error::NoRows)
    });
    assert!(r.is_err());
    assert_eq!(c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap(), 4);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn batches() {
    let mut c = conn!();
    let t = table(&mut c, "id int PRIMARY KEY, s nvarchar(20)");
    let mut b = c.batch();
    for i in 0..5 {
        b.add(&format!("INSERT INTO {t} VALUES (@p1, @p2)"), &(i, "v"));
    }
    b.add(&format!("SELECT COUNT(*) FROM {t}"), &());
    b.add(&format!("INSERT INTO {t} VALUES (@p1, @p2)"), &(0i32, "dup"));
    b.add(&format!("SELECT s FROM {t} WHERE id = @p1"), &(3i32,));
    let mut r = b.send().unwrap();
    for _ in 0..5 {
        assert_eq!(r.execute().unwrap(), 1);
    }
    assert_eq!(r.query_scalar::<i32>().unwrap(), 5);
    assert_eq!(r.execute().unwrap_err().number(), Some(2627));
    assert_eq!(r.query_scalar::<String>().unwrap(), "v");
    r.finish().unwrap();
    // A large batch goes out window by window.
    let mut b = c.batch();
    for i in 100..3100 {
        b.add(&format!("INSERT INTO {t} VALUES (@p1, @p2)"), &(i, "w"));
    }
    let mut r = b.send().unwrap();
    while r.remaining() > 0 {
        assert_eq!(r.execute().unwrap(), 1);
    }
    drop(r);
    assert_eq!(c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {t}"), &()).unwrap(), 3005);
    // Dropped unread.
    let mut b = c.batch();
    b.add("SELECT 1", &()).add("SELECT @p1", &(2i32,));
    drop(b.send().unwrap());
    assert_eq!(c.query_scalar::<i32, _>("SELECT 3", &()).unwrap(), 3);
    c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
}

#[test]
fn reset_and_cache() {
    let mut c = conn!();
    for i in 0..3 {
        assert_eq!(c.query_scalar::<i32, _>("SELECT @p1", &(i,)).unwrap(), i);
    }
    c.execute("CREATE TABLE #tmp (a int)", &()).unwrap();
    c.reset().unwrap();
    assert!(c.execute("SELECT * FROM #tmp", &()).is_err());
    assert_eq!(c.query_scalar::<i32, _>("SELECT @p1", &(7i32,)).unwrap(), 7);
    c.clear_statement_cache();
    assert_eq!(c.query_scalar::<i32, _>("SELECT @p1", &(8i32,)).unwrap(), 8);
    // A small cache evicts.
    let mut cfg: Config = url().unwrap().parse().unwrap();
    cfg.statement_cache_capacity(2);
    let mut c = Conn::connect_config(&cfg).unwrap();
    for i in 0..10 {
        let sql = format!("SELECT @p1 + {i}");
        assert_eq!(c.query_scalar::<i32, _>(&sql, &(1i32,)).unwrap(), 1 + i);
        assert_eq!(c.query_scalar::<i32, _>(&sql, &(1i32,)).unwrap(), 1 + i);
    }
    // No cache: sp_executesql.
    cfg.statement_cache_capacity(0);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.query_scalar::<i32, _>("SELECT @p1", &(4i32,)).unwrap(), 4);
}

#[cfg(not(feature = "tls"))]
#[test]
fn login_in_the_clear_without_tls() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.encrypt(Encrypt::Off);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(!c.is_encrypted());
    assert_eq!(c.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
}

#[cfg(feature = "tls")]
#[test]
fn encryption_modes() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.encrypt(Encrypt::On);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(c.is_encrypted());
    let s: String = c.query_scalar("SELECT REPLICATE('a', 20000)", &()).unwrap();
    assert_eq!(s.len(), 8000);
    cfg.encrypt(Encrypt::Login);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(!c.is_encrypted());
    assert_eq!(c.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
}

#[test]
fn login_failure() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.password("wrong");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert_eq!(e.number(), Some(dbio_mssql::number::LOGIN_FAILED), "{e}");
}

#[test]
fn pool() {
    let Some(u) = url() else { return };
    let pool = dbio_mssql::pool(&u, PoolConfig::default()).unwrap();
    let mut c = pool.get().unwrap();
    assert_eq!(c.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
}

/// `varchar` in the single-byte code pages beyond Windows-1252, read as
/// `String`, equals what the server converts to `nvarchar` itself.
#[test]
fn varchar_code_pages() {
    let mut c = conn!();
    for (collation, text) in [
        ("Cyrillic_General_CI_AS", "Привет, мир № 1"),
        ("Polish_CI_AS", "Zażółć gęślą jaźń"),
        ("Greek_CI_AS", "Καλημέρα κόσμε"),
        ("Turkish_CI_AS", "Işık ğüşöç İ"),
        ("Hebrew_CI_AS", "שלום עולם"),
        ("Arabic_CI_AS", "مرحبا بالعالم"),
        ("Estonian_CI_AS", "Tere õhtust, šokolaad"),
        ("Vietnamese_CI_AS", "Xin chào"),
        ("Thai_CI_AS", "สวัสดีชาวโลก"),
        ("SQL_Latin1_General_CP437_CI_AS", "Grüße ½ ░▒▓"),
        ("SQL_Latin1_General_CP850_CI_AS", "Ça coûte 5 €"),
        ("SQL_Latin1_General_CP1251_CI_AS", "Ещё"),
    ] {
        let t = table(&mut c, &format!("v varchar(100) COLLATE {collation}"));
        c.execute(&format!("INSERT INTO {t} VALUES (@p1)"), &(text,)).unwrap();
        let (got, want): (String, String) =
            c.query_one(&format!("SELECT v, CAST(v AS nvarchar(100)) FROM {t}"), &()).unwrap();
        assert_eq!(got, want, "{collation}");
        c.execute(&format!("DROP TABLE {t}"), &()).unwrap();
    }
}

/// A named instance found through the browser service: a stand-in for the
/// service on 127.0.0.1:1434 answers with the test server's port.
#[test]
fn named_instance_through_the_browser() {
    let Some(u) = url() else { return };
    let base: Config = u.parse().unwrap();
    let Ok(sock) = std::net::UdpSocket::bind("127.0.0.1:1434") else {
        eprintln!("UDP 1434 is taken; skipping");
        return;
    };
    let port: u16 = u
        .split_once("@")
        .and_then(|(_, h)| h.split(['?', '/']).next()?.rsplit_once(':')?.1.parse().ok())
        .unwrap_or(1433);
    let browser = std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        let (n, from) = sock.recv_from(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"\x04DBIOTEST\0");
        let text = format!("ServerName;X;InstanceName;DBIOTEST;IsClustered;No;Version;16.0;tcp;{port};;");
        let mut r = vec![5];
        r.extend_from_slice(&(text.len() as u16).to_le_bytes());
        r.extend_from_slice(text.as_bytes());
        sock.send_to(&r, from).unwrap();
    });
    let mut cfg = base.clone();
    cfg.host("127.0.0.1", 1).named_instance("DBIOTEST");
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert_eq!(c.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
    browser.join().unwrap();
    // No service answering: a bounded wait and an error.
    let mut cfg = base.clone();
    cfg.host("127.0.0.1", 1).named_instance("NOBODY").connect_timeout(Duration::from_millis(300));
    let t = std::time::Instant::now();
    assert!(Conn::connect_config(&cfg).is_err());
    assert!(t.elapsed() < Duration::from_secs(5));
}

/// A statement that outlasts the I/O timeout is cancelled with an
/// ATTENTION, and the connection goes on: alone, with rows half read, in a
/// transaction (which is rolled back), and after a batch that began one.
#[test]
fn io_timeout_cancels_the_statement() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.io_timeout(Some(Duration::from_millis(400)));
    let mut c = Conn::connect_config(&cfg).unwrap();
    let wait = "WAITFOR DELAY '00:00:03'";

    let t = std::time::Instant::now();
    let r = c.execute(wait, &());
    assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
    assert!(t.elapsed() < Duration::from_secs(2));
    assert!(!c.is_closed());
    assert_eq!(c.query_scalar::<i32, _>("SELECT 1", &()).unwrap(), 1);
    // A parameterized statement, then the same one again on its handle.
    for _ in 0..2 {
        let r = c.execute("WAITFOR DELAY @p1", &("00:00:03",));
        assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
    }
    assert_eq!(c.query_scalar::<i64, _>("SELECT @p1 + 1", &(1i64,)).unwrap(), 2);

    // Rows: the first arrives, the wait for the rest times out.
    {
        let mut rows = c.query(&format!("SELECT 1 AS a FROM {}; {wait}; SELECT 2", tally!()), &()).unwrap();
        assert!(rows.next().unwrap().is_some());
        let mut err = None;
        loop {
            match rows.next() {
                Ok(Some(_)) => {}
                Ok(None) => match rows.next_result() {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                },
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        assert!(matches!(err, Some(Error::Timeout)), "{err:?}");
    }
    assert_eq!(c.query_scalar::<i32, _>("SELECT 3", &()).unwrap(), 3);

    // In a transaction: rolled back, and its commit says so.
    let name = table(&mut c, "id INT");
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {name} VALUES (1)"), &()).unwrap();
        assert!(matches!(tx.execute(wait, &()), Err(Error::Timeout)));
        assert!(matches!(tx.execute("SELECT 1", &()), Err(Error::TxAborted)));
        assert!(matches!(tx.commit(), Err(Error::TxAborted)));
    }
    assert_eq!(c.query_scalar::<i32, _>("SELECT @@TRANCOUNT", &()).unwrap(), 0);
    assert_eq!(c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap(), 0);
    // Rolled back by hand instead.
    {
        let mut tx = c.transaction().unwrap();
        tx.execute(&format!("INSERT INTO {name} VALUES (1)"), &()).unwrap();
        assert!(matches!(tx.execute(wait, &()), Err(Error::Timeout)));
        tx.rollback().unwrap();
    }
    assert_eq!(c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap(), 0);

    // A batch that began a transaction of its own before the wait.
    let r = c.execute(&format!("BEGIN TRANSACTION; INSERT INTO {name} VALUES (2); {wait}"), &());
    assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
    assert_eq!(c.query_scalar::<i32, _>("SELECT @@TRANCOUNT", &()).unwrap(), 0);
    assert_eq!(c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap(), 0);
    // And one that committed it before.
    let r = c.execute(&format!("BEGIN TRANSACTION; INSERT INTO {name} VALUES (3); COMMIT; {wait}"), &());
    assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
    assert_eq!(c.query_scalar::<i32, _>(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap(), 1);
    c.execute(&format!("DROP TABLE {name}"), &()).unwrap();
}

/// Bulk copy: rows of every common type, strings longer than a packet,
/// NULLs, decimals at fewer places, the server converting to the table's
/// types; a load dropped part-way keeps nothing; a mismatch is refused.
#[test]
fn bulk_insert() {
    let mut c = conn!();
    let name = table(
        &mut c,
        "id INT NOT NULL, big BIGINT, name NVARCHAR(MAX), code VARCHAR(20), price DECIMAL(12,3), \
         at DATETIME2(3), d DATE, ok BIT, f FLOAT, raw VARBINARY(MAX), g UNIQUEIDENTIFIER, small SMALLINT",
    );
    let cols = ["id", "big", "name", "code", "price", "at", "d", "ok", "f", "raw", "g", "small"];
    let long = "é".repeat(10_000);
    let at = DateTime {
        date: Date { year: 2024, month: 2, day: 29 },
        time: Time { hour: 13, minute: 14, second: 15, nanos: 123_000_000 },
    };
    let mut b = c.bulk_insert(&name, &cols).unwrap();
    for i in 0..5000i32 {
        let price: Decimal = if i % 2 == 0 { "12.5".parse().unwrap() } else { "7.125".parse().unwrap() };
        let text: &str = if i == 7 { &long } else { "short" };
        let raw: Option<Vec<u8>> = if i % 3 == 0 { None } else { Some(vec![i as u8; (i % 50) as usize]) };
        b.send(&(
            i,
            if i % 5 == 0 { None } else { Some(i64::from(i) * 1_000_000_007) },
            text,
            format!("c{i}"),
            price,
            at,
            at.date,
            i % 2 == 0,
            f64::from(i) / 4.0,
            raw,
            Guid([i as u8; 16]),
            42i64,
        ))
        .unwrap();
    }
    assert_eq!(b.finish().unwrap(), 5000);
    let n: i32 = c.query_scalar(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap();
    assert_eq!(n, 5000);
    let (big, text, code, price, ok, f, small): (Option<i64>, String, String, Decimal, bool, f64, i16) =
        c.query_one(&format!("SELECT big, name, code, price, ok, f, small FROM {name} WHERE id = 7"), &()).unwrap();
    assert_eq!(big, Some(7_000_000_049));
    assert_eq!(text, long);
    assert_eq!(code, "c7");
    assert_eq!(price.to_string(), "7.125");
    assert!(!ok);
    assert_eq!(f, 1.75);
    assert_eq!(small, 42);
    let (big, raw, got_at): (Option<i64>, Option<Vec<u8>>, DateTime) =
        c.query_one(&format!("SELECT big, raw, at FROM {name} WHERE id = 0"), &()).unwrap();
    assert_eq!((big, raw), (None, None));
    assert_eq!(got_at, at);
    let raw: Vec<u8> = c.query_scalar(&format!("SELECT raw FROM {name} WHERE id = 49"), &()).unwrap();
    assert_eq!(raw, vec![49u8; 49]);

    // Dropped part-way, past several packets: nothing kept, and the
    // connection goes on.
    {
        let mut b = c.bulk_insert(&name, &["id", "name"]).unwrap();
        for i in 0..20_000i32 {
            b.send(&(100_000 + i, "dropped")).unwrap();
        }
    }
    let n: i32 = c.query_scalar(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap();
    assert_eq!(n, 5000);

    // Another type in a later row is refused, the row left out; the load
    // goes on.
    let mut b =
        c.bulk_insert_with(&name, &["id", "name"], BulkOptions { table_lock: true, ..Default::default() }).unwrap();
    b.send(&(1, "a")).unwrap();
    assert!(matches!(b.send(&("x", "b")), Err(Error::Conversion(_))));
    assert!(b.send(&(1,)).is_err());
    b.send(&(2, "b")).unwrap();
    assert_eq!(b.finish().unwrap(), 2);
    // No rows: nothing sent at all.
    assert_eq!(c.bulk_insert(&name, &["id"]).unwrap().finish().unwrap(), 0);
    // A NULL in a NOT NULL column, a string too long, a number out of range.
    let mut b = c.bulk_insert(&name, &["id", "code", "small"]).unwrap();
    assert!(matches!(b.send(&(None::<i32>, "x", 1)), Err(Error::Conversion(_))));
    assert!(matches!(b.send(&(1, "x".repeat(21), 1)), Err(Error::Conversion(_))));
    assert!(matches!(b.send(&(1, "x", 40_000)), Err(Error::Conversion(_))));
    assert_eq!(b.finish().unwrap(), 0);
    // The server's own refusal: a column the table has not.
    let mut b = c.bulk_insert(&name, &["nope"]).unwrap();
    assert!(matches!(b.send(&(1,)), Err(Error::Db(_))));
    assert!(b.finish().is_err());
    // Dropped after the first row, with the rows not yet sent.
    {
        let mut b = c.bulk_insert(&name, &["id"]).unwrap();
        b.send(&(77,)).unwrap();
    }
    // In a transaction rolled back, the rows go with it.
    {
        let mut tx = c.transaction().unwrap();
        let mut b = tx.bulk_insert(&name, &["id"]).unwrap();
        b.send(&(9_999_999,)).unwrap();
        assert_eq!(b.finish().unwrap(), 1);
        tx.rollback().unwrap();
    }
    let n: i32 = c.query_scalar(&format!("SELECT COUNT(*) FROM {name}"), &()).unwrap();
    assert_eq!(n, 5002);
    // Text into code pages, decimals rounded, dates at other precisions.
    let other = table(
        &mut c,
        "a VARCHAR(10) COLLATE Latin1_General_CI_AS, b CHAR(4) COLLATE Cyrillic_General_CI_AS,          c VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC_UTF8, n NCHAR(3), m MONEY, sm SMALLMONEY,          dt DATETIME, sdt SMALLDATETIME, t TIME(0), dto DATETIMEOFFSET(2), r REAL, tiny TINYINT, bin BINARY(3)",
    );
    let cols = ["a", "b", "c", "n", "m", "sm", "dt", "sdt", "t", "dto", "r", "tiny", "bin"];
    let at = DateTime {
        date: Date { year: 2023, month: 12, day: 31 },
        time: Time { hour: 23, minute: 59, second: 59, nanos: 999_999_900 },
    };
    let dto = DateTimeOffset { local: at, offset_minutes: 120 };
    let mut b = c.bulk_insert(&other, &cols).unwrap();
    b.send(&(
        "€uro",
        "Жук",
        "日本€",
        "é",
        "12.34567".parse::<Decimal>().unwrap(),
        3i32,
        at,
        at,
        at.time,
        dto,
        1.5f64,
        200i32,
        vec![1u8],
    ))
    .unwrap();
    b.send(&("", "", "", "", 0i64, 0i64, at.date, at.date, at.time, dto, 0i32, 0i32, Vec::<u8>::new())).unwrap();
    assert_eq!(b.finish().unwrap(), 2);
    let w = format!("FROM {other} WHERE a <> ''");
    let text: (String, String, String, String, Decimal, Decimal, f32, u8, Vec<u8>) =
        c.query_one(&format!("SELECT a, b, c, n, m, sm, r, tiny, bin {w}"), &()).unwrap();
    assert_eq!((text.0.as_str(), text.1.as_str(), text.2.as_str(), text.3.as_str()), ("€uro", "Жук ", "日本€", "é  "));
    assert_eq!((text.4.to_string(), text.5.to_string()), ("12.3457".to_string(), "3.0000".to_string()));
    assert_eq!((text.6, text.7, text.8), (1.5, 200, vec![1, 0, 0]));
    let times: (DateTime, DateTime, Time, DateTimeOffset) =
        c.query_one(&format!("SELECT dt, sdt, t, dto {w}"), &()).unwrap();
    let next = Date { year: 2024, month: 1, day: 1 };
    let midnight = Time { hour: 0, minute: 0, second: 0, nanos: 0 };
    assert_eq!(times.0, DateTime { date: next, time: midnight });
    assert_eq!(times.1, DateTime { date: next, time: midnight });
    assert_eq!(times.2, midnight);
    assert_eq!(times.3.local, DateTime { date: next, time: midnight });
    c.execute(&format!("DROP TABLE {name}; DROP TABLE {other}"), &()).unwrap();
}

/// Table-valued parameters: rows of several types, NULLs, a long string,
/// decimals at several scales, an empty table, and the statement cached.
#[test]
fn table_valued_parameters() {
    let mut c = conn!();
    let ty_name = format!("dbio_tvp_{}", std::process::id());
    c.execute(&format!("IF TYPE_ID('dbo.{ty_name}') IS NOT NULL DROP TYPE dbo.{ty_name}"), &()).unwrap();
    c.execute(
        &format!("CREATE TYPE dbo.{ty_name} AS TABLE (id INT NOT NULL, name NVARCHAR(MAX), price DECIMAL(12,3), code VARCHAR(10))"),
        &(),
    )
    .unwrap();
    let long = "x".repeat(9000);
    let full = format!("dbo.{ty_name}");
    for _ in 0..2 {
        let rows: Vec<(i32, Option<&str>, Decimal, &str)> = vec![
            (1, Some("one"), "1.5".parse().unwrap(), "a"),
            (2, None, "2.125".parse().unwrap(), "b"),
            (3, Some(&long), "3".parse().unwrap(), "c"),
        ];
        let tvp = TableValue::new(&full, &rows);
        let (n, total, len): (i32, Decimal, i64) = c
            .query_one(
                "SELECT COUNT(*), SUM(price), SUM(CAST(LEN(name) AS bigint)) FROM @p1 WHERE id > @p2",
                &(tvp, 0i32),
            )
            .unwrap();
        assert_eq!((n, total.to_string().as_str(), len), (3, "6.625", 9003));
        let names: Vec<(i32, Option<String>, String)> =
            c.query_all("SELECT id, name, code FROM @p1 ORDER BY id", &(tvp,)).unwrap();
        assert_eq!(names[1], (2, None, "b".to_string()));
    }
    let empty: [(i32, &str, Decimal, &str); 0] = [];
    let n: i32 = c.query_scalar("SELECT COUNT(*) FROM @p1", &(TableValue::new(&full, &empty),)).unwrap();
    assert_eq!(n, 0);
    // A NULL in a NOT NULL column is the server's to refuse; the connection goes on.
    let bad = [(None::<i32>, "x", Decimal::new(1, 0), "y")];
    assert!(matches!(c.execute("SELECT * FROM @p1", &(TableValue::new(&full, &bad),)), Err(Error::Db(_))));
    c.execute(&format!("DROP TYPE dbo.{ty_name}"), &()).unwrap();
}

#[test]
fn access_token_reaches_the_server() {
    let Some(u) = url() else { return };
    let mut cfg: dbio_mssql::Config = u.parse().unwrap();
    cfg.access_token("not-a-real-token");
    // A server without Entra ID refuses the token, or the option: either
    // way an answer, not a broken exchange.
    match Conn::connect_config(&cfg) {
        Err(e @ (Error::Db(_) | Error::Config(_))) => eprintln!("refused: {e}"),
        Err(e) => panic!("{e:?}"),
        Ok(_) => panic!("a made-up token was taken"),
    }
}
