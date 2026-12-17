//! Tests against a running server. They are skipped unless MYSQL_URL is set,
//! e.g. `mysql://bench:bench@127.0.0.1:3306/dbio_test?ssl-mode=disabled`.

use dbio_mysql::types::column_type;
use dbio_mysql::{Config, Conn, Date, DateTime, Decimal, Error, IsolationLevel, PoolConfig, Time, ToSql, TxOptions};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.execute(format!("DROP TABLE IF EXISTS {name}").as_str(), &()).unwrap();
    c.execute(format!("CREATE TABLE {name} ({ddl}) ENGINE=InnoDB").as_str(), &()).unwrap();
    name
}

#[test]
fn scalars_text_and_binary() {
    let mut c = conn!();
    // No parameters: the text protocol.
    let v: i64 = c.query_scalar("SELECT 41 + 1", &()).unwrap();
    assert_eq!(v, 42);
    // Parameters: prepared, binary rows.
    let v: i64 = c.query_scalar("SELECT ? + 1", &(41i64,)).unwrap();
    assert_eq!(v, 42);
    let v: i32 = c.query_scalar("SELECT CAST(? AS SIGNED) * 2", &(21i32,)).unwrap();
    assert_eq!(v, 42);
    let r = c.query_scalar::<i8, _, _>("SELECT 1000", &());
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    let r = c.query_scalar::<u8, _, _>("SELECT CAST(? AS SIGNED)", &(-1i64,));
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    let s: String = c.query_scalar("SELECT CONCAT(?, '-', ?)", &("a", 7i32)).unwrap();
    assert_eq!(s, "a-7");
    let none: Option<i64> = c.query_scalar("SELECT ?", &(None::<i64>,)).unwrap();
    assert_eq!(none, None);
    let r = c.query_scalar::<i64, _, _>("SELECT NULL", &());
    assert!(matches!(r, Err(Error::Conversion(_))));
    let r = c.query_scalar::<i64, _, _>("SELECT ?", &(1i64, 2i64));
    assert!(matches!(r, Err(Error::ParamCount { expected: 1, got: 2 })), "{r:?}");
    assert!(matches!(c.query_one::<(i64,), _, _>("SELECT 1 FROM DUAL WHERE 1 = 0", &()), Err(Error::NoRows)));
    assert!(matches!(c.query_one::<(i64,), _, _>("SELECT 1 UNION ALL SELECT 2", &()), Err(Error::TooManyRows)));
    c.ping().unwrap();
}

#[test]
fn types_round_trip_both_protocols() {
    let mut c = conn!();
    let t = table(
        &mut c,
        "id INT PRIMARY KEY, ti TINYINT, si SMALLINT, mi MEDIUMINT, bi BIGINT, ubi BIGINT UNSIGNED, \
         f FLOAT, d DOUBLE, dec1 DECIMAL(20,6), b BOOL, s VARCHAR(64), tx TEXT, bin VARBINARY(16), bl BLOB, \
         dt DATETIME(6), ts TIMESTAMP(6) NULL, dd DATE, tm TIME(6), yr YEAR, j JSON, e ENUM('x','y'), n INT NULL",
    );
    let dt =
        DateTime { date: Date { year: 2024, month: 2, day: 29 }, hour: 13, minute: 14, second: 15, micros: 123_456 };
    let tm = Time { negative: true, hours: 100, minutes: 2, seconds: 3, micros: 4 };
    let ins = format!("INSERT INTO {t} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
    let params: [&(dyn ToSql + Sync); 22] = [
        &1i32,
        &-128i8,
        &-32768i16,
        &8_388_607i32,
        &i64::MIN,
        &u64::MAX,
        &1.5f32,
        &-2.25f64,
        &Decimal("12345678901234.123456".into()),
        &true,
        &"héllo",
        &"long text",
        &[0u8, 1, 2, 255].as_slice(),
        &vec![9u8; 3],
        &dt,
        &dt,
        &Date { year: 1999, month: 12, day: 31 },
        &tm,
        &2024i32,
        &r#"{"a": 1}"#,
        &"y",
        &None::<i32>,
    ];
    assert_eq!(c.execute(ins.as_str(), &params).unwrap(), 1);

    // Read it all back once over the binary protocol and once as text.
    for q in [format!("SELECT * FROM {t} WHERE id = ?"), format!("SELECT * FROM {t} WHERE id = 1")] {
        let binary = q.contains('?');
        let mut rows = if binary { c.query(q.as_str(), &(1i32,)).unwrap() } else { c.query(q.as_str(), &()).unwrap() };
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get::<i32, _>("id").unwrap(), 1);
        assert_eq!(row.get::<i8, _>("ti").unwrap(), -128);
        assert_eq!(row.get::<i16, _>("si").unwrap(), -32768);
        assert_eq!(row.get::<i32, _>("mi").unwrap(), 8_388_607);
        assert_eq!(row.get::<i64, _>("bi").unwrap(), i64::MIN);
        assert_eq!(row.get::<u64, _>("ubi").unwrap(), u64::MAX);
        assert!(row.get::<i64, _>("ubi").is_err());
        assert_eq!(row.get::<f32, _>("f").unwrap(), 1.5);
        assert_eq!(row.get::<f64, _>("d").unwrap(), -2.25);
        assert_eq!(row.get::<Decimal, _>("dec1").unwrap().0, "12345678901234.123456");
        assert_eq!(row.get::<f64, _>("dec1").unwrap(), "12345678901234.123456".parse::<f64>().unwrap());
        assert!(row.get::<bool, _>("b").unwrap());
        assert_eq!(row.get::<&str, _>("s").unwrap(), "héllo");
        assert_eq!(row.get::<String, _>("tx").unwrap(), "long text");
        assert_eq!(row.get::<&[u8], _>("bin").unwrap(), &[0, 1, 2, 255]);
        assert_eq!(row.get::<Vec<u8>, _>("bl").unwrap(), vec![9; 3]);
        assert_eq!(row.get::<DateTime, _>("dt").unwrap(), dt);
        assert_eq!(row.get::<DateTime, _>("ts").unwrap(), dt);
        let st: SystemTime = row.get("dt").unwrap();
        assert_eq!(st.duration_since(UNIX_EPOCH).unwrap().as_micros() as i64, dt.unix_micros());
        assert_eq!(row.get::<Date, _>("dd").unwrap(), Date { year: 1999, month: 12, day: 31 });
        assert!(row.get::<Date, _>("dt").is_err());
        assert_eq!(row.get::<Time, _>("tm").unwrap(), tm);
        assert!(row.get::<Duration, _>("tm").is_err());
        assert_eq!(row.get::<u16, _>("yr").unwrap(), 2024);
        assert!(row.get::<&str, _>("j").unwrap().contains("\"a\""));
        assert_eq!(row.get::<&str, _>("e").unwrap(), "y");
        assert_eq!(row.get::<Option<i32>, _>("n").unwrap(), None);
        assert!(row.get::<i32, _>("n").is_err());
        assert!(matches!(row.get::<i32, _>("nope"), Err(Error::ColumnNotFound)));
        let col = &row.columns()[5];
        assert_eq!(col.name(), "ubi");
        assert_eq!(col.column_type(), column_type::LONGLONG);
        drop(rows);
    }
}

#[test]
fn rows_stream_and_borrow() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY, name VARCHAR(32)");
    let mut b = c.batch();
    for i in 0..500 {
        b.add(&format!("INSERT INTO {t} VALUES (?, ?)"), &(i, format!("n{i}")));
    }
    b.send().unwrap().finish().unwrap();
    for q in
        [format!("SELECT id, name FROM {t} WHERE id >= ? ORDER BY id"), format!("SELECT id, name FROM {t} ORDER BY id")]
    {
        let mut n = 0;
        let mut rows =
            if q.contains('?') { c.query(q.as_str(), &(0,)).unwrap() } else { c.query(q.as_str(), &()).unwrap() };
        assert_eq!(rows.columns().len(), 2);
        while let Some(row) = rows.next().unwrap() {
            let (id, name): (i32, &str) = (row.get(0).unwrap(), row.get(1).unwrap());
            assert_eq!(id, n);
            assert_eq!(name, format!("n{n}"));
            n += 1;
        }
        assert_eq!(n, 500);
    }
    // Dropping rows half-read leaves the connection ready.
    {
        let mut rows = c.query(format!("SELECT id FROM {t} WHERE id > ?").as_str(), &(0,)).unwrap();
        rows.next().unwrap();
    }
    let all: Vec<(i32, String)> =
        c.query_all(format!("SELECT id, name FROM {t} WHERE id < ?").as_str(), &(3,)).unwrap();
    assert_eq!(all, vec![(0, "n0".into()), (1, "n1".into()), (2, "n2".into())]);
    let n = c.for_each(format!("SELECT id FROM {t}").as_str(), &(), |_| Ok(())).unwrap();
    assert_eq!(n, 500);
}

#[test]
fn errors_leave_the_connection_usable() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY AUTO_INCREMENT, v INT");
    assert_eq!(c.execute(format!("INSERT INTO {t} (v) VALUES (?)").as_str(), &(5,)).unwrap(), 1);
    assert_eq!(c.last_insert_id(), 1);
    let e = c.execute(format!("INSERT INTO {t} VALUES (?, ?)").as_str(), &(1, 1)).unwrap_err();
    assert_eq!(e.code(), Some(1062), "{e}");
    assert_eq!(e.as_db().unwrap().state, "23000");
    assert!(!e.is_fatal());
    let e = c.execute("SELEC 1", &()).unwrap_err();
    assert_eq!(e.code(), Some(1064));
    let e = c.query_scalar::<i64, _, _>("SELECT nope FROM DUAL WHERE 1 = ?", &(1,)).unwrap_err();
    assert_eq!(e.code(), Some(1054));
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 7", &()).unwrap(), 7);
    let n = c.execute(format!("UPDATE {t} SET v = v + 1 WHERE id = ?").as_str(), &(1,)).unwrap();
    assert_eq!(n, 1);
}

#[test]
fn transactions() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY");
    let ins = format!("INSERT INTO {t} VALUES (?)");
    let count = format!("SELECT COUNT(*) FROM {t}");

    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(1,)).unwrap();
    assert!(tx.in_transaction());
    tx.commit().unwrap();

    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(2,)).unwrap();
    tx.rollback().unwrap();

    {
        let mut tx = c.transaction().unwrap();
        tx.execute(ins.as_str(), &(3,)).unwrap();
        // Dropped: rolled back.
    }
    assert!(!c.in_transaction());

    // Savepoints.
    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(4,)).unwrap();
    {
        let mut sp = tx.savepoint().unwrap();
        sp.execute(ins.as_str(), &(5,)).unwrap();
        sp.rollback().unwrap();
    }
    {
        let mut sp = tx.savepoint().unwrap();
        sp.execute(ins.as_str(), &(6,)).unwrap();
        sp.commit().unwrap();
    }
    tx.commit().unwrap();
    let ids: Vec<(i32,)> = c.query_all(format!("SELECT id FROM {t} ORDER BY id").as_str(), &()).unwrap();
    assert_eq!(ids, vec![(1,), (4,), (6,)]);

    // A transaction that runs nothing sends nothing.
    c.transaction().unwrap().commit().unwrap();

    // Options, and a statement failing inside does not abort the transaction.
    let opts = TxOptions { isolation: Some(IsolationLevel::Serializable), ..Default::default() };
    let mut tx = c.transaction_with(opts).unwrap();
    assert!(tx.execute(ins.as_str(), &(1,)).is_err());
    tx.execute(ins.as_str(), &(7,)).unwrap();
    tx.commit().unwrap();

    let ro = TxOptions { read_only: true, ..Default::default() };
    let mut tx = c.transaction_with(ro).unwrap();
    let e = tx.execute(ins.as_str(), &(8,)).unwrap_err();
    assert_eq!(e.code(), Some(1792), "{e}"); // ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION
    tx.rollback().unwrap();

    let n: i64 = c.query_scalar(count.as_str(), &()).unwrap();
    assert_eq!(n, 4);

    let r: Result<(), Error> = c.transaction_fn(|tx| {
        tx.execute(ins.as_str(), &(9,))?;
        Err(Error::NoRows)
    });
    assert!(r.is_err());
    let n: i64 = c.query_scalar(count.as_str(), &()).unwrap();
    assert_eq!(n, 4);
}

#[test]
fn batches() {
    let mut c = conn!();
    let t = table(&mut c, "id INT PRIMARY KEY, v VARCHAR(8)");
    let ins = format!("INSERT INTO {t} VALUES (?, ?)");
    let mut b = c.batch();
    b.add(&ins, &(1, "a"));
    b.add(&ins, &(1, "dup"));
    b.add(&ins, &(2, "b"));
    b.add(&format!("SELECT v FROM {t} WHERE id = ?"), &(2,));
    b.add("SELECT 1 + 1", &());
    assert_eq!(b.len(), 5);
    let mut r = b.send().unwrap();
    assert_eq!(r.execute().unwrap(), 1);
    assert_eq!(r.execute().unwrap_err().code(), Some(1062));
    assert_eq!(r.execute().unwrap(), 1);
    assert_eq!(r.query_scalar::<String>().unwrap(), "b");
    assert_eq!(r.query_scalar::<i64>().unwrap(), 2);
    assert_eq!(r.remaining(), 0);
    drop(r);

    // A batch in a transaction, with results left for Drop to read.
    let mut tx = c.transaction().unwrap();
    let mut b = tx.batch();
    for i in 10..20 {
        b.add(&ins, &(i, "x"));
    }
    b.send().unwrap();
    tx.commit().unwrap();
    let n: i64 = c.query_scalar(format!("SELECT COUNT(*) FROM {t}").as_str(), &()).unwrap();
    assert_eq!(n, 12);

    // A batch that fails to build sends nothing.
    let mut b = c.batch();
    b.add(&ins, &(30, "y"));
    b.add("SELEC nonsense ?", &(1,));
    assert!(b.send().is_err());
    let n: i64 = c.query_scalar(format!("SELECT COUNT(*) FROM {t}").as_str(), &()).unwrap();
    assert_eq!(n, 12);
}

#[test]
fn batches_larger_than_the_socket_buffers() {
    // Written all at once, a batch whose replies fill the socket blocks both
    // sides: the server waits for us to read, we wait for it to read.
    let mut c = conn!();
    let n = 100_000i64;
    let sql = "SELECT REPEAT('x', 1000), CAST(? AS SIGNED)";
    let t0 = std::time::Instant::now();
    let mut b = c.batch();
    for i in 0..n {
        b.add(sql, &(i,));
    }
    let mut r = b.send().unwrap();
    for i in 0..n {
        let (s, v): (String, i64) = r.query_one().unwrap();
        assert_eq!((s.len(), v), (1000, i));
    }
    r.finish().unwrap();
    assert!(t0.elapsed() < Duration::from_secs(30), "took {:?}", t0.elapsed());

    // Dropped unread: the drop reads the rest.
    let mut b = c.batch();
    for i in 0..n {
        b.add(sql, &(i,));
    }
    let mut r = b.send().unwrap();
    r.execute().unwrap();
    drop(r);
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 8", &()).unwrap(), 8);

    // One large statement after many small ones.
    let big = "y".repeat(300_000);
    let mut b = c.batch();
    for i in 0..1000i64 {
        b.add("SELECT CAST(? AS SIGNED)", &(i,));
    }
    b.add("SELECT LENGTH(?)", &(big.as_str(),));
    let mut r = b.send().unwrap();
    for i in 0..1000i64 {
        assert_eq!(r.query_scalar::<i64>().unwrap(), i);
    }
    assert_eq!(r.query_scalar::<i64>().unwrap(), 300_000);
    r.finish().unwrap();
}

#[test]
fn statements_and_the_cache() {
    let u = match url() {
        Some(u) => u,
        None => return,
    };
    let mut cfg: Config = u.parse().unwrap();
    cfg.statement_cache_capacity(2);
    let mut c = Conn::connect_config(&cfg).unwrap();
    // More distinct statements than the cache holds: evicted ones are closed
    // on the server and prepared again when they come back.
    for round in 0..3 {
        for k in 0..5i64 {
            let sql = format!("SELECT ? + {k}");
            let v: i64 = c.query_scalar(sql.as_str(), &(round,)).unwrap();
            assert_eq!(v, round + k);
        }
    }
    let s = c.prepare("SELECT ? * 3").unwrap();
    for i in 0..10i64 {
        let v: i64 = c.query_scalar(&s, &(i,)).unwrap();
        assert_eq!(v, i * 3);
    }
    let (params, cols) = c.describe_statement(s).unwrap();
    assert_eq!((params, cols.len()), (1, 1));
    c.close_statement(s).unwrap();
    assert!(c.query_scalar::<i64, _, _>(&s, &(1i64,)).is_err());
    c.clear_statement_cache().unwrap();
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT ? + 0", &(5i64,)).unwrap(), 5);
    c.reset().unwrap();
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT ? + 0", &(6i64,)).unwrap(), 6);
}

#[test]
fn large_values_cross_the_packet_limit() {
    let mut c = conn!();
    // A payload over 16 MiB is split into packets each way. The server must
    // allow packets that large; MariaDB's default is 16 MiB.
    let max: i64 = c.query_scalar("SELECT @@max_allowed_packet", &()).unwrap();
    if max < 32 << 20 {
        eprintln!("max_allowed_packet is {max}; skipping (set it to 32M or more)");
        return;
    }
    let big = vec![b'z'; (1 << 24) + 1000];
    let n: i64 = c.query_scalar("SELECT LENGTH(?)", &(big.as_slice(),)).unwrap();
    assert_eq!(n as usize, big.len());
    let v: Vec<u8> = c.query_scalar("SELECT REPEAT('q', ?)", &((1i64 << 24) + 5,)).unwrap();
    assert_eq!(v.len(), (1 << 24) + 5);
    assert!(v.iter().all(|&b| b == b'q'));
    let v: Vec<u8> = c.query_scalar("SELECT REPEAT('q', 16777215 - 4)", &()).unwrap();
    assert_eq!(v.len(), 16_777_211);
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 1", &()).unwrap(), 1);
}

#[test]
fn procedures_with_several_results() {
    let mut c = conn!();
    let p = format!("dbio_p_{}", std::process::id());
    c.execute(format!("DROP PROCEDURE IF EXISTS {p}").as_str(), &()).unwrap();
    c.execute(format!("CREATE PROCEDURE {p}() BEGIN SELECT 1; SELECT 2, 3; END").as_str(), &()).unwrap();
    // The first result is returned; the rest are read and dropped.
    let v: i64 = c.query_scalar(format!("CALL {p}()").as_str(), &()).unwrap();
    assert_eq!(v, 1);
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT ?", &(9i64,)).unwrap(), 9);
    c.execute(format!("CALL {p}()").as_str(), &()).unwrap();
    c.execute(format!("DROP PROCEDURE {p}").as_str(), &()).unwrap();
}

#[test]
fn cancel_and_bad_logins() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let token = c.cancel_token();
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        token.cancel().unwrap();
    });
    let t0 = std::time::Instant::now();
    let r = c.query_scalar::<i64, _, _>("SELECT SLEEP(10)", &());
    h.join().unwrap();
    assert!(t0.elapsed() < Duration::from_secs(5));
    // MariaDB answers a killed SLEEP with 1 rather than an error.
    assert!(matches!(r, Ok(1) | Err(Error::Db(_))), "{r:?}");
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 1", &()).unwrap(), 1);

    let mut cfg: Config = u.parse().unwrap();
    cfg.password("wrong");
    let e = Conn::connect_config(&cfg).unwrap_err();
    assert_eq!(e.code(), Some(1045), "{e}");
    assert!(!e.to_string().contains("wrong"));
}

#[test]
fn pool_lends_and_takes_back() {
    let Some(u) = url() else { return };
    let pool = dbio_mysql::pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for i in 0..20i64 {
                    let mut c = pool.get().unwrap();
                    assert_eq!(c.query_scalar::<i64, _, _>("SELECT ? + 1", &(i,)).unwrap(), i + 1);
                }
            });
        }
    });
    {
        let mut c = pool.get().unwrap();
        let tx = c.transaction().unwrap();
        std::mem::forget(tx); // leaves the connection mid-transaction
    }
    assert!(pool.stat().idle <= 2);
    let mut c = pool.get().unwrap();
    assert!(!c.in_transaction());
    c.ping().unwrap();
}

#[cfg(feature = "tls")]
#[test]
fn tls_modes() {
    let Some(u) = url() else { return };
    let Some(ca) = std::env::var("DBIO_TEST_ROOT_CERT").ok() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.ssl_mode(dbio_mysql::SslMode::Required);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let (_, v): (String, String) = c.query_one("SHOW SESSION STATUS LIKE 'Ssl_version'", &()).unwrap();
    assert!(v.starts_with("TLS"), "{v}");
    // Over TLS, rows that span many records still read whole.
    let s: Vec<u8> = c.query_scalar("SELECT REPEAT('t', ?)", &(100_000i64,)).unwrap();
    assert_eq!(s.len(), 100_000);

    cfg.ssl_mode(dbio_mysql::SslMode::VerifyCa).ssl_ca(&ca);
    Conn::connect_config(&cfg).unwrap().ping().unwrap();
    let mut full = cfg.clone();
    full.ssl_mode(dbio_mysql::SslMode::VerifyIdentity).host("localhost", 3306);
    Conn::connect_config(&full).unwrap().ping().unwrap();
    // The certificate names localhost, not 127.0.0.1.
    let mut wrong = cfg.clone();
    wrong.ssl_mode(dbio_mysql::SslMode::VerifyIdentity);
    assert!(Conn::connect_config(&wrong).is_err());
}
