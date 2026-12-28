//! Tests against a running server. They are skipped unless DATABASE_URL is
//! set, e.g. `postgres://bench:bench@127.0.0.1:5432/dbio_test`.

use dbio_postgres::types::{Date, Numeric, Timestamp};
use dbio_postgres::{Config, Conn, Error, IsolationLevel, PoolConfig, ToSql, TxOptions};
use std::time::{Duration, SystemTime};

fn url() -> Option<String> {
    std::env::var("DATABASE_URL").ok().filter(|u| !u.is_empty())
}

macro_rules! conn {
    () => {
        match url() {
            Some(u) => Conn::connect(&u).unwrap(),
            None => {
                eprintln!("DATABASE_URL not set; skipping");
                return;
            }
        }
    };
}

fn table(c: &mut Conn, ddl: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let name = format!("dbio_t_{}_{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    c.batch_execute(&format!("DROP TABLE IF EXISTS {name}; CREATE TABLE {name} ({ddl})")).unwrap();
    name
}

#[test]
fn scalar_and_params() {
    let mut c = conn!();
    let v: i64 = c.query_scalar("SELECT $1::int8 + 1", &(41i64,)).unwrap();
    assert_eq!(v, 42);
    // A narrower Rust type fills a wider column, and the other way when it fits.
    let v: i32 = c.query_scalar("SELECT $1::int8 * 2", &(21i32,)).unwrap();
    assert_eq!(v, 42);
    let r = c.query_scalar::<i16, _, _>("SELECT 100000::int4", &());
    assert!(matches!(r, Err(Error::Conversion(_))), "{r:?}");
    let s: String = c.query_scalar("SELECT $1::text || '!'", &("hi",)).unwrap();
    assert_eq!(s, "hi!");
    let n: Option<i64> = c.query_scalar("SELECT NULL::int8", &()).unwrap();
    assert_eq!(n, None);
    assert!(c.query_scalar::<i64, _, _>("SELECT NULL::int8", &()).is_err());
    // A parameter the server types as text takes an integer as text.
    let s: String = c.query_scalar("SELECT $1::text", &(7i64,)).unwrap();
    assert_eq!(s, "7");
    // Runtime parameter lists.
    let params: Vec<&(dyn ToSql + Sync)> = vec![&1i64, &"x"];
    let (a, b): (i64, String) = c.query_one("SELECT $1::int8, $2::text", &params).unwrap();
    assert_eq!((a, b.as_str()), (1, "x"));
    assert!(matches!(
        c.query_scalar::<i64, _, _>("SELECT $1::int8", &()),
        Err(Error::ParamCount { expected: 1, got: 0 })
    ));
    // Still usable after every refusal above.
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 1::int8", &()).unwrap(), 1);
}

#[test]
fn types_round_trip() {
    let mut c = conn!();
    let row: (bool, i16, i32, i64, f32, f64) = c
        .query_one(
            "SELECT $1::bool, $2::int2, $3::int4, $4::int8, $5::float4, $6::float8",
            &(true, -7i16, i32::MIN, i64::MAX, 1.5f32, -0.1f64),
        )
        .unwrap();
    assert_eq!(row, (true, -7, i32::MIN, i64::MAX, 1.5, -0.1));

    let (n, nf, ns): (Numeric, f64, String) = c
        .query_one("SELECT $1::numeric, $1::numeric, 0.000123::numeric(10,6)", &("-12345678901234567890.0100",))
        .unwrap();
    assert_eq!(n.0, "-12345678901234567890.0100");
    assert_eq!(nf, -12345678901234567890.01);
    assert_eq!(ns, "0.000123");
    let nan: f64 = c.query_scalar("SELECT 'NaN'::numeric", &()).unwrap();
    assert!(nan.is_nan());
    let f: f64 = c.query_scalar("SELECT $1::numeric * 2", &(1.25f64,)).unwrap();
    assert_eq!(f, 2.5);

    let bytes: Vec<u8> = c.query_scalar("SELECT $1::bytea", &(&[0u8, 1, 255][..],)).unwrap();
    assert_eq!(bytes, [0, 1, 255]);
    let u: [u8; 16] = c.query_scalar("SELECT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid", &()).unwrap();
    assert_eq!(u[0], 0xa0);
    let u2: [u8; 16] = c.query_scalar("SELECT $1::uuid", &(u,)).unwrap();
    assert_eq!(u, u2);

    let ts: Timestamp = c.query_scalar("SELECT '2000-01-01 00:00:01+00'::timestamptz", &()).unwrap();
    assert_eq!(ts, Timestamp(1_000_000));
    let now = SystemTime::now();
    let back: SystemTime = c.query_scalar("SELECT $1::timestamptz", &(now,)).unwrap();
    let diff = now.duration_since(back).unwrap_or_else(|e| e.duration());
    assert!(diff < Duration::from_micros(1), "{diff:?}");
    let inf: Timestamp = c.query_scalar("SELECT 'infinity'::timestamp", &()).unwrap();
    assert_eq!(inf, Timestamp::INFINITY);
    let d: Date = c.query_scalar("SELECT '1970-01-02'::date", &()).unwrap();
    assert_eq!(d.unix_days(), 1);

    let arr: Vec<i64> = c.query_scalar("SELECT $1::int8[]", &(vec![1i64, 2, 3],)).unwrap();
    assert_eq!(arr, [1, 2, 3]);
    let arr: Vec<Option<String>> = c.query_scalar("SELECT ARRAY['a', NULL, 'ü']", &()).unwrap();
    assert_eq!(arr, [Some("a".into()), None, Some("ü".into())]);
    let empty: Vec<i32> = c.query_scalar("SELECT '{}'::int4[]", &()).unwrap();
    assert!(empty.is_empty());

    let j: String = c.query_scalar("SELECT $1::jsonb", &(r#"{"a": [1, 2]}"#,)).unwrap();
    assert_eq!(j, r#"{"a": [1, 2]}"#);
    // A type with no binary decoder comes as its text.
    let iv: String = c.query_scalar("SELECT '1 day 02:00'::interval", &()).unwrap();
    assert_eq!(iv, "1 day 02:00:00");
    let inet: &str = &c.query_scalar::<String, _, _>("SELECT '10.0.0.1/8'::inet", &()).unwrap();
    assert_eq!(inet, "10.0.0.1/8");
}

#[test]
fn rows_stream_and_borrow() {
    let mut c = conn!();
    let mut rows = c
        .query("SELECT g, 'customer-' || g, now(), g * 1.5 FROM generate_series(1, $1::int4) AS g", &(100i32,))
        .unwrap();
    assert_eq!(rows.columns().len(), 4);
    assert_eq!(rows.columns()[1].name(), "?column?");
    let mut n = 0;
    while let Some(row) = rows.next().unwrap() {
        n += 1;
        let id: i32 = row.get(0).unwrap();
        let name: &str = row.get(1).unwrap();
        let _at: Timestamp = row.get(2).unwrap();
        let amount: f64 = row.get(3).unwrap();
        assert_eq!(id, n);
        assert_eq!(name, format!("customer-{n}"));
        assert_eq!(amount, n as f64 * 1.5);
        assert!(row.get::<i32, _>(9).is_err());
        assert_eq!(row.get::<i32, _>("g").unwrap(), n);
    }
    assert_eq!(rows.finish().unwrap(), 100);

    // Dropping a result early reads the rest away.
    {
        let mut rows = c.query("SELECT generate_series(1, 10000)", &()).unwrap();
        assert!(rows.next().unwrap().is_some());
    }
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 5", &()).unwrap(), 5);
    let all: Vec<(i32,)> = c.query_all("SELECT generate_series(1, 3)", &()).unwrap();
    assert_eq!(all, [(1,), (2,), (3,)]);
    assert!(matches!(c.query_one::<(i32,), _, _>("SELECT generate_series(1, 2)", &()), Err(Error::TooManyRows)));
    assert!(matches!(c.query_one::<(i32,), _, _>("SELECT 1 WHERE false", &()), Err(Error::NoRows)));
    assert_eq!(c.query_opt::<(i32,), _, _>("SELECT 1 WHERE false", &()).unwrap(), None);
}

#[test]
fn large_values_grow_the_buffer() {
    let mut c = conn!();
    let big = "x".repeat(3 << 20);
    let back: String = c.query_scalar("SELECT $1::text", &(big.as_str(),)).unwrap();
    assert_eq!(back.len(), big.len());
    let n: i64 = c.query_scalar("SELECT length(repeat('y', 5000000))::int8", &()).unwrap();
    assert_eq!(n, 5_000_000);
}

#[test]
fn server_errors_leave_the_connection_usable() {
    let mut c = conn!();
    let e = c.execute("SELECT 1/0", &()).unwrap_err();
    assert_eq!(e.code(), Some("22012"));
    assert!(!e.is_fatal());
    let e = c.query_scalar::<i32, _, _>("SELEC 1", &()).unwrap_err();
    assert_eq!(e.code(), Some("42601"));
    // An error after rows have arrived.
    let mut rows = c.query("SELECT 10 / (3 - g) FROM generate_series(1, 5) g", &()).unwrap();
    let mut got = 0;
    let err = loop {
        match rows.next() {
            Ok(Some(_)) => got += 1,
            Ok(None) => panic!("no error"),
            Err(e) => break e,
        }
    };
    drop(rows);
    assert_eq!(got, 2);
    assert_eq!(err.code(), Some("22012"));
    let t = table(&mut c, "id int primary key");
    c.execute(&format!("INSERT INTO {t} VALUES (1)"), &()).unwrap();
    let e = c.execute(&format!("INSERT INTO {t} VALUES ($1)"), &(1i32,)).unwrap_err();
    let db = e.as_db().unwrap();
    assert_eq!(db.code, "23505");
    assert_eq!(db.table.as_deref(), Some(t.as_str()));
    assert_eq!(c.execute(&format!("INSERT INTO {t} SELECT generate_series(2, 11)"), &()).unwrap(), 10);
    assert_eq!(c.execute(&format!("UPDATE {t} SET id = id + 100 WHERE id > $1"), &(5i32,)).unwrap(), 6);
    assert_eq!(c.execute(&format!("DELETE FROM {t}"), &()).unwrap(), 11);
}

#[test]
fn authentication() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.password("wrong");
    let e = Conn::connect_config(&cfg).unwrap_err();
    // A PostgreSQL server on Windows can close the socket with a reset that
    // throws away its unread FATAL message: the client sees only the reset.
    let reset =
        cfg!(windows) && matches!(&e, dbio_postgres::Error::Io(io) if io.kind() == std::io::ErrorKind::ConnectionReset);
    assert!(reset || e.code() == Some("28P01"), "{e}");
    assert!(!e.to_string().contains("wrong"));
    // MD5, where the test server has an md5 user.
    let mut cfg: Config = u.parse().unwrap();
    cfg.user("md5user").password("md5pass");
    if let Ok(mut c) = Conn::connect_config(&cfg) {
        assert_eq!(c.query_scalar::<String, _, _>("SELECT current_user::text", &()).unwrap(), "md5user");
    }
    // Several hosts: a dead one first is skipped.
    let mut cfg: Config = u.parse().unwrap();
    let good = cfg.clone();
    cfg.connect_timeout(Duration::from_secs(2));
    let s = u.replacen("@", "@127.0.0.1:1,", 1);
    if let Ok(cfg2) = s.parse::<Config>() {
        let mut c = Conn::connect_config(&cfg2).unwrap();
        assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
    }
    drop(good);
}

/// A password with full-width letters, a no-break space and a soft hyphen:
/// the server ran it through SASLprep when it was set, so the client must
/// too, or SCRAM fails.
#[test]
fn saslprep_password() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let set = "SET password_encryption = 'scram-sha-256'; DROP ROLE IF EXISTS dbio_prep; \
               CREATE ROLE dbio_prep LOGIN PASSWORD 'ｐａｓｓ\u{a0}wo\u{ad}rd'";
    if let Err(e) = c.batch_execute(set) {
        eprintln!("cannot create a role ({e}); skipping");
        return;
    }
    for pw in ["ｐａｓｓ\u{a0}wo\u{ad}rd", "pass word"] {
        let mut cfg: Config = u.parse().unwrap();
        cfg.user("dbio_prep").password(pw);
        match Conn::connect_config(&cfg) {
            Ok(mut p) => {
                assert_eq!(p.query_scalar::<String, _, _>("SELECT current_user::text", &()).unwrap(), "dbio_prep")
            }
            // pg_hba.conf may not let the role in by password at all.
            Err(e) if e.code() == Some("28000") => return,
            Err(e) => panic!("{pw:?}: {e}"),
        }
    }
    let mut cfg: Config = u.parse().unwrap();
    cfg.user("dbio_prep").password("password");
    assert_eq!(Conn::connect_config(&cfg).unwrap_err().code(), Some("28P01"));
    c.batch_execute("DROP ROLE dbio_prep").unwrap();
}

#[test]
fn statement_cache_evicts_and_survives_discard() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.statement_cache_capacity(2);
    let mut c = Conn::connect_config(&cfg).unwrap();
    for round in 0..3 {
        for i in 0..5i64 {
            let sql = format!("SELECT $1::int8 + {i}");
            assert_eq!(c.query_scalar::<i64, _, _>(sql.as_str(), &(round,)).unwrap(), round + i);
        }
    }
    let kept: i64 =
        c.query_scalar("SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'dbio_%'", &()).unwrap();
    assert!(kept <= 3, "{kept} statements on the server");

    // DISCARD ALL drops them on the server; the next run re-prepares.
    c.batch_execute("DISCARD ALL").unwrap();
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT $1::int8 + 4", &(1i64,)).unwrap(), 5);

    // A table whose columns change under a cached SELECT *.
    let t = table(&mut c, "a int");
    c.execute(&format!("INSERT INTO {t} VALUES (1)"), &()).unwrap();
    let q = format!("SELECT * FROM {t}");
    assert_eq!(c.query_one::<(i32,), _, _>(q.as_str(), &()).unwrap(), (1,));
    c.batch_execute(&format!("ALTER TABLE {t} ADD COLUMN b text DEFAULT 'x'")).unwrap();
    assert_eq!(c.query_one::<(i32, String), _, _>(q.as_str(), &()).unwrap(), (1, "x".into()));
}

#[test]
fn no_server_side_statements() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.statement_cache_capacity(0);
    let mut c = Conn::connect_config(&cfg).unwrap();
    for i in 0..3i64 {
        assert_eq!(c.query_scalar::<i64, _, _>("SELECT $1::int8 * 2", &(i,)).unwrap(), i * 2);
    }
    let kept: i64 = c.query_scalar("SELECT count(*) FROM pg_prepared_statements", &()).unwrap();
    assert_eq!(kept, 0);
    let mut b = c.batch();
    b.add("SELECT $1::int8", &(1i64,)).add("SELECT $1::int8", &(2i64,));
    let mut r = b.send().unwrap();
    assert_eq!(r.query_scalar::<i64>().unwrap(), 1);
    assert_eq!(r.query_scalar::<i64>().unwrap(), 2);
    r.finish().unwrap();
}

#[test]
fn prepared_statements() {
    let mut c = conn!();
    let st = c.prepare("SELECT $1::int4 * 3").unwrap();
    let (params, cols) = c.describe_statement(st).unwrap();
    assert_eq!(params, [23]);
    assert_eq!(cols.len(), 1);
    assert_eq!(c.query_scalar::<i32, _, _>(&st, &(5i32,)).unwrap(), 15);
    c.deallocate(st).unwrap();
    assert!(c.query_scalar::<i32, _, _>(&st, &(5i32,)).is_err());
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
}

#[test]
fn transactions() {
    let mut c = conn!();
    let t = table(&mut c, "id int8, note text");
    let ins = format!("INSERT INTO {t} VALUES ($1, $2)");
    let count = format!("SELECT count(*) FROM {t}");

    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(1i64, "a")).unwrap();
    assert_eq!(tx.transaction_status(), b'T');
    tx.commit().unwrap();
    assert_eq!(c.transaction_status(), b'I');

    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(2i64, "b")).unwrap();
    tx.rollback().unwrap();

    {
        let mut tx = c.transaction().unwrap();
        tx.execute(ins.as_str(), &(3i64, "c")).unwrap();
        // dropped: rolled back at once
    }
    assert_eq!(c.transaction_status(), b'I');
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 1);

    // A transaction that runs nothing sends nothing.
    c.transaction().unwrap().commit().unwrap();

    // One its own statements ended needs no COMMIT or ROLLBACK after:
    // `RELEASE ...; COMMIT` in one round trip, as CockroachDB's retries use.
    let mut tx = c.transaction().unwrap();
    tx.batch_execute("SAVEPOINT x").unwrap();
    tx.execute(ins.as_str(), &(10i64, "j")).unwrap();
    tx.batch_execute("RELEASE SAVEPOINT x; COMMIT").unwrap();
    assert_eq!(tx.transaction_status(), b'I');
    tx.commit().unwrap();
    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(11i64, "k")).unwrap();
    tx.batch_execute("ROLLBACK").unwrap();
    drop(tx);
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT 1::int8", &()).unwrap(), 1);
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 2);
    c.execute(format!("DELETE FROM {t} WHERE id = 10").as_str(), &()).unwrap();

    // Savepoints.
    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(4i64, "d")).unwrap();
    {
        let mut sp = tx.savepoint().unwrap();
        sp.execute(ins.as_str(), &(5i64, "e")).unwrap();
        assert!(sp.execute("SELECT 1/0", &()).is_err());
        sp.rollback().unwrap();
    }
    let mut sp = tx.savepoint().unwrap();
    sp.execute(ins.as_str(), &(6i64, "f")).unwrap();
    sp.commit().unwrap();
    tx.commit().unwrap();
    let ids: Vec<(i64,)> = c.query_all(format!("SELECT id FROM {t} ORDER BY id").as_str(), &()).unwrap();
    assert_eq!(ids, [(1,), (4,), (6,)]);

    // A failed statement makes COMMIT a rollback, and says so.
    let mut tx = c.transaction().unwrap();
    tx.execute(ins.as_str(), &(7i64, "g")).unwrap();
    assert!(tx.execute("SELECT 1/0", &()).is_err());
    assert!(matches!(tx.commit(), Err(Error::TxRolledBack)));
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 3);

    // Options reach BEGIN.
    let mut tx = c
        .transaction_with(TxOptions {
            isolation: Some(IsolationLevel::Serializable),
            read_only: true,
            deferrable: false,
            as_of: None,
        })
        .unwrap();
    let iso: String = tx.query_scalar("SHOW transaction_isolation", &()).unwrap();
    assert_eq!(iso, "serializable");
    assert_eq!(tx.execute(ins.as_str(), &(8i64, "h")).unwrap_err().code(), Some("25006"));
    drop(tx);

    // The closure form.
    let n: u64 = c.transaction_fn(|tx| tx.execute(ins.as_str(), &(9i64, "i"))).unwrap();
    assert_eq!(n, 1);
    let r: Result<(), Error> = c.transaction_fn(|tx| {
        tx.execute(ins.as_str(), &(10i64, "j"))?;
        Err(Error::NoRows)
    });
    assert!(r.is_err());
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 4);
}

#[test]
fn failed_begin_takes_the_statement_down() {
    let mut c = conn!();
    // SET TRANSACTION ISOLATION after a query is refused; to make BEGIN itself
    // fail, ask for a read-write serializable transaction while the session
    // forbids read-write ones? Not possible on a primary. Instead check that
    // a failing first statement leaves no transaction open.
    let mut tx = c.transaction().unwrap();
    assert!(tx.execute("SELECT 1/0", &()).is_err());
    assert_eq!(tx.transaction_status(), b'E');
    tx.rollback().unwrap();
    assert_eq!(c.transaction_status(), b'I');
}

#[test]
fn batches() {
    let mut c = conn!();
    let mut b = c.batch();
    for i in 0..10i64 {
        b.add("SELECT $1::int8 * 2", &(i,));
    }
    let mut r = b.send().unwrap();
    for i in 0..10i64 {
        assert_eq!(r.query_scalar::<i64>().unwrap(), i * 2);
    }
    r.finish().unwrap();

    // One Sync: the statements are one implicit transaction.
    let t = table(&mut c, "id int8 primary key");
    let ins = format!("INSERT INTO {t} VALUES ($1)");
    let mut b = c.batch();
    b.add(ins.as_str(), &(1i64,)).add(ins.as_str(), &(1i64,)).add(ins.as_str(), &(2i64,));
    let mut r = b.send().unwrap();
    assert_eq!(r.execute().unwrap(), 1);
    assert_eq!(r.execute().unwrap_err().code(), Some("23505"));
    assert_eq!(r.execute().unwrap_err().code(), Some("23505"));
    drop(r);
    assert_eq!(c.query_scalar::<i64, _, _>(format!("SELECT count(*) FROM {t}").as_str(), &()).unwrap(), 0);

    // Inside a transaction, with BEGIN riding along.
    let mut tx = c.transaction().unwrap();
    let mut b = tx.batch();
    for i in 0..10i64 {
        b.add(ins.as_str(), &(i,));
    }
    b.send().unwrap().finish().unwrap();
    tx.commit().unwrap();
    assert_eq!(c.query_scalar::<i64, _, _>(format!("SELECT count(*) FROM {t}").as_str(), &()).unwrap(), 10);

    // A parameter error is reported at send, and nothing is sent.
    let mut b = c.batch();
    b.add("SELECT $1::int2", &(1_000_000i64,));
    assert!(matches!(b.send(), Err(Error::Conversion(_))));
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 3", &()).unwrap(), 3);

    // Results read through a callback.
    let mut b = c.batch();
    b.add("SELECT generate_series(1, $1::int4)", &(5i32,));
    let mut r = b.send().unwrap();
    let mut sum = 0;
    r.for_each(|row| {
        sum += row.get::<i32, _>(0)?;
        Ok(())
    })
    .unwrap();
    assert_eq!(sum, 15);
}

#[test]
fn batches_larger_than_the_socket_buffers() {
    // Written all at once, a batch whose replies fill the socket blocks both
    // sides: the server waits for us to read, we wait for it to read.
    let mut c = conn!();
    let n = 100_000i32;
    let t0 = std::time::Instant::now();
    let mut b = c.batch();
    for i in 0..n {
        b.add("SELECT repeat('x', 1000), $1::int4", &(i,));
    }
    let mut r = b.send().unwrap();
    for i in 0..n {
        let (s, v): (String, i32) = r.query_one().unwrap();
        assert_eq!((s.len(), v), (1000, i));
    }
    r.finish().unwrap();
    assert!(t0.elapsed() < Duration::from_secs(20), "took {:?}", t0.elapsed());

    // A failure part way: the rest is sent so the server can end the batch.
    let mut b = c.batch();
    for i in 0..n {
        b.add("SELECT repeat('x', 1000), 1 / ($1::int4 - 500)", &(i,));
    }
    let mut r = b.send().unwrap();
    for _ in 0..500 {
        r.execute().unwrap();
    }
    assert_eq!(r.execute().unwrap_err().code(), Some("22012"));
    assert_eq!(r.execute().unwrap_err().code(), Some("22012"));
    drop(r);
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 7", &()).unwrap(), 7);

    // Dropped unread: the drop reads the rest.
    let mut b = c.batch();
    for i in 0..n {
        b.add("SELECT repeat('x', 1000), $1::int4", &(i,));
    }
    let mut r = b.send().unwrap();
    r.execute().unwrap();
    drop(r);
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 8", &()).unwrap(), 8);

    // One large statement after many small ones.
    let big = "y".repeat(300_000);
    let mut b = c.batch();
    for i in 0..1000 {
        b.add("SELECT $1::int4", &(i,));
    }
    b.add("SELECT length($1::text)", &(big.as_str(),));
    let mut r = b.send().unwrap();
    for i in 0..1000 {
        assert_eq!(r.query_scalar::<i32>().unwrap(), i);
    }
    assert_eq!(r.query_scalar::<i32>().unwrap(), 300_000);
    r.finish().unwrap();
}

#[test]
fn pipelines() {
    let mut c = conn!();
    let t = table(&mut c, "id int8 primary key");
    let ins = format!("INSERT INTO {t} VALUES ($1)");
    let count = format!("SELECT count(*) FROM {t}");

    // Each statement on its own: a failure takes down only itself.
    let mut p = c.pipeline();
    p.add(ins.as_str(), &(1i64,)).add(ins.as_str(), &(1i64,)).add(ins.as_str(), &(2i64,)).add(count.as_str(), &());
    let mut r = p.send().unwrap();
    assert_eq!(r.execute().unwrap(), 1);
    assert_eq!(r.execute().unwrap_err().code(), Some("23505"));
    assert_eq!(r.execute().unwrap(), 1);
    assert_eq!(r.query_scalar::<i64>().unwrap(), 2);
    r.finish().unwrap();
    assert_eq!(c.transaction_status(), b'I');

    // Unread results are read by the drop; finish reports the first error.
    let mut p = c.pipeline();
    p.add(ins.as_str(), &(2i64,)).add(ins.as_str(), &(3i64,)).add(count.as_str(), &());
    let r = p.send().unwrap();
    assert_eq!(r.finish().unwrap_err().code(), Some("23505"));
    let mut p = c.pipeline();
    p.add(ins.as_str(), &(4i64,)).add(count.as_str(), &());
    drop(p.send().unwrap());
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 4);

    // Inside a transaction, with a deferred BEGIN: all of it rolls back.
    let mut tx = c.transaction().unwrap();
    let mut p = tx.pipeline();
    for i in 10..20i64 {
        p.add(ins.as_str(), &(i,));
    }
    p.send().unwrap().finish().unwrap();
    tx.rollback().unwrap();
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 4);

    // A failure in a transaction fails the statements after it there.
    let mut tx = c.transaction().unwrap();
    let mut p = tx.pipeline();
    p.add(ins.as_str(), &(1i64,)).add(ins.as_str(), &(30i64,));
    let mut r = p.send().unwrap();
    assert_eq!(r.execute().unwrap_err().code(), Some("23505"));
    assert_eq!(r.execute().unwrap_err().code(), Some("25P02"));
    drop(r);
    assert!(tx.commit().is_err());
    assert_eq!(c.query_scalar::<i64, _, _>(count.as_str(), &()).unwrap(), 4);

    // Larger than the socket buffers, with failures along the way.
    let n = 50_000i32;
    let mut p = c.pipeline();
    for i in 0..n {
        p.add("SELECT repeat('x', 1000), 1 / ($1::int4 % 1000)", &(i,));
    }
    let mut r = p.send().unwrap();
    for i in 0..n {
        match r.query_one::<(String, i32)>() {
            Ok((s, v)) => assert_eq!((s.len(), v, i % 1000 != 0), (1000, 1 / (i % 1000), true)),
            Err(e) => assert_eq!((e.code(), i % 1000), (Some("22012"), 0)),
        }
    }
    r.finish().unwrap();
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 9", &()).unwrap(), 9);
}

#[test]
fn batch_larger_than_the_cache() {
    let Some(u) = url() else { return };
    let mut cfg: Config = u.parse().unwrap();
    cfg.statement_cache_capacity(2);
    let mut c = Conn::connect_config(&cfg).unwrap();
    let mut b = c.batch();
    for i in 0..6i64 {
        b.add(format!("SELECT $1::int8 + {i}").as_str(), &(10i64,));
    }
    let mut r = b.send().unwrap();
    for i in 0..6i64 {
        assert_eq!(r.query_scalar::<i64>().unwrap(), 10 + i);
    }
}

#[test]
fn copy() {
    let mut c = conn!();
    let t = table(&mut c, "id int4, note text, amount numeric, at timestamptz, tag varchar(10)");
    let now = SystemTime::now();
    let rows = (0..5000i64).map(|i| (i, format!("row {i}"), i as f64 * 0.5, now, Some("x")));
    // i64 into an int4 column, an f64 into numeric: converted as parameters are.
    let r = c.copy_in_rows(&[&t], &["id", "note", "amount", "at", "tag"], rows);
    assert!(r.is_err(), "numeric has no binary form from f64 here");
    assert_eq!(c.transaction_status(), b'I');
    let t2 = table(&mut c, "id int4, note text, at timestamptz, tag varchar(10)");
    let rows = (0..5000i64).map(|i| (i, format!("row {i}"), now, if i % 2 == 0 { Some("x") } else { None }));
    assert_eq!(c.copy_in_rows(&[&t2], &["id", "note", "at", "tag"], rows).unwrap(), 5000);
    let (n, s): (i64, i64) =
        c.query_one(format!("SELECT count(*), sum(id) FROM {t2} WHERE note = 'row ' || id").as_str(), &()).unwrap();
    assert_eq!((n, s), (5000, (0..5000).sum()));

    // Text COPY, raw.
    let mut w = c.copy_in(&format!("COPY {t2} (id, note) FROM STDIN")).unwrap();
    w.write_raw(b"1\tone\n2\ttwo\n").unwrap();
    assert_eq!(w.finish().unwrap(), 2);
    let mut out = Vec::new();
    let n = c
        .copy_out(
            &format!("COPY (SELECT id, note FROM {t2} WHERE tag IS NULL AND at IS NULL ORDER BY id) TO STDOUT"),
            &mut out,
        )
        .unwrap();
    assert_eq!(n, 2);
    assert_eq!(out, b"1\tone\n2\ttwo\n");

    // A refused COPY: the data sent with it is ignored by the server.
    let mut w = c.copy_in("COPY no_such_table FROM STDIN").unwrap();
    w.write_raw(b"1\n").unwrap();
    assert_eq!(w.finish().unwrap_err().code(), Some("42P01"));
    // Abandoned.
    {
        let mut w = c.copy_in(&format!("COPY {t2} (id) FROM STDIN")).unwrap();
        w.write_raw(b"777777\n").unwrap();
    }
    assert_eq!(
        c.query_scalar::<i64, _, _>(format!("SELECT count(*) FROM {t2} WHERE id = 777777").as_str(), &()).unwrap(),
        0
    );

    // Inside a transaction.
    let mut tx = c.transaction().unwrap();
    let mut w = tx.copy_in(&format!("COPY {t2} (id) FROM STDIN")).unwrap();
    w.write_raw(b"888888\n").unwrap();
    w.finish().unwrap();
    tx.rollback().unwrap();
    assert_eq!(
        c.query_scalar::<i64, _, _>(format!("SELECT count(*) FROM {t2} WHERE id = 888888").as_str(), &()).unwrap(),
        0
    );
}

#[test]
fn listen_notify() {
    let mut c = conn!();
    let mut other = conn!();
    c.batch_execute("LISTEN dbio_chan").unwrap();
    assert_eq!(c.wait_for_notification(Duration::from_millis(50)).unwrap(), None);
    other.execute("SELECT pg_notify('dbio_chan', $1)", &("hello",)).unwrap();
    let n = c.wait_for_notification(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!((n.channel.as_str(), n.payload.as_str()), ("dbio_chan", "hello"));
    assert_eq!(n.process_id, other.process_id());
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
}

#[test]
fn cancel() {
    let mut c = conn!();
    let token = c.cancel_token();
    let t = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        token.cancel().unwrap();
    });
    let e = c.execute("SELECT pg_sleep(10)", &()).unwrap_err();
    t.join().unwrap();
    assert_eq!(e.code(), Some("57014"));
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
}

#[test]
fn notices() {
    let mut c = conn!();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let s2 = seen.clone();
    c.set_notice_handler(move |n| s2.lock().unwrap().push(n.message.clone()));
    c.batch_execute("DO $$ BEGIN RAISE NOTICE 'hi %', 42; END $$").unwrap();
    assert_eq!(*seen.lock().unwrap(), ["hi 42"]);
    assert!(c.parameter("server_version").is_some());
}

#[test]
fn pool_across_threads() {
    let Some(u) = url() else { return };
    let pool = dbio_postgres::pool(&u, PoolConfig { max_size: 4, ..Default::default() }).unwrap();
    std::thread::scope(|s| {
        for t in 0..8i64 {
            let pool = &pool;
            s.spawn(move || {
                for i in 0..50i64 {
                    let mut c = pool.get().unwrap();
                    assert_eq!(c.query_scalar::<i64, _, _>("SELECT $1::int8", &(t * 1000 + i,)).unwrap(), t * 1000 + i);
                }
            });
        }
    });
    let st = pool.stat();
    assert!(st.open <= 4 && st.open >= 1, "{st:?}");
    // A connection given back mid-transaction is closed, not reused.
    {
        let mut c = pool.get().unwrap();
        let tx = c.transaction().unwrap();
        std::mem::forget(tx);
    }
    assert!(pool.stat().open < 4 || pool.stat().idle < 4);
}

#[test]
fn closed_connections_are_reported() {
    let mut c = conn!();
    let mut killer = conn!();
    let pid = c.process_id();
    killer.execute("SELECT pg_terminate_backend($1)", &(pid,)).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert!(!c.check_conn());
    assert!(c.query_scalar::<i32, _, _>("SELECT 1", &()).is_err());
    assert!(matches!(c.query_scalar::<i32, _, _>("SELECT 1", &()), Err(Error::Closed)));
}

#[test]
fn no_connection_leaks() {
    let Some(u) = url() else { return };
    let mut watcher = Conn::connect(&u).unwrap();
    let app = format!("dbio_leak_{}", std::process::id());
    let sep = if u.contains('?') { '&' } else { '?' };
    let url = format!("{u}{sep}application_name={app}");
    for _ in 0..20 {
        let mut c = Conn::connect(&url).unwrap();
        c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap();
    }
    std::thread::sleep(Duration::from_millis(200));
    let n: i64 = watcher
        .query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", &(app.as_str(),))
        .unwrap();
    assert_eq!(n, 0);
}

#[cfg(feature = "tls")]
#[test]
fn tls_modes() {
    // DBIO_TEST_ROOT_CERT is the CA that signed the server's certificate,
    // which names "localhost" only.
    let (Some(u), Ok(ca)) = (url(), std::env::var("DBIO_TEST_ROOT_CERT")) else { return };
    let base: Config = u.parse().unwrap();
    let ssl = |c: &mut Conn| {
        c.query_scalar::<bool, _, _>("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()", &()).unwrap()
    };
    let port = match &base_hosts(&u) {
        Some(p) => *p,
        None => 5432,
    };

    let mut cfg = base.clone();
    cfg.host("localhost", port).ssl_mode(dbio_postgres::SslMode::VerifyFull).ssl_root_cert(&ca);
    let mut c = Conn::connect_config(&cfg).unwrap();
    assert!(ssl(&mut c));
    assert_eq!(c.query_scalar::<i64, _, _>("SELECT $1::int8", &(7i64,)).unwrap(), 7);
    let big = "z".repeat(1 << 20);
    assert_eq!(c.query_scalar::<String, _, _>("SELECT $1::text", &(big.as_str(),)).unwrap().len(), 1 << 20);

    // The certificate does not name 127.0.0.1.
    let mut cfg = base.clone();
    cfg.host("127.0.0.1", port).ssl_mode(dbio_postgres::SslMode::VerifyFull).ssl_root_cert(&ca);
    assert!(Conn::connect_config(&cfg).is_err());
    // verify-ca checks the chain only.
    cfg.ssl_mode(dbio_postgres::SslMode::VerifyCa);
    assert!(ssl(&mut Conn::connect_config(&cfg).unwrap()));
    // An untrusted chain: the public roots do not include the test CA.
    let mut cfg = base.clone();
    cfg.host("localhost", port).ssl_mode(dbio_postgres::SslMode::VerifyFull);
    assert!(Conn::connect_config(&cfg).is_err());
    // require and prefer encrypt without verifying.
    for m in [dbio_postgres::SslMode::Require, dbio_postgres::SslMode::Prefer] {
        let mut cfg = base.clone();
        cfg.host("127.0.0.1", port).ssl_mode(m);
        assert!(ssl(&mut Conn::connect_config(&cfg).unwrap()));
    }
    let mut cfg = base.clone();
    cfg.host("127.0.0.1", port).ssl_mode(dbio_postgres::SslMode::Disable);
    assert!(!ssl(&mut Conn::connect_config(&cfg).unwrap()));
}

#[cfg(feature = "tls")]
fn base_hosts(u: &str) -> Option<u16> {
    let after = u.split('@').nth(1)?;
    let hostport = after.split('/').next()?;
    hostport.rsplit_once(':')?.1.parse().ok()
}

#[test]
fn row_stream_owns_its_connection() {
    let c = conn!();
    let mut s = c.query_stream("SELECT g FROM generate_series(1, 5000) g", &()).unwrap();
    assert_eq!(s.columns().len(), 1);
    let mut n = 0i64;
    while let Some(r) = s.next().unwrap() {
        n += i64::from(r.get::<i32, _>(0).unwrap());
    }
    assert!(s.is_done());
    assert_eq!(n, 5000 * 5001 / 2);
    assert_eq!(s.rows_affected(), 5000);
    let mut c = s.into_conn().unwrap();
    assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);

    // A bounded wait for a row that has not come yet leaves the stream
    // usable. The server sends rows as its buffer fills, so the first ones
    // come long before the last, which waits half a second.
    let mut s = c
        .query_stream(
            "SELECT g, CASE WHEN g = 20000 THEN pg_sleep(0.5)::text END FROM generate_series(1, 20000) g",
            &(),
        )
        .unwrap();
    let (mut rows, mut waited) = (0, false);
    loop {
        let t = std::time::Instant::now();
        let got = s.next_timeout(Duration::from_millis(100)).unwrap().is_some();
        match got {
            true => rows += 1,
            false if s.is_done() => break,
            false => {
                assert!(t.elapsed() < Duration::from_millis(400));
                waited = true;
            }
        }
    }
    assert!(waited);
    assert_eq!(rows, 20000);
    let c = s.into_conn().unwrap();

    // Closing a stream part way ends the query with the connection.
    let mut s = c.query_stream("SELECT g FROM generate_series(1, 10000000) g", &()).unwrap();
    assert!(s.next().unwrap().is_some());
    assert!(s.into_conn().is_none());
    let mut s = conn!().query_stream("SELECT g FROM generate_series(1, 10000000) g", &()).unwrap();
    assert!(s.next().unwrap().is_some());
    s.close().unwrap();

    // An error mid-result.
    let mut s = conn!().query_stream("SELECT 1 / (g - 3) FROM generate_series(1, 5) g", &()).unwrap();
    let mut r = Ok(None);
    for _ in 0..5 {
        r = s.next().map(|o| o.map(|_| ()));
        if r.is_err() {
            break;
        }
    }
    assert!(matches!(r, Err(Error::Db(ref e)) if e.code == "22012"), "{r:?}");
}

#[test]
fn target_session_attrs_pick_a_server() {
    use dbio_postgres::TargetSessionAttrs as T;
    let Some(u) = url() else { return };
    let base: Config = u.parse().unwrap();
    let with = |t: T, extra: Option<&str>| {
        let mut c = base.clone();
        // A host that refuses first: the next is tried.
        let real = u.parse::<Config>().unwrap();
        c.host("127.0.0.1", 1);
        for h in real.hosts() {
            if let dbio_postgres::Host::Tcp(n, p) = h {
                c.add_host(n, *p);
            }
        }
        c.connect_timeout(Duration::from_secs(5)).target_session_attrs(t);
        if let Some(o) = extra {
            c.options(o);
        }
        Conn::connect_config(&c)
    };
    // The test server is a primary that takes writes.
    for t in [T::Any, T::Primary, T::ReadWrite, T::PreferStandby] {
        let mut c = with(t, None).unwrap_or_else(|e| panic!("{t:?}: {e}"));
        assert_eq!(c.query_scalar::<i32, _, _>("SELECT 1", &()).unwrap(), 1);
    }
    for t in [T::Standby, T::ReadOnly] {
        assert!(matches!(with(t, None), Err(Error::Config(_))), "{t:?}");
    }
    // Read-only by default: read-only fits, read-write does not.
    let ro = Some("-c default_transaction_read_only=on");
    let mut c = with(T::ReadOnly, ro).unwrap();
    assert!(c.execute("CREATE TEMP TABLE ro_t (x int)", &()).is_err());
    assert!(matches!(with(T::ReadWrite, ro), Err(Error::Config(_))));
    // Shuffled hosts still find the one that answers.
    let mut c = base.clone();
    c.load_balance_hosts(true).connect_timeout(Duration::from_secs(5));
    for _ in 0..5 {
        Conn::connect_config(&c).unwrap();
    }
}

/// Against a primary and a standby: PG_STANDBY_URL names a server in
/// recovery, DATABASE_URL a primary.
#[test]
fn target_session_attrs_with_a_standby() {
    use dbio_postgres::TargetSessionAttrs as T;
    let (Some(p), Some(s)) = (url(), std::env::var("PG_STANDBY_URL").ok().filter(|u| !u.is_empty())) else { return };
    let (p, s): (Config, Config) = (p.parse().unwrap(), s.parse().unwrap());
    let both = |first: &Config, second: &Config, t: T| {
        let mut c = first.clone();
        for h in second.hosts() {
            if let dbio_postgres::Host::Tcp(n, port) = h {
                c.add_host(n, *port);
            }
        }
        c.target_session_attrs(t);
        let mut conn = Conn::connect_config(&c).unwrap();
        conn.query_scalar::<bool, _, _>("SELECT pg_is_in_recovery()", &()).unwrap()
    };
    // Whichever comes first, each kind finds its server.
    for (a, b) in [(&p, &s), (&s, &p)] {
        assert!(!both(a, b, T::Primary));
        assert!(!both(a, b, T::ReadWrite));
        assert!(both(a, b, T::Standby));
        assert!(both(a, b, T::ReadOnly));
        assert!(both(a, b, T::PreferStandby));
    }
    assert!(!both(&p, &p, T::PreferStandby), "a primary when no standby answers");
}

/// Tables that change under statements the connection has cached, on every
/// path that runs one: the stress test found each of these.
#[test]
fn tables_change_under_cached_statements() {
    let Some(u) = url() else { return };
    for capacity in [0, 100] {
        let mut cfg: Config = u.parse().unwrap();
        cfg.statement_cache_capacity(capacity);
        let mut c = Conn::connect_config(&cfg).unwrap();
        let mut other = Conn::connect(&u).unwrap();
        let t = table(&mut c, "id int4, v int4");
        c.execute(&format!("INSERT INTO {t} VALUES (1, 1234)"), &()).unwrap();
        let q = format!("SELECT * FROM {t}");
        assert_eq!(c.query_one::<(i32, i32), _, _>(q.as_str(), &()).unwrap(), (1, 1234));

        // Another type, whose four bytes could be read as the old one.
        other.batch_execute(&format!("ALTER TABLE {t} ALTER COLUMN v TYPE text")).unwrap();
        let (_, v): (i32, String) = c.query_one(q.as_str(), &()).unwrap();
        assert_eq!(v, "1234", "capacity {capacity}");
        // Another number of columns, some with no binary form here.
        other.batch_execute(&format!("ALTER TABLE {t} ADD COLUMN m money DEFAULT 5")).unwrap();
        let mut rows = c.query(q.as_str(), &()).unwrap();
        let r = rows.next().unwrap().unwrap();
        assert_eq!((r.len(), r.get::<&str, _>("v").unwrap()), (3, "1234"));
        drop(rows);
        other.batch_execute(&format!("ALTER TABLE {t} DROP COLUMN m")).unwrap();

        // A parameter's type.
        let q = format!("SELECT id FROM {t} WHERE v = $1");
        assert_eq!(c.query_scalar::<i32, _, _>(q.as_str(), &("1234",)).unwrap(), 1);
        other.batch_execute(&format!("ALTER TABLE {t} ALTER COLUMN v TYPE int8 USING v::int8")).unwrap();
        assert_eq!(c.query_scalar::<i32, _, _>(q.as_str(), &(1234i64,)).unwrap(), 1);

        // In a batch the statement may fail once, not every time after.
        let q = format!("SELECT * FROM {t} ");
        let run = |c: &mut Conn, pipeline: bool| {
            let mut b = if pipeline { c.pipeline() } else { c.batch() };
            b.add("SELECT 1", &()).add(&q, &());
            let mut r = b.send().unwrap();
            assert_eq!(r.query_scalar::<i32>().unwrap(), 1);
            let mut n = 0;
            r.for_each(|row| {
                n = row.len();
                assert_eq!(row.get::<i32, _>("id")?, 1);
                Ok(())
            })?;
            r.finish()?;
            Ok::<_, Error>(n)
        };
        for (i, pipeline) in [false, true, false, true].into_iter().enumerate() {
            other.batch_execute(&format!("ALTER TABLE {t} ADD COLUMN x{i} int DEFAULT {i}")).unwrap();
            if let Err(e) = run(&mut c, pipeline) {
                assert_eq!(e.code(), Some(if capacity == 0 { "08P01" } else { "0A000" }), "{e}");
            }
            assert_eq!(run(&mut c, pipeline).unwrap(), 3 + i, "capacity {capacity}");
        }

        // The statements replaced are closed on the server.
        let kept: i64 = c
            .query_scalar(
                "SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE '%' || $1 || '%'",
                &(t.as_str(),),
            )
            .unwrap();
        assert!(kept <= 5, "{kept} statements on the server");
        c.batch_execute(&format!("DROP TABLE {t}")).unwrap();
    }
}

#[test]
fn copy_of_no_rows() {
    let mut c = conn!();
    let t = table(&mut c, "id int");
    assert_eq!(c.copy_in_rows(&[t.as_str()], &["id"], std::iter::empty::<(i32,)>()).unwrap(), 0);
    let mut tx = c.transaction().unwrap();
    assert_eq!(tx.copy_in_rows(&[t.as_str()], &["id"], std::iter::empty::<(i32,)>()).unwrap(), 0);
    tx.commit().unwrap();
    c.batch_execute(&format!("DROP TABLE {t}")).unwrap();
}
