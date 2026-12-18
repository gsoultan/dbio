//! Against a CockroachDB node, when COCKROACH_URL is set, e.g.
//! `postgres://root@127.0.0.1:26257/dbio_test?sslmode=disable`.

use dbio_cockroach::{AsOf, Conn, Error, Retrier, SqlState, TxError, TxOptions, execute_tx, read_as_of};
use std::time::{Duration, SystemTime};

fn url() -> Option<String> {
    std::env::var("COCKROACH_URL").ok().filter(|u| !u.is_empty())
}

/// A connection that may call crdb_internal.force_retry, which newer
/// versions keep behind a session variable (older ones do not know it).
fn conn() -> Option<Conn> {
    url().map(|u| {
        let mut c = Conn::connect(&u).unwrap();
        let _ = c.batch_execute("SET allow_unsafe_internals = true");
        c
    })
}

fn table(c: &mut Conn, name: &str) -> String {
    let t = format!("{name}_{}", std::process::id());
    c.batch_execute(&format!("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (k INT8 PRIMARY KEY, v INT8)")).unwrap();
    t
}

#[test]
fn speaks_to_cockroachdb() {
    let Some(mut c) = conn() else { return };
    let v: String = c.query_scalar("SELECT version()", &()).unwrap();
    assert!(v.contains("CockroachDB"), "{v}");
    let n: i64 = c.query_scalar("SELECT $1::INT8 + 1", &(41i64,)).unwrap();
    assert_eq!(n, 42);
}

#[test]
fn retryable_errors_run_the_function_again() {
    let Some(mut c) = conn() else { return };
    let t = table(&mut c, "retry");
    let ins = format!("INSERT INTO {t} VALUES ($1, $2)");
    let mut runs = 0;
    // force_retry fails with 40001 until the transaction is that old: the
    // function runs several times, and its insert commits once.
    let v = execute_tx(&mut c, TxOptions::default(), |tx| {
        runs += 1;
        tx.execute(ins.as_str(), &(1i64, runs as i64))?;
        tx.query_scalar::<i64, _, _>("SELECT crdb_internal.force_retry('30ms')", &())?;
        Ok::<_, Error>(7)
    })
    .unwrap();
    assert_eq!(v, 7);
    assert!(runs > 1, "{runs}");
    let rows: Vec<(i64, i64)> = c.query_all(&format!("SELECT k, v FROM {t}"), &()).unwrap();
    assert_eq!(rows, [(1, runs as i64)]);
    assert_eq!(c.transaction_status(), b'I');
}

#[test]
fn retries_are_bounded() {
    let Some(mut c) = conn() else { return };
    let t = table(&mut c, "bounded");
    let ins = format!("INSERT INTO {t} VALUES (1, 1)");
    let mut runs = 0;
    let e = Retrier::new(3)
        .execute_tx(&mut c, TxOptions::default(), |tx| {
            runs += 1;
            tx.execute(ins.as_str(), &())?;
            tx.query_scalar::<i64, _, _>("SELECT crdb_internal.force_retry('1h')", &())?;
            Ok::<_, Error>(())
        })
        .unwrap_err();
    assert!(matches!(e, TxError::RetryLimit { retries: 3, .. }), "{e}");
    assert_eq!(e.inner().code(), Some("40001"));
    assert_eq!(runs, 4);
    // Rolled back, and the connection is ready.
    let n: i64 = c.query_scalar(&format!("SELECT count(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 0);
}

#[test]
fn other_errors_roll_back_at_once() {
    let Some(mut c) = conn() else { return };
    let t = table(&mut c, "fails");
    let ins = format!("INSERT INTO {t} VALUES (1, 1)");
    let mut runs = 0;
    let e = execute_tx(&mut c, TxOptions::default(), |tx| {
        runs += 1;
        tx.execute(ins.as_str(), &())?;
        tx.execute(ins.as_str(), &())?; // a duplicate key
        Ok::<_, Error>(())
    })
    .unwrap_err();
    assert!(matches!(&e, TxError::Failed(e) if e.code() == Some("23505")), "{e}");
    assert_eq!(runs, 1);
    let n: i64 = c.query_scalar(&format!("SELECT count(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 0);

    // The caller's own error type, and its own errors.
    #[derive(Debug)]
    enum AppError {
        Db(Error),
        Refused,
    }
    impl From<Error> for AppError {
        fn from(e: Error) -> Self {
            AppError::Db(e)
        }
    }
    impl SqlState for AppError {
        fn sql_state(&self) -> Option<&str> {
            match self {
                AppError::Db(e) => e.code(),
                AppError::Refused => None,
            }
        }
    }
    let e = execute_tx(&mut c, TxOptions::default(), |tx| {
        tx.execute(ins.as_str(), &())?;
        Err::<(), _>(AppError::Refused)
    })
    .unwrap_err();
    assert!(matches!(e, TxError::Failed(AppError::Refused)));
    // Its database errors are read through SqlState, so retried.
    let mut runs = 0;
    let e = Retrier::new(2)
        .execute_tx(&mut c, TxOptions::default(), |tx| {
            runs += 1;
            // A result already sent to the client, so the node cannot retry
            // the transaction itself (it would, for an hour).
            tx.query_scalar::<i64, _, _>("SELECT 1::INT8", &())?;
            tx.query_scalar::<i64, _, _>("SELECT crdb_internal.force_retry('1h')", &())?;
            Ok::<_, AppError>(())
        })
        .unwrap_err();
    assert!(matches!(e, TxError::RetryLimit { retries: 2, last: AppError::Db(_) }));
    assert_eq!(runs, 3);
    let n: i64 = c.query_scalar(&format!("SELECT count(*) FROM {t}"), &()).unwrap();
    assert_eq!(n, 0);
}

#[test]
fn contending_transactions_both_commit() {
    let Some(u) = url() else { return };
    let mut c = Conn::connect(&u).unwrap();
    let t = table(&mut c, "contend");
    c.execute(format!("INSERT INTO {t} VALUES (1, 0)").as_str(), &()).unwrap();
    let read = format!("SELECT v FROM {t} WHERE k = 1");
    let write = format!("UPDATE {t} SET v = $1 WHERE k = 1");
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                let mut c = Conn::connect(&u).unwrap();
                for _ in 0..25 {
                    execute_tx(&mut c, TxOptions::default(), |tx| {
                        let v: i64 = tx.query_scalar(read.as_str(), &())?;
                        tx.execute(write.as_str(), &(v + 1,))?;
                        Ok::<_, Error>(())
                    })
                    .unwrap();
                }
            });
        }
    });
    // Every increment counted: none lost to another.
    let v: i64 = c.query_scalar(read.as_str(), &()).unwrap();
    assert_eq!(v, 100);
}

#[test]
fn reads_in_the_past() {
    let Some(mut c) = conn() else { return };
    let t = table(&mut c, "asof");
    c.execute(format!("INSERT INTO {t} VALUES (1, 1)").as_str(), &()).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let then = SystemTime::now();
    std::thread::sleep(Duration::from_millis(50));
    c.execute(format!("UPDATE {t} SET v = 2 WHERE k = 1").as_str(), &()).unwrap();
    let q = format!("SELECT v FROM {t} WHERE k = 1");
    let v: i64 = read_as_of(&mut c, AsOf::At(then), |tx| tx.query_scalar(q.as_str(), &())).unwrap();
    assert_eq!(v, 1);
    let v: i64 = read_as_of(&mut c, AsOf::Ago(Duration::from_millis(1)), |tx| {
        std::thread::sleep(Duration::from_millis(5));
        tx.query_scalar(q.as_str(), &())
    })
    .unwrap();
    assert_eq!(v, 2);
    // The clause in a statement of its own.
    let v: i64 = c.query_scalar(format!("SELECT v FROM {t} {} WHERE k = 1", AsOf::At(then)).as_str(), &()).unwrap();
    assert_eq!(v, 1);
    let one: i64 = read_as_of(&mut c, AsOf::FollowerRead, |tx| tx.query_scalar("SELECT 1::INT8", &())).unwrap();
    assert_eq!(one, 1);
    // Writes are refused there, and the connection goes on.
    let e = read_as_of(&mut c, AsOf::At(then), |tx| tx.execute(format!("UPDATE {t} SET v = 3").as_str(), &()));
    assert!(e.is_err());
    let v: i64 = c.query_scalar(q.as_str(), &()).unwrap();
    assert_eq!(v, 2);
}
