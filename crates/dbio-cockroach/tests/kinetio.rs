//! The kinetio API against a CockroachDB node; skipped unless COCKROACH_URL
//! is set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_cockroach::kinetio::{Conn, execute_tx, read_as_of};
use dbio_cockroach::{AsOf, Error, Retrier, TxError, TxOptions};
use std::time::Duration;

fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = std::env::var("COCKROACH_URL").ok().filter(|u| !u.is_empty()) else { return };
    kinetio::block_on(f(u));
}

async fn conn(u: &str) -> Conn {
    let mut c = Conn::connect(u).await.unwrap();
    let _ = c.batch_execute("SET allow_unsafe_internals = true").await;
    c
}

#[test]
fn retried_transactions_and_reads_in_the_past() {
    run(|u| async move {
        let mut c = conn(&u).await;
        let t = format!("k_retry_{}", std::process::id());
        c.batch_execute(&format!("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (k INT8 PRIMARY KEY, v INT8)"))
            .await
            .unwrap();
        let ins = format!("INSERT INTO {t} VALUES ($1, $2)");
        let mut runs = 0i64;
        let v = execute_tx(&mut c, TxOptions::default(), async |tx| {
            runs += 1;
            tx.execute(ins.as_str(), &(1i64, runs)).await?;
            tx.query_scalar::<i64, _, _>("SELECT crdb_internal.force_retry('30ms')", &()).await?;
            Ok::<_, Error>(runs)
        })
        .await
        .unwrap();
        assert!(v > 1, "{v}");
        let got: i64 = c.query_scalar(&format!("SELECT v FROM {t} WHERE k = 1"), &()).await.unwrap();
        assert_eq!(got, v);

        let e = Retrier::new(2)
            .execute_tx_async(&mut c, TxOptions::default(), async |tx| {
                tx.execute(ins.as_str(), &(2i64, 0i64)).await?;
                tx.query_scalar::<i64, _, _>("SELECT crdb_internal.force_retry('1h')", &()).await?;
                Ok::<_, Error>(())
            })
            .await
            .unwrap_err();
        assert!(matches!(e, TxError::RetryLimit { retries: 2, .. }), "{e}");

        let then = std::time::SystemTime::now();
        kinetio::time::sleep(Duration::from_millis(20)).await;
        c.execute(&format!("UPDATE {t} SET v = 100 WHERE k = 1"), &()).await.unwrap();
        let q = format!("SELECT v FROM {t} WHERE k = 1");
        let old: i64 =
            read_as_of(&mut c, AsOf::At(then), async |tx| tx.query_scalar(q.as_str(), &()).await).await.unwrap();
        assert_eq!(old, v);
        let n: i64 = c.query_scalar(&format!("SELECT count(*) FROM {t}"), &()).await.unwrap();
        assert_eq!(n, 1);
    });
}

#[test]
fn a_cancelled_transaction_is_rolled_back() {
    run(|u| async move {
        let mut c = conn(&u).await;
        let t = format!("k_cancel_{}", std::process::id());
        c.batch_execute(&format!("DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (k INT8 PRIMARY KEY)")).await.unwrap();
        let ins = format!("INSERT INTO {t} VALUES (1)");
        // Dropped while the function waits: nothing commits, and the
        // connection is ready for the next statement.
        let r = kinetio::time::timeout(
            Duration::from_millis(100),
            execute_tx(&mut c, TxOptions::default(), async |tx| {
                tx.execute(ins.as_str(), &()).await?;
                tx.execute("SELECT pg_sleep(5)", &()).await?;
                Ok::<_, Error>(())
            }),
        )
        .await;
        assert!(r.is_err());
        // Cut off mid-exchange, the connection is closed, not left half-read;
        // dropping it ends the session, and the node rolls the transaction
        // back.
        assert!(c.is_closed());
        assert!(c.query_scalar::<i64, _, _>("SELECT 1::INT8", &()).await.is_err());
        drop(c);
        let mut c2 = conn(&u).await;
        let n: i64 = c2.query_scalar(&format!("SELECT count(*) FROM {t}"), &()).await.unwrap();
        assert_eq!(n, 0);
    });
}

mod fake;

#[test]
fn changefeed_stream() {
    use dbio_cockroach::changefeed::{ChangefeedOptions, Event};
    use dbio_cockroach::kinetio::ChangefeedStream;
    use fake::{Step, change, resolved};
    let ins = |id: i64, at: &str| {
        change(
            "db.public.t",
            &format!("[{id}]"),
            &format!(r#"{{"after": {{"id": {id}}}, "before": null, "updated": "{at}"}}"#),
        )
    };
    let f = fake::serve(
        vec![
            vec![
                Step::Rows(vec![ins(1, "10.0000000000"), resolved("15.0000000000")]),
                Step::Sleep(Duration::from_millis(300)),
                Step::Rows(vec![ins(2, "20.0000000000"), resolved("25.0000000000")]),
            ],
            vec![Step::Rows(vec![ins(2, "20.0000000000"), resolved("25.0000000000")])],
        ],
        false,
    );
    kinetio::block_on(async {
        let mut o = ChangefeedOptions::new(&["t"]);
        o.resolved(Duration::from_millis(100)).server_timeout(Duration::from_secs(2));
        let mut s = ChangefeedStream::connect(&fake::url(f.port), &o).await.unwrap();
        assert!(matches!(s.next().await.unwrap(), Event::Change(c) if c.updated().wall == 10));
        assert!(matches!(s.next().await.unwrap(), Event::Resolved(h) if h.wall == 15));
        // A wait dropped part way closes the feed's connection; the next
        // call starts the feed again after the last resolved timestamp.
        assert!(kinetio::time::timeout(Duration::from_millis(50), s.next()).await.is_err());
        assert!(matches!(s.next().await.unwrap(), Event::Change(c) if c.updated().wall == 20));
        assert!(matches!(s.next().await.unwrap(), Event::Resolved(h) if h.wall == 25));
        s.close().await.unwrap();
    });
    assert_eq!(f.feeds.lock().unwrap().len(), 2);
    assert!(f.feeds.lock().unwrap()[1].contains("cursor = '15.0000000000'"));
    f.handle.join().unwrap();
}
