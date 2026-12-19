//! The kinetio API against a running server. Skipped unless CLICKHOUSE_URL
//! is set, as in `live.rs`.
#![cfg(feature = "kinetio")]

use dbio_clickhouse::kinetio::{Conn, pool};
use dbio_clickhouse::{Config, Error, PoolConfig, Timestamp};
use std::time::Duration;

fn url() -> Option<String> {
    std::env::var("CLICKHOUSE_URL").ok().filter(|u| !u.is_empty())
}

/// Runs `f` on a single-core kinetio runtime, if a server is configured.
fn run<F: std::future::Future<Output = ()>>(f: impl FnOnce(String) -> F) {
    let Some(u) = url() else {
        eprintln!("CLICKHOUSE_URL not set; skipping");
        return;
    };
    kinetio::block_on(f(u));
}

/// More rows than a socket buffer holds, in many blocks.
const BIG: &str = "SELECT number, repeat('x', 200) FROM numbers(?) SETTINGS max_block_size = 1000";

#[test]
fn queries_and_rows() {
    run(|u| async move {
        for compress in [false, true] {
            let mut cfg: Config = u.parse().unwrap();
            cfg.compress(compress);
            let mut c = Conn::connect_config(&cfg).await.unwrap();
            let v: i64 = c.query_scalar("SELECT ? + 1", &(41i64,)).await.unwrap();
            assert_eq!(v, 42);
            let (a, b): (i32, String) = c.query_one("SELECT 7, concat('x', ?)", &("y",)).await.unwrap();
            assert_eq!((a, b.as_str()), (7, "xy"));
            assert!(matches!(c.query_one::<(i32,), _>("SELECT 1 WHERE 0", &()).await, Err(Error::NoRows)));

            let mut rows = c.query("SELECT number, toString(number) FROM numbers(?)", &(100_000u64,)).await.unwrap();
            let mut sum = 0u64;
            while let Some(r) = rows.next().await.unwrap() {
                let g: u64 = r.get(0).unwrap();
                let s: &str = r.get(1).unwrap();
                assert_eq!(s, g.to_string());
                sum += g;
            }
            assert_eq!(sum, 99_999 * 100_000 / 2);
            assert_eq!(rows.finish().await.unwrap(), 100_000);

            // Rows dropped part-way are read before the next request.
            {
                let mut rows = c.query(BIG, &(50_000u64,)).await.unwrap();
                assert!(rows.next().await.unwrap().is_some());
            }
            {
                let mut rows = c.query("SELECT number FROM system.numbers LIMIT 100000000", &()).await.unwrap();
                assert!(rows.next().await.unwrap().is_some());
            }
            drop(c.query(BIG, &(10u64,)).await.unwrap());
            assert_eq!(c.query_scalar::<i32, _>("SELECT 5", &()).await.unwrap(), 5);

            let all: Vec<(u64, String)> = c.query_all(BIG, &(5u64,)).await.unwrap();
            assert_eq!(all.len(), 5);
            let n = c.for_each(BIG, &(7u64,), |_| Ok(())).await.unwrap();
            assert_eq!(n, 7);

            // A server error leaves the connection usable.
            let e = c.execute("SELECT * FROM no_such_table_here", &()).await.unwrap_err();
            assert_eq!(e.code(), Some(60));
            c.ping().await.unwrap();
            c.close().unwrap();
        }
    });
}

#[test]
fn inserts() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = format!("dbio_k_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).await.unwrap();
        c.execute(
            &format!("CREATE TABLE {t} (id UInt64, s LowCardinality(String), at DateTime64(3, 'UTC')) ENGINE = Memory"),
            &(),
        )
        .await
        .unwrap();
        let mut ins = c.insert(&format!("INSERT INTO {t}")).await.unwrap();
        for i in 0..20_000u64 {
            ins.append(&(i, "k", Timestamp::from_unix_micros(i as i64 * 1000))).await.unwrap();
        }
        assert!(ins.append(&("wrong",)).await.is_err());
        assert_eq!(ins.end().await.unwrap(), 20_000);
        let (n, s): (u64, u64) = c.query_one(&format!("SELECT count(), sum(id) FROM {t}"), &()).await.unwrap();
        assert_eq!((n, s), (20_000, 19_999 * 20_000 / 2));
        assert_eq!(c.execute(&format!("INSERT INTO {t} (id) VALUES (?)"), &(1u64,)).await.unwrap(), 1);
        // An insert dropped before its end closes the connection.
        {
            let mut ins = c.insert(&format!("INSERT INTO {t}")).await.unwrap();
            ins.append(&(1u64, "k", Timestamp::from_unix_micros(0))).await.unwrap();
        }
        assert!(c.is_closed());
        let mut c = Conn::connect(&u).await.unwrap();
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
    });
}

#[test]
fn cancelled_futures_close_the_connection() {
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let r = kinetio::time::timeout(Duration::from_millis(50), c.execute("SELECT sleep(1)", &())).await;
        assert!(r.is_err());
        assert!(c.is_closed());
        assert!(matches!(c.execute("SELECT 1", &()).await, Err(Error::Closed)));
    });
}

#[test]
fn pool_on_one_core() {
    run(|u| async move {
        let p = pool(&u, PoolConfig { max_size: 2, ..Default::default() }).unwrap();
        let mut tasks = Vec::new();
        for i in 0..20i64 {
            let p = p.clone();
            tasks.push(kinetio::spawn(async move {
                let mut c = p.get().await.unwrap();
                let v: i64 = c.query_scalar("SELECT ?", &(i,)).await.unwrap();
                assert_eq!(v, i);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(p.state().0, 2);
        // Rows dropped unread are read before the connection is lent again.
        {
            let mut c = p.get().await.unwrap();
            let mut rows = c.query(BIG, &(10_000u64,)).await.unwrap();
            rows.next().await.unwrap();
        }
        for _ in 0..2 {
            let mut c = p.get().await.unwrap();
            c.ping().await.unwrap();
            assert_eq!(c.query_scalar::<u8, _>("SELECT 1", &()).await.unwrap(), 1);
        }
    });
}

#[test]
fn poll_stream() {
    use dbio_clickhouse::cdc::{Op, PollOptions};
    run(|u| async move {
        let mut c = Conn::connect(&u).await.unwrap();
        let t = format!("dbio_k_poll_{}", std::process::id());
        c.execute(&format!("DROP TABLE IF EXISTS {t}"), &()).await.unwrap();
        c.execute(&format!("CREATE TABLE {t} (n UInt64, v String) ENGINE = MergeTree ORDER BY n"), &()).await.unwrap();
        let mut o = PollOptions::new(&t, &["n"]);
        o.interval(Duration::from_millis(30));
        let mut s = Conn::connect(&u).await.unwrap().poll_stream(&o).await.unwrap();
        // A wait dropped part way leaves the stream as it was.
        assert!(s.next_timeout(Duration::from_millis(10)).await.unwrap().is_none());
        assert!(kinetio::time::timeout(Duration::from_millis(5), s.next()).await.is_err());
        c.execute(&format!("INSERT INTO {t} SELECT number, toString(number) FROM numbers(5)"), &()).await.unwrap();
        for i in 0..5u64 {
            let ch = s.next_timeout(Duration::from_secs(5)).await.unwrap().unwrap();
            assert_eq!((ch.op(), ch.get::<u64, _>("n").unwrap()), (Op::Insert, i));
        }
        let mut back = s.into_conn().await.unwrap();
        back.ping().await.unwrap();

        // A poll dropped while the server works on it closes the stream:
        // where its reply stood is unknown.
        let slow = format!("{t}_slow");
        c.execute(&format!("DROP VIEW IF EXISTS {slow}"), &()).await.unwrap();
        c.execute(&format!("CREATE VIEW {slow} AS SELECT number AS n, sleepEachRow(0.01) AS z FROM numbers(100)"), &())
            .await
            .unwrap();
        let mut o = PollOptions::new(&slow, &["n"]);
        o.from_beginning();
        let mut s = Conn::connect(&u).await.unwrap().poll_stream(&o).await.unwrap();
        assert!(kinetio::time::timeout(Duration::from_millis(50), s.next()).await.is_err());
        assert!(matches!(s.next_timeout(Duration::from_millis(50)).await, Err(Error::Closed)));
        assert!(s.is_closed());
        c.execute(&format!("DROP VIEW {slow}"), &()).await.unwrap();
        c.execute(&format!("DROP TABLE {t}"), &()).await.unwrap();
    });
}

#[test]
fn variants_tables_progress_and_kill() {
    run(|u| async move {
        let mut cfg: Config = u.parse().unwrap();
        cfg.setting("send_logs_level", "debug");
        let mut c = Conn::connect_config(&cfg).await.unwrap();
        let mut ids = dbio_clickhouse::ExternalTable::new("ids", &[("id", "UInt64")]).unwrap();
        for i in 0..10u64 {
            ids.append(&(i * 10,)).unwrap();
        }
        c.external_table(&ids).unwrap();
        c.set_query_id("dbio-kinetio-qid");
        let mut rows = c
            .query(
                "SELECT if(number IN ids, number::Variant(String, UInt64), 'no'::Variant(String, UInt64)) FROM numbers(100)",
                &(),
            )
            .await
            .unwrap();
        let (mut hits, mut misses) = (0, 0);
        while let Some(r) = rows.next().await.unwrap() {
            match r.value(0).unwrap().variant() {
                Some((0, s)) => {
                    assert_eq!(s.get::<&str>().unwrap(), "no");
                    misses += 1;
                }
                Some((1, n)) => {
                    assert_eq!(n.get::<u64>().unwrap() % 10, 0);
                    hits += 1;
                }
                o => panic!("{o:?}"),
            }
        }
        assert!(rows.progress().read_rows >= 100);
        drop(rows);
        assert_eq!((hits, misses), (10, 90));
        assert!(c.server_logs().iter().any(|l| l.query_id == "dbio-kinetio-qid"));
        // Nothing to kill.
        assert!(!c.kill_query("dbio-no-such-query").await.unwrap());
    });
}
